/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// The set-based write paths for one table: mass insert, mass update, mass delete, the entries of an
/// index build, and the bulk key-space purges that DROP INDEX and a branch DROP TABLE need.
///
/// <para><b>Why these exist alongside the per-row paths.</b> Each batch costs two Kahuna round trips
/// for the whole set — one <see cref="IKahuna.LocateAndTryAcquireManyExclusiveLocks"/> and one
/// set/delete — instead of an acquire plus a write per key. Per-key semantics are unchanged: unique
/// index entries still use <c>SetIfNotExists</c>, and a <c>NotSet</c> on one still raises
/// <see cref="CamusDBErrorCodes.DuplicateUniqueKeyValue"/>.</para>
///
/// <para><b>A transactional set-many stages every item or none.</b> Kahuna checks every item of a
/// transactional batch before it stages any of them, so a batch with a refused unique entry leaves no
/// write intent behind: not the sibling rows, and not a second row record for the conflicting key. A
/// refused item answers <c>NotSet</c>, a transient item its transient type, and every item that passed
/// but was held back answers <c>NotApplied</c>, so a held-back batch is resent whole. The statement
/// that sent a refused batch wrote nothing; the statement boundary aborts its transaction all the
/// same, under the one rule for every failed statement (see
/// <see cref="KvTransaction.MarkRollbackOnly(string)"/>). The one shape Kahuna cannot keep atomic is a
/// batch that spans several of its actors or partition leaders under optimistic locking, where a
/// foreign write between the check round and the stage round can refuse one group after another was
/// staged; the answers then carry the staged items as <c>Set</c>, and the writer records them as
/// modified before it throws, so the transaction's account of what Kahuna holds stays exact.</para>
///
/// <para><b>The row write goes first.</b> A statement's exclusion of every other writer of a row is
/// its exclusive lock on the row's key, taken in phase 1, or, under optimistic locking, the write
/// intent its row write plants: an optimistic statement takes no lock before it writes, and Kahuna
/// refuses the row write while another transaction holds the row. Everything that depends on no
/// other writer touching the row is therefore staged after the row write. The deletes of a row's old
/// index entries are the case that bit: a delete of an entry that does not exist stages nothing
/// (Kahuna plants no intent for a missing key), so an UPDATE that deleted its old entries before it
/// wrote the row could delete nothing, wait at its row write for an index backfill batch that held
/// the row, and commit after the batch had written exactly that entry. The entry stayed, and an
/// equality lookup on the old value returned a row that no longer matched it. With the row write
/// staged first, the UPDATE waits before it deletes, and the entry the batch wrote is found; a batch
/// that arrives after the row write is refused by the intent and reads the row again later.</para>
///
/// <para><b>Root and branch databases take different phase-2 shapes.</b> A root database writes the
/// row blobs and the new index entries, then deletes the old entries physically, then writes any new
/// unique entry whose key an old entry of the same batch still holds. A branch writes a tombstone
/// where a root would delete — a physical delete leaves no level-0 entry, so the ancestry merge would
/// resurface the inherited row — and writes each <em>unique</em> index entry individually, because
/// <c>SetIfNotExists</c> alone is wrong on a branch twice over: a level-0 tombstone makes it refuse a
/// slot that was deliberately cleared, and it never sees an ancestor value, so a cross-lineage
/// duplicate would go undetected. <see cref="KvBranchReader.ResolveBranchUniqueFlagsBatchAsync"/>
/// resolves the correct flag per entry, and it runs only after every lock of the batch is held.</para>
///
/// <para><b>Retry identity.</b> Each retry loop binds one operation id to its current pending
/// declaration. The id is reused while the pending set is unchanged — that is an ack-loss resend of
/// an identical batch, which the coordinator can only replay idempotently under the same id, and also
/// the whole-batch resend of a transactional set-many that a transient item held back entirely — and
/// a fresh id is minted only when the set actually shrinks. Resending an identical unique batch under a
/// new id would let an already-staged <c>SetIfNotExists</c> read back as a false duplicate and strand
/// the original pending operation, blocking finalize drain.</para>
/// </summary>
internal sealed class KvBatchWriter
{
    // Remembered key -> row-id mappings of this table (null when the feature is off or on a branch); a
    // delete forgets the keys it removes so the next lookup does not have to discover the gap itself.
    private readonly UniqueRowIdCache? rowIdCache;
    private readonly IKahuna kahuna;
    private readonly ILogger logger;
    private readonly KvKeyBuilder keys;
    private readonly KvRangeLockManager locks;
    private readonly KvBranchReader branch;
    private readonly KahunaRetryPolicy retry;
    private readonly KvConflictMessageBuilder messages;

    /// <summary>Configuration snapshot; swapped atomically by <see cref="ApplyOptions"/>.</summary>
    private CamusDBOptions options;

    internal KvBatchWriter(
        IKahuna kahuna,
        ILogger logger,
        KvKeyBuilder keys,
        KvRangeLockManager locks,
        KvBranchReader branch,
        KahunaRetryPolicy retry,
        KvConflictMessageBuilder messages,
        CamusDBOptions options,
        UniqueRowIdCache? rowIdCache = null)
    {
        this.rowIdCache = rowIdCache;
        this.kahuna = kahuna;
        this.logger = logger;
        this.keys = keys;
        this.locks = locks;
        this.branch = branch;
        this.retry = retry;
        this.messages = messages;
        this.options = options;
    }

    /// <summary>Swaps in a newly published configuration snapshot. See <see cref="KvTableStore.ApplyOptions"/>.</summary>
    internal void ApplyOptions(CamusDBOptions next) => options = next;

    // -----------------------------------------------------------------------
    // Batched write path (mass insert)
    // -----------------------------------------------------------------------

    /// <summary>
    /// Writes many rows (and their index entries) using two Kahuna round-trips for the whole
    /// batch — one <see cref="IKahuna.LocateAndTryAcquireManyExclusiveLocks"/> and one
    /// <see cref="IKahuna.LocateAndTrySetManyKeyValue"/> — instead of an acquire+set per key.
    ///
    /// Preserves the per-key semantics of the single-row write and index-entry write paths:
    /// unique index entries use <c>SetIfNotExists</c> and a <c>NotSet</c> result raises a
    /// duplicate-key error. All keys in a batch are distinct; a repeated <em>unique</em> key
    /// means a duplicate unique value within the same insert and is rejected up-front.
    /// </summary>
    internal async Task WriteRowsBatch(KvTransaction tx, IReadOnlyList<KvTableStore.RowWrite> rows, CancellationToken cancellationToken = default)
    {
        if (rows.Count == 0)
            return;

        // Ensure the Kahuna session is open before building request items that embed
        // tx.TransactionId — the items are built into batch lists before AcquireManyWithRetry
        // runs, so a deferred-start session must start here rather than inside that call.
        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        bool isBranch = branch.IsBranch;

        // Collect lock keys and — for root databases — the batch write items in one pass.
        // Branch databases require per-item writes for unique entries (see branch phase below),
        // so their write items are built during the write phase, not here.
        // Pre-size to the row-count floor: every row contributes at least its own row key (plus any
        // index entries), so this avoids the first few list regrowths for the common no-/few-index case.
        List<(string key, int expiresMs, KeyValueDurability durability)> lockKeys = new(rows.Count);
        List<KahunaSetKeyValueRequestItem> setItems = new(rows.Count);   // root only
        Dictionary<string, bool> uniqueByKey = new();       // root only
        HashSet<string> seenUnique = [];                    // within-batch duplicate guard (both paths)

        // Keys this transaction read under a Shared point lock: upgraded before the write (see
        // UpgradeSharedPointLocksAsync). A unique-index miss lookup point-locks the slot an insert fills.
        bool upgradeReads = KvRangeLockManager.IsSerializableReadWrite(tx);
        List<(string BucketPrefix, string Key)>? upgrades = null;

        foreach (KvTableStore.RowWrite row in rows)
        {
            string rowKey = keys.BuildRowKey(row.RowId);
            byte[] rowValue = row.RowData;   // already the enveloped storage value (EncodeStorageValue)
            lockKeys.Add((rowKey, 0, KeyValueDurability.Persistent));

            if (upgradeReads)
                CollectSharedPointLock(tx, keys.RowBucketPrefix, rowKey, ref upgrades);

            if (!isBranch)
            {
                uniqueByKey[rowKey] = false;
                setItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = rowKey, Value = rowValue, CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
            }

            // Out-of-line values ride the same lock list and the same set batch as their row, so the
            // row and the values it points at commit or abort together. Each costs one mutation.
            IReadOnlyList<LargeValueWrite>? largeValues = row.LargeValues;
            for (int v = 0; largeValues is not null && v < largeValues.Count; v++)
            {
                LargeValueWrite value = largeValues[v];
                string valueKey = keys.BuildLargeValueKey(row.RowId, value.VariableOrdinal);
                lockKeys.Add((valueKey, 0, KeyValueDurability.Persistent));

                if (!isBranch)
                {
                    uniqueByKey[valueKey] = false;
                    setItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = valueKey, Value = value.StorageValue, CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                }
            }

            // Indexed loop: foreach over the IReadOnlyList interface boxes the list enumerator
            // on the heap once per row; same for the sibling batch loops below.
            IReadOnlyList<KvTableStore.IndexWrite>? indexEntries = row.IndexEntries;
            for (int e = 0; indexEntries is not null && e < indexEntries.Count; e++)
            {
                KvTableStore.IndexWrite ix = indexEntries[e];
                string kvKey = ix.Unique
                    ? keys.BuildUniqueIndexKey(ix.IndexId, ix.Key)
                    : keys.BuildNonUniqueIndexKey(ix.IndexId, ix.Key, row.RowId);
                lockKeys.Add((kvKey, 0, KeyValueDurability.Persistent));

                if (ix.Unique && !seenUnique.Add(kvKey))
                    throw new CamusDBException(CamusDBErrorCodes.DuplicateUniqueKeyValue, $"Duplicate entry for key '{keys.DuplicateKeyLabel(ix.IndexId)}'");

                if (upgradeReads)
                    CollectSharedPointLock(tx, keys.BuildIndexBucketPrefix(ix.IndexId), kvKey, ref upgrades);

                if (!isBranch)
                {
                    // An include-only rewrite (Overwrite) targets an existing unique key owned by this
                    // same row, so it must Set (overwrite), not SetIfNotExists which would no-op.
                    uniqueByKey[kvKey] = ix.Unique && !ix.Overwrite;
                    setItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = kvKey, Value = BranchKvCodec.EncodeIndexRowId(row.RowId, ix.IncludeTuple ?? default), CompareValue = null, CompareRevision = -1, Flags = (ix.Unique && !ix.Overwrite) ? KeyValueFlags.SetIfNotExists : KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                }
            }
        }

        tx.ReserveMutations(lockKeys.Count, keys.RowBucketPrefix);

        await UpgradeSharedPointLocksAsync(tx, upgrades, cancellationToken).ConfigureAwait(false);

        // Phase 1 — acquire every lock for the batch in one round-trip (retrying only transients).
        await AcquireManyWithRetry(tx, lockKeys, cancellationToken).ConfigureAwait(false);

        if (!isBranch)
        {
            // Phase 2 (root) — set every value in one round-trip, all or none.
            await SetManyWithRetry(tx, setItems, uniqueByKey, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            // Phase 2 (branch) — write non-unique entries and row data in a batch (using Set);
            // write unique entries individually with a post-lock ancestry probe so that:
            //   (a) tombstoned unique slots can be replaced (tombstone-replace), and
            //   (b) ancestor values for a different rowId are detected as conflicts.
            // The probe happens post-lock so it sees the committed state after any competing
            // writer released the lock, not a stale pre-lock snapshot.
            List<KahunaSetKeyValueRequestItem> batchItems = [];
            Dictionary<string, bool> batchByKey = new();

            // Every unique entry of the batch is resolved first, in one level-0 probe plus one probe
            // per ancestry level, so the write loop below never waits on a per-entry round trip. The
            // locks are all held at this point, which is what the resolution requires.
            List<KvBranchReader.BranchUniqueFlagRequest> flagRequests = [];

            foreach (KvTableStore.RowWrite row in rows)
            {
                IReadOnlyList<KvTableStore.IndexWrite>? uniqueCandidates = row.IndexEntries;
                for (int e = 0; uniqueCandidates is not null && e < uniqueCandidates.Count; e++)
                {
                    KvTableStore.IndexWrite ix = uniqueCandidates[e];

                    if (ix.Unique && !ix.Overwrite)
                        flagRequests.Add(new KvBranchReader.BranchUniqueFlagRequest(ix.IndexId, ix.Key, keys.BuildUniqueIndexKey(ix.IndexId, ix.Key), row.RowId));
                }
            }

            Dictionary<string, KeyValueFlags> uniqueFlags =
                await branch.ResolveBranchUniqueFlagsBatchAsync(tx, flagRequests, cancellationToken).ConfigureAwait(false);

            foreach (KvTableStore.RowWrite row in rows)
            {
                string rowKey = keys.BuildRowKey(row.RowId);
                byte[] rowValue = row.RowData;   // already the enveloped storage value (EncodeStorageValue)
                batchItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = rowKey, Value = rowValue, CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                batchByKey[rowKey] = false;

                IReadOnlyList<LargeValueWrite>? largeValues = row.LargeValues;
                for (int v = 0; largeValues is not null && v < largeValues.Count; v++)
                {
                    string valueKey = keys.BuildLargeValueKey(row.RowId, largeValues[v].VariableOrdinal);
                    batchItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = valueKey, Value = largeValues[v].StorageValue, CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                    batchByKey[valueKey] = false;
                }

                IReadOnlyList<KvTableStore.IndexWrite>? indexEntries = row.IndexEntries;
                for (int e = 0; indexEntries is not null && e < indexEntries.Count; e++)
                {
                    KvTableStore.IndexWrite ix = indexEntries[e];
                    string kvKey = ix.Unique
                        ? keys.BuildUniqueIndexKey(ix.IndexId, ix.Key)
                        : keys.BuildNonUniqueIndexKey(ix.IndexId, ix.Key, row.RowId);
                    byte[] value = BranchKvCodec.EncodeIndexRowId(row.RowId, ix.IncludeTuple ?? default);

                    if (!ix.Unique || ix.Overwrite)
                    {
                        // Non-unique entries, and include-only rewrites of an existing unique key owned
                        // by this same row, both write with a plain Set (overwrite in place).
                        batchItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = kvKey, Value = value, CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                        batchByKey[kvKey] = false;
                    }
                    else
                    {
                        KeyValueFlags flags = uniqueFlags[kvKey];

                        (KeyValueResponseType type, _, _) = await retry.RetryOnMustRetryRegistered(tx, "unique index entry write", kvKey,
                            (coordinatorKey, operationId) => kahuna.LocateAndTrySetKeyValue(tx.TransactionId, kvKey, value, null, -1, locks.WriteFlags(tx, flags), 0, KeyValueDurability.Persistent, cancellationToken, coordinatorKey: coordinatorKey, operationId: operationId),
                            cancellationToken
                        ).ConfigureAwait(false);

                        if (type == KeyValueResponseType.NotSet)
                            throw new CamusDBException(CamusDBErrorCodes.DuplicateUniqueKeyValue, $"Duplicate entry for key '{keys.DuplicateKeyLabel(ix.IndexId)}'");
                        if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.Aborted)
                            throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, $"Write conflict on {kvKey}; a concurrent transaction holds a lock — retry the operation from BeginAsync");
                        if (type is not (KeyValueResponseType.Set or KeyValueResponseType.NotSet))
                            throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Batch set failed for branch unique key {kvKey}: {type}");
                    }
                }
            }

            await SetManyWithRetry(tx, batchItems, batchByKey, cancellationToken).ConfigureAwait(false);
        }

        // Track modified keys for the 2PC commit. Locks were already tracked inside
        // AcquireManyWithRetry as each key was confirmed Locked.
        tx.TrackModifiedRange(lockKeys, KeyValueDurability.Persistent);
    }

    // -----------------------------------------------------------------------
    // Batched index build path (CREATE INDEX)
    // -----------------------------------------------------------------------

    /// <summary>
    /// Writes many entries of one index for rows whose row keys are not written: the write path of an
    /// index build. The entries go out in chunks of at most
    /// <see cref="KvStoreConstants.IndexEntryBatchMaxEntries"/> entries and
    /// <see cref="KvStoreConstants.IndexEntryBatchMaxBytes"/> bytes, and each chunk costs two Kahuna round
    /// trips, one lock acquire and one set, where a write per entry costs two round trips per entry. A
    /// build holds the exclusive lock on every row of its batch until it commits, so the number of round
    /// trips is also the time a writer of one of those rows waits.
    ///
    /// <para><b>Unique entries.</b> They use <c>SetIfNotExists</c>, so a key that another row holds is
    /// refused as <see cref="CamusDBErrorCodes.DuplicateUniqueKeyValue"/>. Two entries of one call with
    /// the same key are refused too: within a chunk by this method, across chunks by Kahuna, which checks
    /// the key against the transaction's own staged copy.</para>
    ///
    /// <para><b><paramref name="backfillMode"/></b> is for a build that runs beside other writers and may
    /// run a batch again. The entry of a row can then exist already, written by an UPDATE while the index
    /// was <c>WriteOnly</c> or by an earlier run of the batch. A refused unique entry is read back in one
    /// more round trip: an entry that names the same row is the one this call would write, and one that
    /// names another row is a duplicate. The read is safe because the transaction holds the exclusive lock
    /// on the key. A backfill is pessimistic for that reason.</para>
    ///
    /// <para>On a branch database the write flag of each unique entry is resolved over the ancestry after
    /// the locks are held (<see cref="KvBranchReader.ResolveBranchUniqueFlagsBatchAsync"/>), as in the DML
    /// batches, and the entries then go out in the same single set.</para>
    /// </summary>
    internal async Task PutIndexEntriesBatch(
        KvTransaction tx,
        string indexId,
        IReadOnlyList<KvTableStore.IndexEntryWrite> entries,
        bool unique,
        bool backfillMode,
        CancellationToken cancellationToken = default)
    {
        if (entries.Count == 0)
            return;

        // Started before the items are built: each one embeds the transaction id.
        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        for (int start = 0; start < entries.Count;)
            start = await PutIndexEntryChunkAsync(tx, indexId, entries, start, unique, backfillMode, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// One chunk of <see cref="PutIndexEntriesBatch"/>, from <paramref name="start"/>. Returns the
    /// position of the first entry the chunk did not take.
    /// </summary>
    private async Task<int> PutIndexEntryChunkAsync(
        KvTransaction tx,
        string indexId,
        IReadOnlyList<KvTableStore.IndexEntryWrite> entries,
        int start,
        bool unique,
        bool backfillMode,
        CancellationToken cancellationToken)
    {
        int capacity = Math.Min(entries.Count - start, KvStoreConstants.IndexEntryBatchMaxEntries);

        List<(string key, int expiresMs, KeyValueDurability durability)> lockKeys = new(capacity);
        List<KahunaSetKeyValueRequestItem> items = new(capacity);
        Dictionary<string, bool> refusalIsDuplicate = new(capacity, StringComparer.Ordinal);
        Dictionary<string, ObjectIdValue>? rowIdByKey = unique && backfillMode ? new(capacity, StringComparer.Ordinal) : null;
        List<KvBranchReader.BranchUniqueFlagRequest>? flagRequests = unique && branch.IsBranch ? new(capacity) : null;

        bool upgradeReads = KvRangeLockManager.IsSerializableReadWrite(tx);
        string? bucketPrefix = upgradeReads ? keys.BuildIndexBucketPrefix(indexId) : null;
        List<(string BucketPrefix, string Key)>? upgrades = null;

        KeyValueFlags flags = unique ? KeyValueFlags.SetIfNotExists : KeyValueFlags.Set;
        long bytes = 0;
        int next = start;

        for (; next < entries.Count && items.Count < KvStoreConstants.IndexEntryBatchMaxEntries; next++)
        {
            KvTableStore.IndexEntryWrite entry = entries[next];

            string kvKey = unique
                ? keys.BuildUniqueIndexKey(indexId, entry.Key)
                : keys.BuildNonUniqueIndexKey(indexId, entry.Key, entry.RowId);

            byte[] value = BranchKvCodec.EncodeIndexRowId(entry.RowId, entry.IncludeTuple ?? default);

            int size = kvKey.Length + value.Length;
            if (items.Count > 0 && bytes + size > KvStoreConstants.IndexEntryBatchMaxBytes)
                break;

            // Kahuna refuses a batch that names a key twice. A repeated unique key is a duplicate value; a
            // repeated non-unique key is the same entry of the same row.
            if (!refusalIsDuplicate.TryAdd(kvKey, unique && !backfillMode))
            {
                if (unique)
                    throw new CamusDBException(CamusDBErrorCodes.DuplicateUniqueKeyValue, $"Duplicate entry for key '{keys.DuplicateKeyLabel(indexId)}'");

                continue;
            }

            bytes += size;
            lockKeys.Add((kvKey, 0, KeyValueDurability.Persistent));
            items.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = kvKey, Value = value, CompareValue = null, CompareRevision = -1, Flags = flags, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });

            rowIdByKey?.Add(kvKey, entry.RowId);
            flagRequests?.Add(new KvBranchReader.BranchUniqueFlagRequest(indexId, entry.Key, kvKey, entry.RowId));

            if (bucketPrefix is not null)
                CollectSharedPointLock(tx, bucketPrefix, kvKey, ref upgrades);
        }

        tx.ReserveMutations(lockKeys.Count, keys.RowBucketPrefix);

        await UpgradeSharedPointLocksAsync(tx, upgrades, cancellationToken).ConfigureAwait(false);
        await AcquireManyWithRetry(tx, lockKeys, cancellationToken).ConfigureAwait(false);

        if (flagRequests is not null)
        {
            Dictionary<string, KeyValueFlags> resolved =
                await branch.ResolveBranchUniqueFlagsBatchAsync(tx, flagRequests, cancellationToken).ConfigureAwait(false);

            foreach (KahunaSetKeyValueRequestItem item in items)
                item.Flags = resolved[item.Key!];
        }

        List<string>? refused = rowIdByKey is null ? null : [];
        await SetManyWithRetry(tx, items, refusalIsDuplicate, cancellationToken, refused: refused).ConfigureAwait(false);

        if (refused is not { Count: > 0 })
        {
            tx.TrackModifiedRange(lockKeys, KeyValueDurability.Persistent);
            return next;
        }

        await RequireEntriesNameTheirRowsAsync(tx, indexId, refused, rowIdByKey!, cancellationToken).ConfigureAwait(false);

        // Only the entries this call staged; the others were there before it.
        HashSet<string> present = new(refused, StringComparer.Ordinal);
        List<string> staged = new(lockKeys.Count - present.Count);
        for (int i = 0; i < lockKeys.Count; i++)
        {
            if (!present.Contains(lockKeys[i].key))
                staged.Add(lockKeys[i].key);
        }

        tx.TrackModifiedRange(staged, KeyValueDurability.Persistent);
        return next;
    }

    /// <summary>
    /// Reads the unique entries that a backfill found in place and throws
    /// <see cref="CamusDBErrorCodes.DuplicateUniqueKeyValue"/> for one that names another row than the
    /// backfill would write. The caller holds the exclusive lock on every key, so an entry that the set
    /// found cannot be gone; if the read does not see it, the batch is refused as retryable.
    /// </summary>
    private async Task RequireEntriesNameTheirRowsAsync(
        KvTransaction tx,
        string indexId,
        List<string> entryKeys,
        Dictionary<string, ObjectIdValue> rowIdByKey,
        CancellationToken cancellationToken)
    {
        BranchKvValue[] existing = await branch.ProbeManyRaw(
            tx.TransactionId,
            HLCTimestamp.Zero,
            entryKeys,
            coordinatorKey: "",
            "index_backfill_entries",
            cancellationToken).ConfigureAwait(false);

        for (int i = 0; i < existing.Length; i++)
        {
            if (!existing[i].HasPayload)
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionMustRetry,
                    $"The entry of index '{keys.DuplicateKeyLabel(indexId)}' that refused a backfilled entry was not found again — retry the operation from BeginAsync");

            if (!BranchKvCodec.IndexEntryNamesRow(existing[i].Payload.Span, rowIdByKey[entryKeys[i]]))
                throw new CamusDBException(CamusDBErrorCodes.DuplicateUniqueKeyValue, $"Duplicate entry for key '{keys.DuplicateKeyLabel(indexId)}'");
        }
    }

    // -----------------------------------------------------------------------
    // Batched update path (mass UPDATE)
    // -----------------------------------------------------------------------

    /// <summary>
    /// Updates many rows (and their changed secondary-index entries) using two Kahuna round-trips
    /// per chunk — one <see cref="IKahuna.LocateAndTryAcquireManyExclusiveLocks"/> and one (or two
    /// for root databases with old-index deletes) <see cref="IKahuna.LocateAndTrySetManyKeyValue"/>
    /// — instead of one acquire+delete/set per key.
    ///
    /// <para>For root databases, in this order (see the class summary for why the row write leads):
    /// row blobs, out-of-line values and new index entries are written via
    /// <see cref="IKahuna.LocateAndTrySetManyKeyValue"/>; old index entries and out-of-line values are
    /// physically deleted via <see cref="IKahuna.LocateAndTryDeleteManyKeyValue"/>; and a new unique
    /// entry whose key is also an old entry of this batch (two rows exchanging unique values) is
    /// written last, once the old entry is gone, so that its <c>SetIfNotExists</c> does not report the
    /// batch's own entry as a duplicate. A non-unique entry carries its row id in the key, and an
    /// in-place rewrite of a unique entry targets the row's own key, so both can be written first.</para>
    ///
    /// <para>For branch databases: old entries receive a tombstone (same reasoning as
    /// <see cref="DeleteRowsBatch"/>), row blobs and non-unique new entries are written in a
    /// batch, and unique new entries are written individually after a post-lock ancestry probe
    /// (<see cref="KvBranchReader.ResolveBranchUniqueFlagsBatchAsync"/>).</para>
    ///
    /// <para>Unique-index semantics: new unique entries use <c>SetIfNotExists</c>; a
    /// <c>NotSet</c> result surfaces <see cref="CamusDBErrorCodes.DuplicateUniqueKeyValue"/>.
    /// Within-batch uniqueness is checked up front (duplicate new unique key → immediate error).
    /// NULL-distinct semantics are the caller's responsibility: entries with NULL key columns
    /// must not be included in either <see cref="KvTableStore.RowUpdate.OldIndexEntries"/> or
    /// <see cref="KvTableStore.RowUpdate.NewIndexEntries"/>.</para>
    ///
    /// <para>Lock keys are deduplicated before acquisition so that a key appearing as both an
    /// old entry for one row and a new entry for another row within the same batch is only locked
    /// once, avoiding a false <c>AlreadyLocked</c> from Kahuna on repeated lock requests.</para>
    ///
    /// <para>With <paramref name="aborts"/>, a retryable abort from the batched acquire, delete or set is
    /// recorded there and the method returns without tracking the batch; the caller must test
    /// <see cref="RetryableAbortSink.HasAbort"/>. See <see cref="RetryableAbortSink"/>.</para>
    ///
    /// <para>With <paramref name="compare"/>, the row it names is written only when its committed revision is
    /// still the one the caller read. When it is not, nothing of the batch is staged, the method returns
    /// without tracking it, and <see cref="RowCompare.RowChanged"/> is true. Root databases only. See
    /// <see cref="KvComparedRowWriter"/>.</para>
    /// </summary>
    internal async Task UpdateRowsBatch(KvTransaction tx, IReadOnlyList<KvTableStore.RowUpdate> rows, CancellationToken cancellationToken = default, RetryableAbortSink? aborts = null, RowCompare? compare = null)
    {
        if (rows.Count == 0)
            return;

        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        bool isBranch = branch.IsBranch;

        if (isBranch && compare is not null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "A branch database cannot write a row under a compare of its revision");

        // Collect lock keys (deduplicated), delete items (old index entries for root),
        // set items (row blob + new index entries for root), and the within-batch
        // unique-new-key guard.
        // Pre-size to the row-count floor: every row contributes at least its own row-blob key.
        HashSet<string> seenLockKeys = new(StringComparer.Ordinal);
        List<(string key, int expiresMs, KeyValueDurability durability)> lockKeys = new(rows.Count);
        List<KahunaSetKeyValueRequestItem> setItems = new(rows.Count);          // rows, large values, then new index entries
        List<KahunaDeleteKeyValueRequestItem> deleteItems = [];    // old index (root only)
        List<(KahunaSetKeyValueRequestItem Item, string Key, bool UniqueInsert)>? newEntryItems = null; // root only
        HashSet<string>? deleteKeys = null;                        // keys of deleteItems (root only)
        Dictionary<string, bool> uniqueByKey = new();             // root only
        HashSet<string> seenUniqueNew = [];                        // within-batch new unique guard

        // Keys this transaction read under a Shared point lock — the rows the write phase re-read,
        // and any index slot it looked up — are upgraded before the write (see UpgradeSharedPointLocksAsync).
        bool upgradeReads = KvRangeLockManager.IsSerializableReadWrite(tx);
        List<(string BucketPrefix, string Key)>? upgrades = null;

        // A null bucketPrefix marks a key no read path point-locks (large values), so it is never upgraded.
        void AddLockKey(string key, string? bucketPrefix)
        {
            if (!seenLockKeys.Add(key))
                return;

            lockKeys.Add((key, 0, KeyValueDurability.Persistent));

            if (upgradeReads && bucketPrefix is not null)
                CollectSharedPointLock(tx, bucketPrefix, key, ref upgrades);
        }

        foreach (KvTableStore.RowUpdate row in rows)
        {
            string rowKey = keys.BuildRowKey(row.RowId);
            byte[] rowValue = row.NewRowData;   // already the enveloped storage value (EncodeStorageValue)
            AddLockKey(rowKey, keys.RowBucketPrefix);

            if (!isBranch)
            {
                bool compared = compare is not null && compare.Key == rowKey;
                uniqueByKey[rowKey] = false;
                setItems.Add(new KahunaSetKeyValueRequestItem
                {
                    TransactionId = tx.TransactionId,
                    Key = rowKey,
                    Value = rowValue,
                    CompareValue = null,
                    CompareRevision = compared ? compare!.Revision : -1,
                    Flags = compared ? KeyValueFlags.Set | KeyValueFlags.SetIfEqualToRevision : KeyValueFlags.Set,
                    ExpiresMs = 0,
                    Durability = KeyValueDurability.Persistent
                });
            }

            // Out-of-line values the new row writes, and the old ones it no longer points at. Both ride
            // the row's lock list and batches, so the pointer and its target never disagree after commit.
            IReadOnlyList<LargeValueWrite>? largeValues = row.LargeValues;
            for (int v = 0; largeValues is not null && v < largeValues.Count; v++)
            {
                string valueKey = keys.BuildLargeValueKey(row.RowId, largeValues[v].VariableOrdinal);
                AddLockKey(valueKey, null);

                if (!isBranch)
                {
                    uniqueByKey[valueKey] = false;
                    setItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = valueKey, Value = largeValues[v].StorageValue, CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                }
            }

            IReadOnlyList<int>? largeValueDeletes = row.LargeValueDeletes;
            for (int v = 0; largeValueDeletes is not null && v < largeValueDeletes.Count; v++)
            {
                string valueKey = keys.BuildLargeValueKey(row.RowId, largeValueDeletes[v]);
                AddLockKey(valueKey, null);

                if (!isBranch)
                    deleteItems.Add(new KahunaDeleteKeyValueRequestItem { TransactionId = tx.TransactionId, Key = valueKey, Durability = KeyValueDurability.Persistent });
            }

            // Indexed loops: foreach over the IReadOnlyList interface boxes the list enumerator
            // on the heap once per row per loop.
            IReadOnlyList<KvTableStore.IndexDelete>? oldIndexEntries = row.OldIndexEntries;
            for (int e = 0; oldIndexEntries is not null && e < oldIndexEntries.Count; e++)
            {
                KvTableStore.IndexDelete old = oldIndexEntries[e];
                string kvKey = old.Unique
                    ? keys.BuildUniqueIndexKey(old.IndexId, old.Key)
                    : keys.BuildNonUniqueIndexKey(old.IndexId, old.Key, old.RowId);
                AddLockKey(kvKey, upgradeReads ? keys.BuildIndexBucketPrefix(old.IndexId) : null);

                if (!isBranch)
                {
                    deleteItems.Add(new KahunaDeleteKeyValueRequestItem { TransactionId = tx.TransactionId, Key = kvKey, Durability = KeyValueDurability.Persistent });
                    (deleteKeys ??= new(StringComparer.Ordinal)).Add(kvKey);
                }
            }

            IReadOnlyList<KvTableStore.IndexWrite>? newIndexEntries = row.NewIndexEntries;
            for (int e = 0; newIndexEntries is not null && e < newIndexEntries.Count; e++)
            {
                KvTableStore.IndexWrite newIx = newIndexEntries[e];
                string kvKey = newIx.Unique
                    ? keys.BuildUniqueIndexKey(newIx.IndexId, newIx.Key)
                    : keys.BuildNonUniqueIndexKey(newIx.IndexId, newIx.Key, row.RowId);

                if (newIx.Unique && !seenUniqueNew.Add(kvKey))
                    throw new CamusDBException(CamusDBErrorCodes.DuplicateUniqueKeyValue, $"Duplicate entry for key '{keys.DuplicateKeyLabel(newIx.IndexId)}'");

                AddLockKey(kvKey, upgradeReads ? keys.BuildIndexBucketPrefix(newIx.IndexId) : null);

                if (!isBranch)
                {
                    // Overwrite = include-only rewrite of an existing unique key owned by this row:
                    // Set (overwrite), not SetIfNotExists which would no-op on the existing key.
                    bool uniqueInsert = newIx.Unique && !newIx.Overwrite;
                    uniqueByKey[kvKey] = uniqueInsert;
                    (newEntryItems ??= []).Add((
                        new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = kvKey, Value = BranchKvCodec.EncodeIndexRowId(row.RowId, newIx.IncludeTuple ?? default), CompareValue = null, CompareRevision = -1, Flags = uniqueInsert ? KeyValueFlags.SetIfNotExists : KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent },
                        kvKey,
                        uniqueInsert));
                }
            }
        }

        tx.ReserveMutations(lockKeys.Count, keys.RowBucketPrefix);

        await UpgradeSharedPointLocksAsync(tx, upgrades, cancellationToken).ConfigureAwait(false);

        // Phase 1 — acquire every exclusive lock in one round-trip.
        if (!await AcquireManyWithRetry(tx, lockKeys, cancellationToken, aborts).ConfigureAwait(false))
            return;

        if (!isBranch)
        {
            // A new unique entry whose key an old entry of this batch still holds is written after the
            // deletes; every other new entry rides with the rows.
            List<KahunaSetKeyValueRequestItem>? afterDeletes = null;
            for (int e = 0; newEntryItems is not null && e < newEntryItems.Count; e++)
            {
                (KahunaSetKeyValueRequestItem item, string key, bool uniqueInsert) = newEntryItems[e];
                if (uniqueInsert && deleteKeys is not null && deleteKeys.Contains(key))
                    (afterDeletes ??= []).Add(item);
                else
                    setItems.Add(item);
            }

            // Phase 2a (root) — write the row blobs first (see the class summary), with the out-of-line
            // values and the new index entries that need no old entry gone.
            if (!await SetManyWithRetry(tx, setItems, uniqueByKey, cancellationToken, aborts, compare: compare).ConfigureAwait(false))
            {
                if (compare is { RowChanged: true })
                    tx.ReturnMutations(lockKeys.Count);

                return;
            }

            // Phase 2b (root) — physically delete old index entries and old out-of-line values.
            if (!await DeleteManyWithRetry(tx, deleteItems, cancellationToken, aborts).ConfigureAwait(false))
                return;

            // Phase 2c (root) — new unique entries on keys the deletes just freed.
            if (afterDeletes is not null && !await SetManyWithRetry(tx, afterDeletes, uniqueByKey, cancellationToken, aborts).ConfigureAwait(false))
                return;
        }
        else
        {
            // Phase 2 (branch) — tombstone old entries; write row blobs and non-unique new
            // entries in a batch; handle unique new entries individually (post-lock ancestry probe).
            List<KahunaSetKeyValueRequestItem> batchItems = [];
            Dictionary<string, bool> batchByKey = new();

            // Same shape as the batch insert path: resolve every unique entry's write flags up front,
            // one probe per ancestry level for the whole batch, with all locks already held.
            List<KvBranchReader.BranchUniqueFlagRequest> flagRequests = [];

            foreach (KvTableStore.RowUpdate row in rows)
            {
                IReadOnlyList<KvTableStore.IndexWrite>? uniqueCandidates = row.NewIndexEntries;
                for (int e = 0; uniqueCandidates is not null && e < uniqueCandidates.Count; e++)
                {
                    KvTableStore.IndexWrite newIx = uniqueCandidates[e];

                    if (newIx.Unique && !newIx.Overwrite)
                        flagRequests.Add(new KvBranchReader.BranchUniqueFlagRequest(newIx.IndexId, newIx.Key, keys.BuildUniqueIndexKey(newIx.IndexId, newIx.Key), row.RowId));
                }
            }

            Dictionary<string, KeyValueFlags> uniqueFlags =
                await branch.ResolveBranchUniqueFlagsBatchAsync(tx, flagRequests, cancellationToken).ConfigureAwait(false);

            foreach (KvTableStore.RowUpdate row in rows)
            {
                string rowKey = keys.BuildRowKey(row.RowId);
                byte[] rowValue = row.NewRowData;   // already the enveloped storage value (EncodeStorageValue)
                batchItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = rowKey, Value = rowValue, CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                batchByKey[rowKey] = false;

                IReadOnlyList<LargeValueWrite>? largeValues = row.LargeValues;
                for (int v = 0; largeValues is not null && v < largeValues.Count; v++)
                {
                    string valueKey = keys.BuildLargeValueKey(row.RowId, largeValues[v].VariableOrdinal);
                    batchItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = valueKey, Value = largeValues[v].StorageValue, CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                    batchByKey[valueKey] = false;
                }

                // A value the row no longer points at is tombstoned, not deleted: an ancestor may hold
                // a value under the same key, and without a level-0 tombstone the lineage walk would
                // resurface it.
                IReadOnlyList<int>? largeValueDeletes = row.LargeValueDeletes;
                for (int v = 0; largeValueDeletes is not null && v < largeValueDeletes.Count; v++)
                {
                    string valueKey = keys.BuildLargeValueKey(row.RowId, largeValueDeletes[v]);
                    batchItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = valueKey, Value = BranchKvCodec.EncodeTombstone(), CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                    batchByKey[valueKey] = false;
                }

                IReadOnlyList<KvTableStore.IndexDelete>? oldIndexEntries = row.OldIndexEntries;
                for (int e = 0; oldIndexEntries is not null && e < oldIndexEntries.Count; e++)
                {
                    KvTableStore.IndexDelete old = oldIndexEntries[e];
                    string kvKey = old.Unique
                        ? keys.BuildUniqueIndexKey(old.IndexId, old.Key)
                        : keys.BuildNonUniqueIndexKey(old.IndexId, old.Key, old.RowId);
                    batchItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = kvKey, Value = BranchKvCodec.EncodeTombstone(), CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                    batchByKey[kvKey] = false;
                }

                IReadOnlyList<KvTableStore.IndexWrite>? newIndexEntries = row.NewIndexEntries;
                for (int e = 0; newIndexEntries is not null && e < newIndexEntries.Count; e++)
                {
                    KvTableStore.IndexWrite newIx = newIndexEntries[e];
                    string kvKey = newIx.Unique
                        ? keys.BuildUniqueIndexKey(newIx.IndexId, newIx.Key)
                        : keys.BuildNonUniqueIndexKey(newIx.IndexId, newIx.Key, row.RowId);
                    byte[] value = BranchKvCodec.EncodeIndexRowId(row.RowId, newIx.IncludeTuple ?? default);

                    if (!newIx.Unique || newIx.Overwrite)
                    {
                        // Non-unique, or an include-only rewrite of an existing unique key owned by this
                        // row: plain Set (overwrite in place).
                        batchItems.Add(new KahunaSetKeyValueRequestItem { TransactionId = tx.TransactionId, Key = kvKey, Value = value, CompareValue = null, CompareRevision = -1, Flags = KeyValueFlags.Set, ExpiresMs = 0, Durability = KeyValueDurability.Persistent });
                        batchByKey[kvKey] = false;
                    }
                    else
                    {
                        KeyValueFlags flags = uniqueFlags[kvKey];

                        (KeyValueResponseType type, _, _) = await retry.RetryOnMustRetryRegistered(tx, "unique index entry write", kvKey,
                            (coordinatorKey, operationId) => kahuna.LocateAndTrySetKeyValue(tx.TransactionId, kvKey, value, null, -1, locks.WriteFlags(tx, flags), 0, KeyValueDurability.Persistent, cancellationToken, coordinatorKey: coordinatorKey, operationId: operationId),
                            cancellationToken
                        ).ConfigureAwait(false);

                        if (type == KeyValueResponseType.NotSet)
                            throw new CamusDBException(CamusDBErrorCodes.DuplicateUniqueKeyValue, $"Duplicate entry for key '{keys.DuplicateKeyLabel(newIx.IndexId)}'");
                        if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.Aborted)
                            throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, $"Write conflict on {kvKey}; a concurrent transaction holds a lock — retry the operation from BeginAsync");
                        if (type is not (KeyValueResponseType.Set or KeyValueResponseType.NotSet))
                            throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Batch update failed for branch unique key {kvKey}: {type}");

                        tx.TrackModified(kvKey, KeyValueDurability.Persistent);
                    }
                }
            }

            if (!await SetManyWithRetry(tx, batchItems, batchByKey, cancellationToken, aborts).ConfigureAwait(false))
                return;
        }

        // Track all modified keys for 2PC commit. Locks were already tracked inside AcquireManyWithRetry.
        tx.TrackModifiedRange(lockKeys, KeyValueDurability.Persistent);
    }

    /// <summary>
    /// Takes the exclusive lock on every row key of a mutation chunk, in one round trip, before the
    /// write phase reads those rows. See <see cref="KvTableStore.LockAndReadRowsForMutationAsync"/>.
    ///
    /// <para>Only a pessimistic transaction below Serializable locks here. An optimistic transaction
    /// takes no explicit locks (its folded reads are validated at commit), and a Serializable read-write
    /// transaction already holds a shared point lock from its read until commit, and the write upgrades
    /// it to exclusive (<see cref="UpgradeSharedPointLocksAsync"/>), so its path is unchanged. The locks join the coordinator working set like every other
    /// exclusive point lock, and the later <see cref="UpdateRowsBatch"/> or <see cref="DeleteRowsBatch"/>
    /// asks for the same keys again under the same transaction.</para>
    /// </summary>
    internal async Task AcquireRowLocksForMutationAsync(KvTransaction tx, IReadOnlyList<ObjectIdValue> rowIds, CancellationToken cancellationToken = default, RetryableAbortSink? aborts = null)
    {
        if (rowIds.Count == 0)
            return;

        if (tx.Locking == KeyValueTransactionLocking.Optimistic || KvRangeLockManager.IsSerializableReadWrite(tx))
            return;

        HashSet<string> seen = new(rowIds.Count, StringComparer.Ordinal);
        List<(string key, int expiresMs, KeyValueDurability durability)> lockKeys = new(rowIds.Count);

        for (int i = 0; i < rowIds.Count; i++)
        {
            string rowKey = keys.BuildRowKey(rowIds[i]);
            if (seen.Add(rowKey))
                lockKeys.Add((rowKey, 0, KeyValueDurability.Persistent));
        }

        await AcquireManyWithRetry(tx, lockKeys, cancellationToken, aborts).ConfigureAwait(false);
    }

    /// <summary>
    /// Takes the exclusive row-key lock of every row in <paramref name="rowIds"/> for a row-locking
    /// read (<c>SELECT … FOR UPDATE</c>), in one batched round trip plus resends, and returns which
    /// rows another transaction holds. The lock is the one an UPDATE or DELETE of the row takes, so a
    /// later write of the row in the same transaction asks again and is granted at once.
    ///
    /// <para>Unlike <see cref="AcquireRowLocksForMutationAsync"/> it locks at <b>every</b> isolation
    /// level. A Serializable UPDATE relies on its exclusive point lock and takes the key lock at write; a
    /// FOR UPDATE writes nothing, and without the key lock a Read Committed FOR UPDATE of the same row
    /// would not see it, because the key-lock grant does not consult range locks. The caller refuses an
    /// optimistic transaction, which takes no locks at all.</para>
    ///
    /// <para>Returns null unless <paramref name="policy"/> is <see cref="RowLockWaitPolicy.SkipLocked"/>.
    /// For SKIP LOCKED, the array is aligned with <paramref name="rowIds"/> and true marks a row that
    /// another transaction holds: it was not locked and must not be read or returned. NOWAIT throws
    /// <see cref="CamusDBErrorCodes.LockNotAvailable"/> on a held row at once. The default waits for the
    /// holder under the wait-die rule of an UPDATE (<see cref="AcquireManyWithRetry"/>) and throws
    /// <see cref="CamusDBErrorCodes.TransactionConflict"/> when it may not wait or the wait runs out.</para>
    /// </summary>
    internal async Task<bool[]?> AcquireRowLocksForLockingReadAsync(
        KvTransaction tx,
        IReadOnlyList<ObjectIdValue> rowIds,
        RowLockWaitPolicy policy,
        CancellationToken cancellationToken = default)
    {
        if (rowIds.Count == 0)
            return policy == RowLockWaitPolicy.SkipLocked ? [] : null;

        if (tx.Locking == KeyValueTransactionLocking.Optimistic)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "An optimistic transaction takes no row locks");

        HashSet<string> seen = new(rowIds.Count, StringComparer.Ordinal);
        List<(string key, int expiresMs, KeyValueDurability durability)> lockKeys = new(rowIds.Count);

        for (int i = 0; i < rowIds.Count; i++)
        {
            string rowKey = keys.BuildRowKey(rowIds[i]);
            if (seen.Add(rowKey))
                lockKeys.Add((rowKey, 0, KeyValueDurability.Persistent));
        }

        HashSet<string>? heldByOthers = policy == RowLockWaitPolicy.SkipLocked ? new(StringComparer.Ordinal) : null;

        await AcquireManyWithRetry(tx, lockKeys, cancellationToken, aborts: null, policy, heldByOthers).ConfigureAwait(false);

        if (heldByOthers is null)
            return null;

        bool[] skipped = new bool[rowIds.Count];
        if (heldByOthers.Count == 0)
            return skipped;

        for (int i = 0; i < rowIds.Count; i++)
            skipped[i] = heldByOthers.Contains(keys.BuildRowKey(rowIds[i]));

        return skipped;
    }

    // -----------------------------------------------------------------------
    // Batched delete path (mass delete / drop index / drop table)
    // -----------------------------------------------------------------------

    /// <summary>
    /// Deletes many rows (and their index entries).
    ///
    /// For root databases, issues a physical batch KV delete via two round-trips
    /// (<see cref="IKahuna.LocateAndTryAcquireManyExclusiveLocks"/> then
    /// <see cref="IKahuna.LocateAndTryDeleteManyKeyValue"/>). An optimistic transaction, which takes
    /// no lock in the first of them, deletes the row keys in a round trip of their own before the
    /// index entries and out-of-line values: the row delete is the write that is refused while
    /// another transaction holds the row, and an entry delete evaluated before it could find nothing
    /// where an index backfill batch holding the row is about to write (see the class summary).
    ///
    /// For branch databases, writes a <see cref="BranchKvKind.Tombstone"/> to every key
    /// in the level-0 overlay instead.  Physical deletes would leave no level-0 entry,
    /// letting the ancestry merge re-surface the rows from ancestor namespaces.
    /// </summary>
    internal async Task DeleteRowsBatch(KvTransaction tx, IReadOnlyList<KvTableStore.RowDelete> rows, CancellationToken cancellationToken = default)
    {
        if (rows.Count == 0)
            return;

        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        List<string> deleteKeys = [];
        List<string> rowKeys = new(rows.Count);

        // Rows the write phase re-read, and index slots a lookup read, carry this transaction's Shared
        // point locks; they are upgraded before the delete (see UpgradeSharedPointLocksAsync).
        bool upgradeReads = KvRangeLockManager.IsSerializableReadWrite(tx);
        List<(string BucketPrefix, string Key)>? upgrades = null;

        foreach (KvTableStore.RowDelete row in rows)
        {
            string rowKey = keys.BuildRowKey(row.RowId);
            deleteKeys.Add(rowKey);
            rowKeys.Add(rowKey);

            if (upgradeReads)
                CollectSharedPointLock(tx, keys.RowBucketPrefix, rowKey, ref upgrades);

            IReadOnlyList<int>? largeValueOrdinals = row.LargeValueOrdinals;
            for (int v = 0; largeValueOrdinals is not null && v < largeValueOrdinals.Count; v++)
                deleteKeys.Add(keys.BuildLargeValueKey(row.RowId, largeValueOrdinals[v]));

            IReadOnlyList<KvTableStore.IndexDelete>? indexEntries = row.IndexEntries;
            for (int e = 0; indexEntries is not null && e < indexEntries.Count; e++)
            {
                KvTableStore.IndexDelete ix = indexEntries[e];
                string kvKey = ix.Unique
                    ? keys.BuildUniqueIndexKey(ix.IndexId, ix.Key)
                    : keys.BuildNonUniqueIndexKey(ix.IndexId, ix.Key, ix.RowId);
                deleteKeys.Add(kvKey);

                // Forgotten at write time, before the delete commits: if this transaction rolls back the
                // next lookup merely re-reads the index, whereas a stale entry would cost a failed row read.
                if (ix.Unique)
                    rowIdCache?.Remove(kvKey);

                if (upgradeReads)
                    CollectSharedPointLock(tx, keys.BuildIndexBucketPrefix(ix.IndexId), kvKey, ref upgrades);
            }
        }

        tx.ReserveMutations(deleteKeys.Count, keys.RowBucketPrefix);

        await UpgradeSharedPointLocksAsync(tx, upgrades, cancellationToken).ConfigureAwait(false);

        if (branch.IsBranch)
        {
            // Branch: write tombstones so the ancestry merge suppresses inherited rows.
            List<(string key, int expiresMs, KeyValueDurability durability)> lockKeys =
                deleteKeys.Select(k => (k, 0, KeyValueDurability.Persistent)).ToList();

            List<KahunaSetKeyValueRequestItem> tombstoneItems = deleteKeys.Select(k => new KahunaSetKeyValueRequestItem
            {
                TransactionId = tx.TransactionId,
                Key = k,
                Value = BranchKvCodec.EncodeTombstone(),
                CompareValue = null,
                CompareRevision = -1,
                Flags = KeyValueFlags.Set,
                ExpiresMs = 0,
                Durability = KeyValueDurability.Persistent
            }).ToList();

            await AcquireManyWithRetry(tx, lockKeys, cancellationToken).ConfigureAwait(false);
            await SetManyWithRetry(tx, tombstoneItems, new Dictionary<string, bool>(), cancellationToken).ConfigureAwait(false);

            tx.TrackModifiedRange(deleteKeys, KeyValueDurability.Persistent);
        }
        else
        {
            await DeleteKeysBatch(tx, deleteKeys, cancellationToken, rowKeysFirst: rowKeys).ConfigureAwait(false);
        }
    }

    // -----------------------------------------------------------------------
    // Shared batch primitives
    // -----------------------------------------------------------------------

    /// <summary>
    /// Records <paramref name="key"/> for an S→X upgrade when the transaction holds a Shared point
    /// lock on it. Call it only for a Serializable read-write transaction, and only for a key in a
    /// bucket that a read path point-locks (rows and index entries, never large values).
    /// </summary>
    private static void CollectSharedPointLock(
        KvTransaction tx,
        string bucketPrefix,
        string key,
        ref List<(string BucketPrefix, string Key)>? upgrades)
    {
        if (KvRangeLockManager.HasSharedPointLock(tx, bucketPrefix, key))
            (upgrades ??= []).Add((bucketPrefix, key));
    }

    /// <summary>
    /// Upgrades to Exclusive every Shared point lock that a batch is about to write, before the batch
    /// takes its key locks or sends its sets. This is the batched form of the upgrade that
    /// <see cref="KvRowAccessor.WriteRow"/> and the <see cref="KvIndexAccessor"/> write paths make per key.
    ///
    /// <para><b>Why a batch must upgrade.</b> A Serializable read-write transaction holds a Shared point
    /// lock on each key it read, until commit. Shared locks are compatible, so two transactions can both
    /// read the same row. Kahuna refuses a set into a key under a foreign range lock of any mode with
    /// <c>MustRetry</c>. If both transactions sent their sets without an upgrade, each set would wait for
    /// the other's Shared lock, and that lock stays until its owner ends. The set path orders the two by
    /// wait-die too (<see cref="SetManyWithRetry"/>), but only after the set reached Kahuna. The upgrade
    /// takes the Exclusive lock first, so the key is held against new readers before the write.</para>
    ///
    /// <para><b>How the upgrade breaks the tie.</b> The upgrade is an Exclusive range-lock acquire. Kahuna
    /// refuses it with <c>AlreadyLocked</c> and names the holder, so
    /// <see cref="KvRangeLockManager"/> applies wait-die: a younger requester aborts at once with
    /// <see cref="CamusDBErrorCodes.TransactionConflict"/> and releases its Shared lock, and an older one
    /// waits for the younger to end. A successful upgrade replaces the Shared entry in the transaction's
    /// lock tracking, so a later write to the same key does not upgrade again.</para>
    ///
    /// <para>A key covered only by an escalated whole-bucket Shared lock has no point entry and is not
    /// upgraded, the same as on the per-row paths.</para>
    /// </summary>
    private async Task UpgradeSharedPointLocksAsync(
        KvTransaction tx,
        List<(string BucketPrefix, string Key)>? upgrades,
        CancellationToken cancellationToken)
    {
        if (upgrades is null)
            return;

        for (int i = 0; i < upgrades.Count; i++)
            await locks.UpgradeToExclusivePointLockAsync(tx, upgrades[i].BucketPrefix, upgrades[i].Key, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Locks and physically deletes an arbitrary key list in two round-trips. Callers must have
    /// already decided that a physical delete is correct here — on a branch that is only true for a
    /// key space being abandoned outright, never for a row a scan could still inherit.
    /// </summary>
    /// <summary>
    /// Locks and physically deletes <paramref name="deleteKeys"/>. With <paramref name="rowKeysFirst"/>,
    /// an optimistic transaction (which the lock phase skips) deletes those keys in a round trip of
    /// their own before the rest, so that its exclusion of the rows' other writers is established
    /// before anything that depends on it is evaluated (see <see cref="DeleteRowsBatch"/>). A
    /// pessimistic transaction holds every key before the first delete, and deletes them in one.
    /// </summary>
    private async Task DeleteKeysBatch(KvTransaction tx, List<string> deleteKeys, CancellationToken cancellationToken, List<string>? rowKeysFirst = null)
    {
        if (deleteKeys.Count == 0)
            return;

        // Start the deferred session before building delete items that embed tx.TransactionId.
        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        List<(string key, int expiresMs, KeyValueDurability durability)> lockKeys =
            deleteKeys.Select(k => (k, 0, KeyValueDurability.Persistent)).ToList();

        await AcquireManyWithRetry(tx, lockKeys, cancellationToken).ConfigureAwait(false);

        bool rowsLead = rowKeysFirst is { Count: > 0 }
            && rowKeysFirst.Count < deleteKeys.Count
            && tx.Locking == KeyValueTransactionLocking.Optimistic;

        if (rowsLead)
        {
            HashSet<string> leading = new(rowKeysFirst!, StringComparer.Ordinal);
            await DeleteManyWithRetry(tx, DeleteItems(tx, rowKeysFirst!), cancellationToken).ConfigureAwait(false);
            await DeleteManyWithRetry(tx, DeleteItems(tx, deleteKeys.Where(k => !leading.Contains(k)).ToList()), cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await DeleteManyWithRetry(tx, DeleteItems(tx, deleteKeys), cancellationToken).ConfigureAwait(false);
        }

        // Locks were already tracked inside AcquireManyWithRetry.
        tx.TrackModifiedRange(deleteKeys, KeyValueDurability.Persistent);
    }

    private static List<KahunaDeleteKeyValueRequestItem> DeleteItems(KvTransaction tx, List<string> deleteKeys)
        => deleteKeys.Select(k => new KahunaDeleteKeyValueRequestItem
        {
            TransactionId = tx.TransactionId,
            Key = k,
            Durability = KeyValueDurability.Persistent
        }).ToList();

    /// <summary>
    /// Takes the exclusive lock on every key of <paramref name="lockKeys"/> in one round trip per round,
    /// waiting out transient answers and, under wait-die, keys another transaction holds. Returns false
    /// only when a retryable abort was recorded in <paramref name="aborts"/> instead of thrown (see
    /// <see cref="RetryableAbortSink"/>); the caller must stop.
    ///
    /// <para>Optimistic transactions take no explicit exclusive WRITE locks: each confirmed write folds
    /// an implicit point lock into the coordinator working set, and write-write conflicts are detected
    /// at commit. Under Serializable the read/scan paths still take shared range/point locks, gated on
    /// the isolation level rather than on <see cref="KvTransaction.Locking"/>.</para>
    ///
    /// <para><b>A key with no answer is still pending.</b> Kahuna splits the keys into one group per
    /// leader node and stops each group at its first key that is not <c>Locked</c>: the keys after it
    /// get no answer at all. Such a key is neither locked nor refused, so it goes into the next round
    /// with the transient ones. Treating the silence as success would let a caller read and then write
    /// a row it believes it locked while another writer can still change it.</para>
    ///
    /// <para><b>What a held key does.</b> An <c>AlreadyLocked</c> answer names the holder.
    /// <list type="bullet">
    /// <item><see cref="RowLockWaitPolicy.Wait"/>, every write path and a plain <c>FOR UPDATE</c>: the
    /// wait-die rule of <see cref="KvRangeLockManager"/>. The held key goes into the next round, after
    /// the back-off, when the transaction is older than every holder the round named or holds nothing,
    /// until <see cref="CamusDBOptions.LockWaitDeadlineMs"/>. Otherwise, and at the deadline, the call
    /// ends with <see cref="CamusDBErrorCodes.TransactionConflict"/>. The keys the round granted count as
    /// holdings before this decision (<see cref="KvTransaction.MarkHoldsKeyLocks"/>): the answers of
    /// parallel groups come in no fixed order, so a grant listed after the refusal is still one.</item>
    /// <item><see cref="RowLockWaitPolicy.NoWait"/>: the call ends at once with
    /// <see cref="CamusDBErrorCodes.LockNotAvailable"/>, whatever the ages.</item>
    /// <item><see cref="RowLockWaitPolicy.SkipLocked"/>: the key is recorded in
    /// <paramref name="heldByOthers"/> and left unlocked, and the keys its group did not answer are sent
    /// again at once. A round in which only refused keys stopped the groups waits for nothing, so it does
    /// not back off or spend the retry budget. Every group answers at least one key per round, so the
    /// pending set shrinks and the loop ends.</item>
    /// </list></para>
    ///
    /// <para>A round whose only unresolved keys are held keys spends no attempt of the retry budget: its
    /// wait is bounded by the deadline, as a range-lock wait is. A held key is sent again under a fresh
    /// operation id, because its denied attempt is finished and the same id would only replay the denial.</para>
    /// </summary>
    private async Task<bool> AcquireManyWithRetry(
        KvTransaction tx,
        List<(string key, int expiresMs, KeyValueDurability durability)> lockKeys,
        CancellationToken ct,
        RetryableAbortSink? aborts = null,
        RowLockWaitPolicy policy = RowLockWaitPolicy.Wait,
        HashSet<string>? heldByOthers = null)
    {
        if (policy == RowLockWaitPolicy.SkipLocked)
            ArgumentNullException.ThrowIfNull(heldByOthers);

        // Start the deferred session before the optimistic check so that the write calls that
        // follow (SetManyWithRetry / DeleteManyWithRetry) have a valid TransactionId.
        await tx.EnsureSessionStartedAsync(ct, keys.TableKeyPrefix).ConfigureAwait(false);

        if (tx.Locking == KeyValueTransactionLocking.Optimistic)
            return true;

        List<(string, int, KeyValueDurability)> pending = new(lockKeys);
        long deadline = retry.LockWaitDeadlineTicks();
        long replicationDeadline = retry.ReplicationWaitDeadlineTicks();
        int retries = 0;
        int rounds = 0;

        // Bind one operation id to the current pending batch declaration. It folds every acquired
        // exclusive point lock into the coordinator working set as one registered operation, so
        // commit/rollback release them. See the class summary for the reuse-versus-mint rule.
        TransactionOperationId lockBatchOperationId = TransactionOperationId.NewRandom();

        while (pending.Count > 0)
        {
            // A forward the dead partition leader refused answers nothing for any key (null): the whole
            // batch is transient and is resent unchanged, under the same id, after the ordinary wait.
            List<(KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder)>? responses =
                await KahunaRetryPolicy.InvokeOrUnanswered(
                    () => kahuna.LocateAndTryAcquireManyExclusiveLocks(tx.TransactionId, pending, ct, tx.CoordinatorKey, lockBatchOperationId),
                    ct).ConfigureAwait(false);

            // Queue transient and held keys for the next round; fail on hard answers. A held key is only
            // noted here: whether the transaction may wait for it depends on every grant in the round.
            List<(string, int, KeyValueDurability)> retryBatch = [];
            TransientAnswers transients = default;
            if (responses is null)
                retryBatch.AddRange(pending);

            bool granted = false;
            string? heldKey = null;
            bool olderThanEveryHolder = true;

            foreach ((KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder) in responses ?? [])
            {
                if (type == KeyValueResponseType.Locked)
                {
                    // The coordinator owns the folded point locks and releases them at finalize, so the
                    // transaction keeps only the fact that it holds one, for the wait-die rule.
                    granted = true;
                    if (options.LockTracingEnabled)
                        Log.LogPointLockAcquired(logger, key, tx.UniqueId);
                    continue;
                }

                if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
                {
                    transients.Count(type);
                    retryBatch.Add((key, 0, durability));
                    continue;
                }

                if (type == KeyValueResponseType.AlreadyLocked)
                {
                    if (policy == RowLockWaitPolicy.SkipLocked)
                    {
                        heldByOthers!.Add(key);
                        continue;
                    }

                    heldKey ??= key;
                    olderThanEveryHolder &= KvRangeLockManager.RequesterIsOlder(tx, holder);
                    retryBatch.Add((key, 0, durability));
                    continue;
                }

                // A range that lost quorum or changed leadership (e.g. under a partition) aborts the
                // lock acquisition; that is transient and retryable from BeginAsync, not corruption.
                if (type == KeyValueResponseType.Aborted)
                {
                    RetryableAbortSink.Raise(aborts,
                        new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, $"Lock acquisition on {key} was aborted by Kahuna — retry the operation from BeginAsync"),
                        ServerDiagnostics.Tags.AbortSite.AcquireMany);
                    return false;
                }

                throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Failed to acquire lock on {key}: {type}");
            }

            if (granted)
                tx.MarkHoldsKeyLocks();

            // One clock reading for the held-key decision and the transient deadline below, so a round
            // that decided to wait for a holder is not then failed as past the deadline.
            long now = Stopwatch.GetTimestamp();

            if (heldKey is not null)
            {
                if (policy == RowLockWaitPolicy.NoWait)
                {
                    RetryableAbortSink.Raise(aborts,
                        new CamusDBException(CamusDBErrorCodes.LockNotAvailable, $"Key {messages.DescribeKey(heldKey)} is locked by another transaction, and NOWAIT was requested"),
                        ServerDiagnostics.Tags.AbortSite.AcquireMany);
                    return false;
                }

                bool mayWait = olderThanEveryHolder || tx.HoldsNoLocksOrWrites;
                if (!mayWait || now >= deadline)
                {
                    RetryableAbortSink.Raise(aborts,
                        new CamusDBException(CamusDBErrorCodes.TransactionConflict, messages.HeldKeyLockMessage(tx, heldKey, waited: mayWait)),
                        ServerDiagnostics.Tags.AbortSite.AcquireMany);
                    return false;
                }
            }

            // The keys a group did not answer, because an earlier key of the group was not granted.
            if (responses is not null)
                AddUnansweredKeys(pending, responses, retryBatch);

            if (retryBatch.Count == 0)
                return true;

            // Only refused keys (recorded in heldByOthers) stopped the groups: there is nothing to wait
            // for, so the unanswered keys go out again at once, as a new, smaller declaration. The set
            // must have shrunk; a round that answered nothing goes through the bounded wait below.
            if (responses is not null && !transients.Any && heldKey is null && retryBatch.Count < pending.Count)
            {
                lockBatchOperationId = TransactionOperationId.NewRandom();
                pending = retryBatch;
                continue;
            }

            if (transients.DeadlinePassed(now, deadline, replicationDeadline))
            {
                RetryableAbortSink.Raise(aborts,
                    new CamusDBException(
                        CamusDBErrorCodes.TransactionMustRetry,
                        transients.DeadlineMessage(messages, tx, "batched exclusive lock acquisition", retryBatch.Select(r => r.Item1).ToList(), retryBatch.Count)),
                    ServerDiagnostics.Tags.AbortSite.AcquireMany);
                return false;
            }

            // A round that waits only for holders is bounded by the deadline checked above.
            bool spendsAttempt = transients.CountsAgainstRetryBudget && (heldKey is null || transients.Any);
            if (spendsAttempt && ++retries >= KahunaRetryPolicy.MaxKahunaRetries)
            {
                RetryableAbortSink.Raise(aborts,
                    new CamusDBException(
                        CamusDBErrorCodes.TransactionMustRetry,
                        messages.WriteConflictMessage(tx, "batched exclusive lock acquisition", retryBatch.Select(r => r.Item1).ToList(), retryBatch.Count)),
                    ServerDiagnostics.Tags.AbortSite.AcquireMany);
                return false;
            }

            ServerDiagnostics.AddKvRetryWait(heldKey is null
                ? "acquire_many"
                : olderThanEveryHolder ? "keylock_holder_wait" : "keylock_empty_requester_wait");
            await Task.Delay(KahunaRetryPolicy.RetryDelayMs(rounds++), ct).ConfigureAwait(false);

            // A shrinking pending set (some keys were confirmed Locked) is a new, smaller declaration —
            // register it under a fresh id. So is a round with a held key: its attempt was denied and is
            // finished, and the same id would only replay the denial. An unchanged set of transient keys
            // is the identical batch resent (e.g. a lost completion ack) — keep the id so the coordinator
            // replays idempotently.
            if (retryBatch.Count != pending.Count || heldKey is not null)
                lockBatchOperationId = TransactionOperationId.NewRandom();
            pending = retryBatch;
        }

        return true;
    }

    /// <summary>
    /// Writes every item of a batch in one round trip. A transactional set-many is all-or-nothing in
    /// Kahuna: either every item answers <c>Set</c> and is staged, or no item is staged. A refused item
    /// answers <c>NotSet</c>, a transient item <c>MustRetry</c> or <c>WaitingForReplication</c>, and
    /// every item that passed its own condition but was held back by a sibling answers
    /// <c>NotApplied</c>. A round with a transient answer is therefore resent whole, under the same
    /// operation id, since nothing of it was answered finally. The exception is a batch Kahuna could
    /// stage only in part (see the class summary): its <c>Set</c> items are staged for good, and the
    /// resend covers only the rest, under a fresh id because the declaration shrank.
    ///
    /// <para><paramref name="uniqueByKey"/> marks the keys whose <c>NotSet</c> means a genuine
    /// duplicate. The whole answer is read before the first such key is thrown as
    /// <see cref="CamusDBErrorCodes.DuplicateUniqueKeyValue"/>, so the keys a partially staged batch did
    /// set are recorded as modified before the throw and the transaction's account of what Kahuna holds
    /// stays exact. For every other key a <c>NotSet</c> mirrors the per-row path and is acceptable: the
    /// key already holds its value, and the items it held back are resent without it.</para>
    ///
    /// <para><paramref name="refused"/> receives each key whose <c>NotSet</c> was accepted, for a caller
    /// that must look at what the key already holds (see <see cref="PutIndexEntriesBatch"/>).</para>
    ///
    /// <para><b>A held-back key waits under wait-die.</b> Kahuna answers <c>MustRetry</c> for a key
    /// that another transaction's range, point or prefix lock covers, or that carries its live write
    /// intent, and names that transaction as the holder. The rule is the one of
    /// <see cref="AcquireManyWithRetry"/>: the batch waits, until
    /// <see cref="CamusDBOptions.LockWaitDeadlineMs"/>, when the transaction is older than every holder
    /// the round named or holds nothing. Otherwise it ends at once with
    /// <see cref="CamusDBErrorCodes.TransactionConflict"/>. Without the rule, two Serializable
    /// transactions that each scan a range and then write into the range of the other wait for each
    /// other, and the first to reach the deadline fails whatever its age. A <c>MustRetry</c> that names
    /// no holder (the partition turned the proposal away) and a <c>WaitingForReplication</c> answer
    /// wait as before, because no transaction that could wait for this one is behind them.</para>
    ///
    /// <para>Kahuna does the wait for a held key and wakes the batch when the key is free (see
    /// <see cref="KahunaRetryPolicy.WaitForKeys(KvTransaction, List{KahunaSetKeyValueRequestItem}, long)"/>).
    /// The sleep between two rounds is for the refusals that Kahuna does not wait for.</para>
    ///
    /// <para><b>A compared row.</b> With <paramref name="compare"/>, a <c>NotSet</c> of the row it names means
    /// that another transaction committed the row after the caller read it. Every value of the batch was
    /// computed from that read, so nothing of it is sent again: the method sets
    /// <see cref="RowCompare.RowChanged"/> and returns false, before it acts on a held or a duplicate key of
    /// the same answer. A duplicate is also not final while the row itself is held, because the holder can
    /// be the transaction that wrote both; it is asked again with the row. When Kahuna staged a part of the
    /// batch before the row was refused, the transaction holds values of an old row, and the write is
    /// raised as retryable.</para>
    ///
    /// <para>Returns false only when the caller must stop: a retryable abort was recorded in
    /// <paramref name="aborts"/> instead of thrown, or the compared row changed.</para>
    /// </summary>
    private async Task<bool> SetManyWithRetry(
        KvTransaction tx,
        List<KahunaSetKeyValueRequestItem> items,
        Dictionary<string, bool> uniqueByKey,
        CancellationToken ct,
        RetryableAbortSink? aborts = null,
        List<string>? refused = null,
        RowCompare? compare = null)
    {
        // A set of a key this transaction read, refused by a live write intent of another transaction,
        // can succeed only if that transaction rolls back. With the flag Kahuna answers Aborted at once
        // instead of MustRetry, and the loop below does not poll for the other commit only to abort
        // after it. The retried transaction's read waits for the intent (KahunaRetryPolicy.IntentWaitFor).
        if (retry.WaitsForIntents(tx))
        {
            foreach (KahunaSetKeyValueRequestItem item in items)
                item.Flags |= KeyValueFlags.AbortWhenDoomed;
        }

        // A transaction that takes no lock for the keys it reads has nothing that orders it against a
        // writer of those keys: a younger writer stages its write, and the older reader is refused at
        // its commit, after all its work. With the flag the younger writer gives way at its write to an
        // older transaction that read the key and is still running, as it would to that reader's lock.
        if (locks.ValidatesPointReadsAtCommit(tx))
        {
            foreach (KahunaSetKeyValueRequestItem item in items)
                item.Flags |= KeyValueFlags.YieldToOlderReaders;
        }

        List<KahunaSetKeyValueRequestItem> pending = new(items);
        long deadline = compare?.LockWaitDeadline ?? retry.LockWaitDeadlineTicks();
        long replicationDeadline = retry.ReplicationWaitDeadlineTicks();
        int retries = 0;
        int rounds = 0;

        // Keys that answered Set in any round: staged in Kahuna whatever happens to the rest of the batch.
        List<string>? staged = null;

        // Bind one operation id to the current pending batch declaration; see the class summary.
        TransactionOperationId batchOperationId = TransactionOperationId.NewRandom();

        while (pending.Count > 0)
        {
            retry.WaitForKeys(tx, pending, deadline);

            // null: the forward was refused by the dead partition leader, so no key was answered — the
            // whole batch is transient and is resent unchanged under the same id (see AcquireManyWithRetry).
            List<KahunaSetKeyValueResponseItem>? responses =
                await KahunaRetryPolicy.InvokeOrUnanswered(
                    () => kahuna.LocateAndTrySetManyKeyValue(pending, ct, tx.CoordinatorKey, batchOperationId),
                    ct).ConfigureAwait(false);

            // The items to send again: the transient ones and the ones a transient or refused sibling held
            // back. An already-Set key is never resent: its SetIfNotExists would read back as a false
            // duplicate, since its MVCC entry now exists.
            List<KahunaSetKeyValueRequestItem> retryBatch = [];
            List<string>? transientKeys = null;
            Dictionary<string, KahunaSetKeyValueRequestItem>? byKey = null;
            TransientAnswers transients = default;
            string? duplicateKey = null;

            // The answer for the row the caller compares: refused by the compare, or not known yet. While it
            // is not known, a duplicate is not final, and every one of them is asked again with the row.
            bool comparedRowChanged = false;
            bool comparedRowUnknown = false;
            List<string>? comparedDuplicates = null;

            // The first key another transaction's lock or live write intent held back, and whether this
            // transaction is older than every holder the round named (the wait-die rule below).
            string? heldKey = null;
            bool olderThanEveryHolder = true;

            if (responses is null)
                retryBatch.AddRange(pending);

            foreach (KahunaSetKeyValueResponseItem resp in responses ?? [])
            {
                string key = resp.Key ?? "";

                // Every item carries the same record anchor once the transaction has one, a MustRetry
                // included; fold it onto the handle as the single-key writes do (RetryOnMustRetryLocked).
                tx.CaptureRecordAnchor(resp.RecordAnchorKey);

                switch (resp.Type)
                {
                    case KeyValueResponseType.Set:
                        (staged ??= []).Add(key);
                        break;

                    case KeyValueResponseType.NotSet when compare is not null && key == compare.Key:
                        comparedRowChanged = true;
                        break;

                    case KeyValueResponseType.NotSet:
                        // The first duplicate names the error; the rest of the answer is still read, so the
                        // keys a partially staged batch did set are recorded before the throw.
                        if (uniqueByKey.TryGetValue(key, out bool unique) && unique)
                        {
                            duplicateKey ??= key;
                            if (compare is not null)
                                (comparedDuplicates ??= []).Add(key);
                        }
                        else
                            refused?.Add(key);
                        break; // a non-unique NotSet mirrors the per-row path and is acceptable

                    case KeyValueResponseType.NotApplied:
                        byKey ??= pending.ToDictionary(i => i.Key!, i => i);
                        if (byKey.TryGetValue(key, out KahunaSetKeyValueRequestItem? heldBack))
                            retryBatch.Add(heldBack);
                        break;

                    case KeyValueResponseType.MustRetry:
                    case KeyValueResponseType.WaitingForReplication:
                        transients.Count(resp.Type);
                        (transientKeys ??= []).Add(key);
                        comparedRowUnknown |= compare is not null && key == compare.Key;
                        byKey ??= pending.ToDictionary(i => i.Key!, i => i);
                        if (byKey.TryGetValue(key, out KahunaSetKeyValueRequestItem? item))
                            retryBatch.Add(item);

                        // A MustRetry that names a holder is a live lock conflict: another transaction's
                        // range, point or prefix lock covers the key, or its live write intent is on it.
                        // A WaitingForReplication holder is a transaction that is finishing its commit and
                        // waits for nothing, so a wait for it cannot close a cycle and is not ordered here.
                        if (resp.Type == KeyValueResponseType.MustRetry && resp.HolderTransactionId != HLCTimestamp.Zero)
                        {
                            heldKey ??= key;
                            olderThanEveryHolder &= KvRangeLockManager.RequesterIsOlder(tx, resp.HolderTransactionId);
                        }
                        break;

                    case KeyValueResponseType.Aborted:
                        // Kahuna aborted this batched set — the range lost quorum or changed leadership
                        // (e.g. under a network partition), so its transaction state is gone and the
                        // operation cannot be replayed in place under the same coordinator. Surface a
                        // retryable TransactionMustRetry so the client restarts from BeginAsync; falling
                        // through to SystemSpaceCorrupt would report a transient partition as durable
                        // corruption and turn a recoverable blip into a fatal error. Kahuna's early
                        // write-conflict check answers the same way when another transaction committed
                        // the key after this one read it, which is the common case under contention.
                        RetryableAbortSink.Raise(aborts,
                            new CamusDBException(
                                CamusDBErrorCodes.TransactionMustRetry,
                                $"Batched set of key {key} was aborted by Kahuna — retry the operation from BeginAsync"),
                            ServerDiagnostics.Tags.AbortSite.SetMany);
                        return false;

                    default:
                        throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Batch set failed for key {key}: {resp.Type}");
                }
            }

            if (comparedRowChanged)
            {
                if (staged is null)
                {
                    compare!.RowChanged = true;
                    return false;
                }

                // Kahuna staged a part of the batch, on another actor or partition leader, before it refused
                // the row. Those values came from the old row, and only a rollback removes them.
                tx.TrackModifiedRange(staged, KeyValueDurability.Persistent);
                RetryableAbortSink.Raise(aborts,
                    new CamusDBException(
                        CamusDBErrorCodes.TransactionMustRetry,
                        $"Row {compare!.Key} changed while the batch that writes it was staged — retry the operation from BeginAsync"),
                    ServerDiagnostics.Tags.AbortSite.SetMany);
                return false;
            }

            bool asksDuplicatesAgain = comparedRowUnknown && comparedDuplicates is not null;
            if (asksDuplicatesAgain)
            {
                byKey ??= pending.ToDictionary(i => i.Key!, i => i);
                foreach (string key in comparedDuplicates!)
                    retryBatch.Add(byKey[key]);

                duplicateKey = null;
            }

            if (duplicateKey is not null)
            {
                // Every item this writer sends is persistent, so the staged keys are recorded as such.
                if (staged is not null)
                    tx.TrackModifiedRange(staged, KeyValueDurability.Persistent);

                throw new CamusDBException(CamusDBErrorCodes.DuplicateUniqueKeyValue, $"Duplicate entry for key '{keys.IndexNameFromKvKey(duplicateKey)}'");
            }

            // A staged key is a holding from now on. The caller records the keys only after its last batch,
            // and a later batch of the same statement must already count them for the wait-die rule.
            if (staged is not null)
                tx.MarkHoldsKeyLocks();

            // Wait-die, as for a held key lock (see AcquireManyWithRetry): a transaction that is not older
            // than every holder and holds something gives way at once.
            if (heldKey is not null && !olderThanEveryHolder && !tx.HoldsNoLocksOrWrites)
            {
                if (staged is not null)
                    tx.TrackModifiedRange(staged, KeyValueDurability.Persistent);

                RetryableAbortSink.Raise(aborts,
                    new CamusDBException(CamusDBErrorCodes.TransactionConflict, messages.HeldKeyLockMessage(tx, heldKey, waited: false)),
                    ServerDiagnostics.Tags.AbortSite.SetMany);
                return false;
            }

            if (retryBatch.Count == 0)
                return true;

            // Nothing waited: an acceptable non-unique NotSet held its siblings back. They are a smaller
            // declaration, sent again at once under a fresh id. A round that shrank nothing takes the timed
            // path below, so a malformed answer cannot spin here.
            if (responses is not null && !transients.Any && retryBatch.Count < pending.Count)
            {
                batchOperationId = TransactionOperationId.NewRandom();
                pending = retryBatch;
                continue;
            }

            // The keys the message names: the transient ones, or every pending key when the forward was
            // not answered at all.
            IReadOnlyList<string> conflicting = transientKeys ?? retryBatch.Select(i => i.Key ?? "").ToList();

            if (transients.DeadlinePassed(deadline, replicationDeadline))
            {
                RetryableAbortSink.Raise(aborts,
                    new CamusDBException(
                        CamusDBErrorCodes.TransactionMustRetry,
                        transients.DeadlineMessage(messages, tx, "batched write", conflicting, conflicting.Count)),
                    ServerDiagnostics.Tags.AbortSite.SetMany);
                return false;
            }

            if (transients.CountsAgainstRetryBudget && ++retries >= KahunaRetryPolicy.MaxKahunaRetries)
            {
                RetryableAbortSink.Raise(aborts,
                    new CamusDBException(
                        CamusDBErrorCodes.TransactionMustRetry,
                        messages.WriteConflictMessage(tx, "batched write", conflicting, conflicting.Count)),
                    ServerDiagnostics.Tags.AbortSite.SetMany);
                return false;
            }

            ServerDiagnostics.AddKvRetryWait("set_many");
            await Task.Delay(KahunaRetryPolicy.RetryDelayMs(rounds++), ct).ConfigureAwait(false);

            // Shrinking set (some keys confirmed Set or NotSet) → new, smaller declaration under a fresh id.
            // Unchanged set (every key transient or held back) → identical resend → keep the same id. A
            // duplicate that is asked again was answered finally, so its batch is a new declaration.
            if (retryBatch.Count != pending.Count || asksDuplicatesAgain)
                batchOperationId = TransactionOperationId.NewRandom();
            pending = retryBatch;
        }

        return true;
    }

    /// <summary>
    /// Physically deletes every item of a batch in one round-trip, resending only the keys that came
    /// back transient. A key that does not exist is a success, not an error. Returns false only when
    /// <paramref name="aborts"/> is given and a retryable abort was recorded in it instead of thrown.
    ///
    /// <para><b>A held-back key waits under wait-die</b>, by the rule of <see cref="SetManyWithRetry"/>.
    /// Kahuna names the transaction whose lock or live write intent covers the key, or the older reader
    /// that the delete gives way to. Without the rule, two Serializable transactions that each read the
    /// range they then delete from wait for each other until the deadline, and every writer of that range
    /// waits behind them.</para>
    ///
    /// <para>Kahuna deletes the items of a batch one by one, so a round can delete some keys and refuse
    /// others. A key deleted in the same answer makes the transaction a holder.</para>
    /// </summary>
    private async Task<bool> DeleteManyWithRetry(KvTransaction tx, List<KahunaDeleteKeyValueRequestItem> items, CancellationToken ct, RetryableAbortSink? aborts = null)
    {
        // A delete gives way to an older running reader of the row as a set does (see SetManyWithRetry).
        if (locks.ValidatesPointReadsAtCommit(tx))
        {
            foreach (KahunaDeleteKeyValueRequestItem item in items)
                item.Flags |= KeyValueFlags.YieldToOlderReaders;
        }

        List<KahunaDeleteKeyValueRequestItem> pending = new(items);
        long deadline = retry.LockWaitDeadlineTicks();
        long replicationDeadline = retry.ReplicationWaitDeadlineTicks();
        int retries = 0;
        int rounds = 0;

        // Bind one operation id to the current pending batch declaration; see the class summary.
        TransactionOperationId deleteBatchOperationId = TransactionOperationId.NewRandom();

        while (pending.Count > 0)
        {
            retry.WaitForKeys(tx, pending, deadline);

            // null: the forward was refused, no key was answered — resend the whole batch (see above).
            List<KahunaDeleteKeyValueResponseItem>? responses =
                await KahunaRetryPolicy.InvokeOrUnanswered(
                    () => kahuna.LocateAndTryDeleteManyKeyValue(pending, ct, tx.CoordinatorKey, deleteBatchOperationId),
                    ct).ConfigureAwait(false);

            List<KahunaDeleteKeyValueRequestItem> retryBatch = [];
            Dictionary<string, KahunaDeleteKeyValueRequestItem>? byKey = null;
            TransientAnswers transients = default;

            // The first key another transaction held back, whether this transaction is older than every
            // holder the round named, and whether the round staged a delete (the wait-die rule below).
            string? heldKey = null;
            bool olderThanEveryHolder = true;
            bool deleted = false;

            if (responses is null)
                retryBatch.AddRange(pending);

            foreach (KahunaDeleteKeyValueResponseItem resp in responses ?? [])
            {
                string key = resp.Key ?? "";

                tx.CaptureRecordAnchor(resp.RecordAnchorKey);

                switch (resp.Type)
                {
                    case KeyValueResponseType.Deleted:
                        deleted = true;
                        break;

                    case KeyValueResponseType.DoesNotExist:
                        break; // stages nothing, so it is no holding

                    case KeyValueResponseType.MustRetry:
                    case KeyValueResponseType.WaitingForReplication:
                        transients.Count(resp.Type);
                        byKey ??= pending.ToDictionary(i => i.Key!, i => i);
                        if (byKey.TryGetValue(key, out KahunaDeleteKeyValueRequestItem? item))
                            retryBatch.Add(item);

                        // Only a MustRetry that names a holder is ordered by age, as in SetManyWithRetry.
                        if (resp.Type == KeyValueResponseType.MustRetry && resp.HolderTransactionId != HLCTimestamp.Zero)
                        {
                            heldKey ??= key;
                            olderThanEveryHolder &= KvRangeLockManager.RequesterIsOlder(tx, resp.HolderTransactionId);
                        }
                        break;

                    case KeyValueResponseType.Aborted:
                        // Kahuna aborted this batched delete — the range lost quorum or changed
                        // leadership (e.g. under a network partition), so the transaction cannot
                        // continue and must restart from BeginAsync. Surface a retryable
                        // TransactionMustRetry rather than falling through to SystemSpaceCorrupt, which
                        // would report a transient partition as durable corruption.
                        RetryableAbortSink.Raise(aborts,
                            new CamusDBException(
                                CamusDBErrorCodes.TransactionMustRetry,
                                $"Batched delete of key {key} was aborted by Kahuna — retry the operation from BeginAsync"),
                            ServerDiagnostics.Tags.AbortSite.DeleteMany);
                        return false;

                    default:
                        throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Batch delete failed for key {key}: {resp.Type}");
                }
            }

            if (deleted)
                tx.MarkHoldsKeyLocks();

            // Wait-die, as in SetManyWithRetry.
            if (heldKey is not null && !olderThanEveryHolder && !tx.HoldsNoLocksOrWrites)
            {
                RetryableAbortSink.Raise(aborts,
                    new CamusDBException(CamusDBErrorCodes.TransactionConflict, messages.HeldKeyLockMessage(tx, heldKey, waited: false)),
                    ServerDiagnostics.Tags.AbortSite.DeleteMany);
                return false;
            }

            if (retryBatch.Count == 0)
                return true;

            if (transients.DeadlinePassed(deadline, replicationDeadline))
            {
                RetryableAbortSink.Raise(aborts,
                    new CamusDBException(
                        CamusDBErrorCodes.TransactionMustRetry,
                        transients.DeadlineMessage(messages, tx, "batched delete", retryBatch.Select(i => i.Key ?? "").ToList(), retryBatch.Count)),
                    ServerDiagnostics.Tags.AbortSite.DeleteMany);
                return false;
            }

            if (transients.CountsAgainstRetryBudget && ++retries >= KahunaRetryPolicy.MaxKahunaRetries)
            {
                RetryableAbortSink.Raise(aborts,
                    new CamusDBException(
                        CamusDBErrorCodes.TransactionMustRetry,
                        messages.WriteConflictMessage(tx, "batched delete", retryBatch.Select(i => i.Key ?? "").ToList(), retryBatch.Count)),
                    ServerDiagnostics.Tags.AbortSite.DeleteMany);
                return false;
            }

            ServerDiagnostics.AddKvRetryWait("delete_many");
            await Task.Delay(KahunaRetryPolicy.RetryDelayMs(rounds++), ct).ConfigureAwait(false);

            // Shrinking set (some deletes confirmed) → new, smaller declaration under a fresh id.
            // Unchanged set (every key transient) → identical resend of a lost ack → keep the same id.
            if (retryBatch.Count != pending.Count)
                deleteBatchOperationId = TransactionOperationId.NewRandom();
            pending = retryBatch;
        }

        return true;
    }

    /// <summary>
    /// How the keys a batched call could not finish were answered in its last round, kept apart by
    /// kind because the two transient answers point at different causes: <c>MustRetry</c> is what a key
    /// under another transaction's range lock answers, and what the partition answers when its write
    /// aggregator turned the proposal away (queue full, persistence backlog); <c>WaitingForReplication</c>
    /// is a write still replicating or a predecessor's committed intent still settling. The kinds pick
    /// the budget of the round (see <see cref="OnlyWaitingForReplication"/>), and the deadline message
    /// names the counts, so a failure on a loaded node reads as backpressure or lag instead of as a
    /// conflict.
    /// </summary>
    /// <summary>
    /// Adds to <paramref name="retryBatch"/> every key of <paramref name="pending"/> that
    /// <paramref name="responses"/> does not answer. Kahuna stops each leader-node group at its first
    /// key that is not granted and returns nothing for the keys after it (see
    /// <see cref="AcquireManyWithRetry"/>). The common case answers every key and costs one count
    /// comparison.
    /// </summary>
    private static void AddUnansweredKeys(
        List<(string key, int expiresMs, KeyValueDurability durability)> pending,
        List<(KeyValueResponseType type, string key, KeyValueDurability durability, HLCTimestamp holder)> responses,
        List<(string, int, KeyValueDurability)> retryBatch)
    {
        if (responses.Count >= pending.Count)
            return;

        HashSet<string> answered = new(responses.Count, StringComparer.Ordinal);
        foreach ((KeyValueResponseType _, string key, KeyValueDurability _, HLCTimestamp _) in responses)
            answered.Add(key);

        foreach ((string key, int _, KeyValueDurability durability) in pending)
        {
            if (!answered.Contains(key))
                retryBatch.Add((key, 0, durability));
        }
    }

    private struct TransientAnswers
    {
        private int mustRetry;
        private int waitingForReplication;

        public void Count(KeyValueResponseType type)
        {
            if (type == KeyValueResponseType.MustRetry)
                mustRetry++;
            else if (type == KeyValueResponseType.WaitingForReplication)
                waitingForReplication++;
        }

        /// <summary>True when the last round had at least one transient answer.</summary>
        public readonly bool Any => mustRetry > 0 || waitingForReplication > 0;

        /// <summary>The operation name followed by the last round's transient counts, when there were any.</summary>
        public readonly string Describe(string operation) =>
            mustRetry == 0 && waitingForReplication == 0
                ? operation
                : $"{operation} (last round: {mustRetry} MustRetry, {waitingForReplication} WaitingForReplication)";

        /// <summary>
        /// True when the last round waited only on replication or settlement: no key answered
        /// <c>MustRetry</c>, and at least one answered <c>WaitingForReplication</c>. Such a round runs
        /// on the replication-wait deadline. One <c>MustRetry</c> in the round keeps the whole batch on
        /// the lock-wait deadline, so a deadlock behind a foreign range lock still resolves in time.
        /// </summary>
        public readonly bool OnlyWaitingForReplication => mustRetry == 0 && waitingForReplication > 0;

        /// <summary>
        /// Whether the last round spends one of the <see cref="KahunaRetryPolicy.MaxKahunaRetries"/>
        /// attempts. A round that only waits on replication is bounded by its deadline instead: the
        /// attempt budget with its capped backoff adds up to less than that deadline, and ending the
        /// wait early would report settlement lag as a conflict.
        /// </summary>
        public readonly bool CountsAgainstRetryBudget => !OnlyWaitingForReplication;

        /// <summary>Whether the deadline the last round runs on has passed.</summary>
        public readonly bool DeadlinePassed(long lockDeadline, long replicationDeadline) =>
            DeadlinePassed(Stopwatch.GetTimestamp(), lockDeadline, replicationDeadline);

        /// <summary>Whether the deadline the last round runs on had passed at <paramref name="now"/>, a <see cref="Stopwatch"/> timestamp.</summary>
        public readonly bool DeadlinePassed(long now, long lockDeadline, long replicationDeadline) =>
            now >= (OnlyWaitingForReplication ? replicationDeadline : lockDeadline);

        /// <summary>The message of the deadline the last round ran on, with the round's transient counts in the operation name.</summary>
        public readonly string DeadlineMessage(KvConflictMessageBuilder messages, KvTransaction tx, string operation, IReadOnlyList<string> keys, int conflicting) =>
            OnlyWaitingForReplication
                ? messages.ReplicationWaitDeadlineMessage(tx, Describe(operation), keys, conflicting)
                : messages.LockWaitDeadlineMessage(tx, Describe(operation), keys, conflicting);
    }
}
