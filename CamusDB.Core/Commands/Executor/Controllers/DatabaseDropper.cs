
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Nito.AsyncEx;
using Kahuna;
using Kahuna.Shared.Sequences;
using CamusDB.Core.Util.Diagnostics;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using Microsoft.Extensions.Logging;


namespace CamusDB.Core.CommandsExecutor.Controllers;

internal sealed class DatabaseDropper
{
    // Max rounds a single keyspace bucket is re-scanned during purge to absorb a transient
    // scan miss of a just-committed entry (delete is idempotent, so re-scanning is safe).
    private const int MaxPurgeScanRounds = 3;

    // Bounded retries for a key delete, alone or inside a batch, that returns a retryable
    // (non-terminal) status.
    private const int MaxDeleteRetries = 10;

    private readonly DatabaseDescriptors databaseDescriptors;

    private readonly ILogger<ICamusDB> logger;

    /// <summary>Configuration for this engine; injected, never ambient.</summary>
    private CamusDBOptions options;

    /// <summary>
    /// Swaps in a newly published configuration snapshot. Reference assignment is atomic and the
    /// record itself stays immutable; readers pin the field once at the top of an operation, so an
    /// in-flight operation keeps the snapshot it started with and a change takes effect at the
    /// next operation boundary.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next) => options = next;

    public DatabaseDropper(DatabaseDescriptors databaseDescriptors, ILogger<ICamusDB> logger, CamusDBOptions options)
    {
        this.databaseDescriptors = databaseDescriptors;
        this.logger = logger;
        this.options = options;
    }

    /// <summary>
    /// Deletes one key and <b>verifies the outcome</b>: returns <c>true</c> only on a terminal
    /// <see cref="KeyValueResponseType.Deleted"/> / <see cref="KeyValueResponseType.DoesNotExist"/>,
    /// retrying retryable statuses (<c>MustRetry</c> / <c>WaitingForReplication</c>) with bounded
    /// backoff. Any other status, an exhausted retry, or an exception returns <c>false</c> so the caller
    /// treats the enclosing purge as <em>incomplete</em> and keeps the recovery markers in place.
    /// </summary>
    private async Task<bool> DeleteExactVerifiedAsync(IKahuna kahuna, string key, CancellationToken ct)
    {
        int retries = 0;
        while (true)
        {
            ct.ThrowIfCancellationRequested();

            KeyValueResponseType type;
            try
            {
                (type, _, _) = await kahuna.LocateAndTryDeleteKeyValue(
                    HLCTimestamp.Zero, key, KeyValueDurability.Persistent, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to delete key '{Key}' during purge", key);
                return false;
            }

            if (type is KeyValueResponseType.Deleted or KeyValueResponseType.DoesNotExist)
                return true;

            if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication
                && ++retries < MaxDeleteRetries)
            {
                await Task.Delay(retries * 10, ct).ConfigureAwait(false);
                continue;
            }

            logger.LogWarning("Delete of key '{Key}' returned {Type}; purge treated as incomplete", key, type);
            return false;
        }
    }

    /// <summary>
    /// Deletes one scanned batch with a single delete-many call and returns how many of its keys reached
    /// a terminal outcome (<see cref="KeyValueResponseType.Deleted"/> or
    /// <see cref="KeyValueResponseType.DoesNotExist"/>). Keys answered with a retryable status
    /// (<c>MustRetry</c> / <c>WaitingForReplication</c>), or not answered at all, are resent on their own
    /// with bounded backoff. Any other status, an exhausted retry, or an exception leaves the key
    /// unconfirmed, so the caller sees a short count, treats the batch as incomplete and keeps the
    /// recovery markers — the same contract as <see cref="DeleteExactVerifiedAsync"/>.
    ///
    /// <para><b>One Raft round per batch, not per key.</b> A non-transactional persistent delete is its
    /// own proposal: one partition write batch, one Raft round, one WAL fsync. Awaiting such deletes one
    /// at a time never let the partition write aggregator coalesce them, so a purge paid that full round
    /// for every key — about 5 ms each on a RocksDB node, or 100 s for a branch-built index over 20,000
    /// rows. A delete-many call fans the whole batch out together, so the batch rides one round.</para>
    /// </summary>
    private async Task<int> DeleteBatchVerifiedAsync(IKahuna kahuna, List<string> keys, CancellationToken ct)
    {
        List<KahunaDeleteKeyValueRequestItem> pending = new(keys.Count);
        foreach (string key in keys)
            pending.Add(new KahunaDeleteKeyValueRequestItem { TransactionId = HLCTimestamp.Zero, Key = key, Durability = KeyValueDurability.Persistent });

        int confirmed = 0;
        int retries = 0;

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            PurgeDeleteRoundTripsForTesting++;

            List<KahunaDeleteKeyValueResponseItem> responses;
            try
            {
                responses = await kahuna.LocateAndTryDeleteManyKeyValue(pending, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to delete a batch of {Count} key(s) during purge", pending.Count);
                return confirmed;
            }

            // Answers are matched by key, not by position: the node merges the replies of every
            // partition leader it fanned out to, so their order is not the request order. A key the
            // reply does not name at all is resent like a retryable answer.
            Dictionary<string, KahunaDeleteKeyValueRequestItem> unanswered = new(pending.Count, StringComparer.Ordinal);
            foreach (KahunaDeleteKeyValueRequestItem item in pending)
                unanswered[item.Key!] = item;

            List<KahunaDeleteKeyValueRequestItem> retry = [];

            foreach (KahunaDeleteKeyValueResponseItem response in responses)
            {
                if (response.Key is null || !unanswered.Remove(response.Key, out KahunaDeleteKeyValueRequestItem? item))
                    continue;

                if (response.Type is KeyValueResponseType.Deleted or KeyValueResponseType.DoesNotExist)
                {
                    confirmed++;
                    continue;
                }

                if (response.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
                {
                    retry.Add(item);
                    continue;
                }

                logger.LogWarning("Delete of key '{Key}' returned {Type}; purge treated as incomplete", response.Key, response.Type);
            }

            retry.AddRange(unanswered.Values);

            if (retry.Count == 0)
                return confirmed;

            if (++retries >= MaxDeleteRetries)
            {
                logger.LogWarning("{Count} key(s) still unconfirmed after {Retries} delete retries; purge treated as incomplete", retry.Count, retries);
                return confirmed;
            }

            await Task.Delay(retries * 10, ct).ConfigureAwait(false);
            pending = retry;
        }
    }

    /// <summary>
    /// Closes database <paramref name="id"/>: evicts its descriptor, drains in-flight operations, and
    /// (when <paramref name="purge"/> is <c>true</c>) physically deletes its entire keyspace.
    ///
    /// <para>A deferred (non-<c>FORCE</c>) <c>DROP DATABASE</c> of a root database passes
    /// <paramref name="purge"/> <c>= false</c>: the database is closed but every row/index/meta key is
    /// left on disk so <c>CREATE DATABASE ... RELINK TO {id}</c> can recover it, or the garbage
    /// collector can reclaim it after the retention window. The caller has already written the orphan
    /// record and unregistered the name.</para>
    /// </summary>
    /// <param name="headlessKahuna">
    /// Shared node used to purge the keyspace by id alone when there is no usable descriptor on this node
    /// (absent from the cache, or a faulted load lazy). Required to purge in those cases — without it the
    /// purge cannot be verified and the recovery marker is kept. Ignored when a live descriptor is found.
    /// </param>
    /// <param name="drainTimeout">
    /// How long to wait for in-flight operations to drain before aborting their transactions and retrying.
    /// Defaults to 30 s; exposed so tests can drive the timeout path quickly.
    /// </param>
    /// <returns>
    /// <c>true</c> if the keyspace was fully and verifiably purged (or <paramref name="purge"/> was
    /// <c>false</c>, i.e. nothing to purge). <c>false</c> means the purge was incomplete — the caller
    /// must <b>not</b> clear the drop-in-progress marker so a later startup/GC pass resumes it. A missing
    /// or faulted descriptor no longer returns a phantom <c>true</c>: it falls back to a headless purge,
    /// and a drain that never completes returns <c>false</c> without purging or disposing.
    /// </returns>
    public async Task<bool> Drop(string id, bool purge = true, IKahuna? headlessKahuna = null, TimeSpan? drainTimeout = null)
    {
        if (!databaseDescriptors.Descriptors.TryRemove(id, out AsyncLazy<DatabaseDescriptor>? databaseDescriptorLazy))
        {
            // No live descriptor on this node. There is nothing to drain or dispose, but the keyspace may
            // still exist in shared KV, so a purge must still run headlessly rather than reporting success.
            return await PurgeHeadlessAsync(id, purge, headlessKahuna).ConfigureAwait(false);
        }

        DatabaseDescriptor databaseDescriptor;
        try
        {
            databaseDescriptor = await databaseDescriptorLazy;
        }
        catch
        {
            // The cached lazy is faulted (e.g. LoadDatabase threw during a prior Open attempt). There is no
            // usable descriptor to drain or dispose, but its keyspace may still be on disk — purge by id
            // rather than declaring the drop complete and leaking the keyspace while clearing its marker.
            return await PurgeHeadlessAsync(id, purge, headlessKahuna).ConfigureAwait(false);
        }

        // Signal all new AddRef calls to fail immediately with DatabaseDoesntExist.
        databaseDescriptor.MarkDropped();

        TimeSpan timeout = drainTimeout ?? TimeSpan.FromSeconds(30);

        // Wait for any operations already holding a use-reference to finish.
        bool drained = await WaitForDrainAsync(databaseDescriptor, timeout).ConfigureAwait(false);

        if (!drained)
        {
            // Writers are still in-flight. Abort their transactions so none can commit row/index writes
            // AFTER the purge scan has passed their bucket (which would recreate keys behind the drop),
            // then wait a bounded second time for the now-failing operations to release their refs.
            logger.LogWarning(
                "DropDatabase for id={Id}: in-flight operations did not drain within {Timeout}; aborting active transactions and retrying drain",
                id, timeout);
            try
            {
                await databaseDescriptor.Transactions.RollbackAllActiveAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to abort active transactions for id={Id} during drop drain", id);
            }

            drained = await WaitForDrainAsync(databaseDescriptor, timeout).ConfigureAwait(false);
        }

        if (!drained)
        {
            // Still not drained: a writer may yet commit into the keyspace. Do NOT purge (a recreated key
            // could outlive the drop) and do NOT dispose the descriptor (in-flight operations would then
            // run against a disposed descriptor). Report the drop incomplete so the caller keeps the
            // drop-in-progress marker durable; a startup/GC resume finishes the purge once writers drain.
            logger.LogWarning(
                "DropDatabase for id={Id}: operations still in-flight after abort; deferring purge and disposal and leaving the recovery marker",
                id);
            return false;
        }

        // Purge all key-value entries that belong to this database from the shared node.
        // The shared node is NOT disposed here — it's owned by the process, not this database.
        //
        // Purged namespaces (scan bucket → stored key prefix):
        //   {id}/meta                    → {id}/                           — meta keys (system, version, schemas, history, coordinator jobs)
        //   {id}:                        → {id}:                           — statistics keys ({id}:stats:{tableId})
        //   {id}:{tableId}|r             → {id}:{tableId}|r/               — row data for every table
        //   {id}:{tableId}|i:{indexId}   → {id}:{tableId}|i:{indexId}/     — index data for every index
        //
        //   Schema-log entries in the Raft WAL are append-only and cannot be removed.
        //
        // On a deferred drop (purge == false) the keyspace is intentionally left intact for recovery;
        // the descriptor is still evicted and disposed so the database is closed on this node.
        bool purged = true;
        if (purge)
            purged = await PurgeClusterKeyspaceAsync(databaseDescriptor, id).ConfigureAwait(false);

        databaseDescriptor.Dispose();
        Log.LogDatabaseDropped(logger, databaseDescriptor.Name);
        return purged;
    }

    /// <summary>
    /// Awaits the descriptor's drain up to <paramref name="timeout"/>. Returns <c>true</c> if every
    /// in-flight use-reference was released in time, <c>false</c> on timeout.
    /// </summary>
    private static async Task<bool> WaitForDrainAsync(DatabaseDescriptor descriptor, TimeSpan timeout)
    {
        try
        {
            await descriptor.WhenDrainedAsync().WaitAsync(timeout).ConfigureAwait(false);
            return true;
        }
        catch (TimeoutException)
        {
            return false;
        }
    }

    /// <summary>
    /// Purge path taken when there is no usable descriptor on this node (absent from cache or faulted
    /// load). A deferred drop (<paramref name="purge"/> <c>= false</c>) has nothing to reclaim and returns
    /// <c>true</c>. Otherwise the keyspace is purged by id via <paramref name="headlessKahuna"/>; if none
    /// was supplied the purge cannot be verified, so it returns <c>false</c> to keep the recovery marker.
    /// </summary>
    private async Task<bool> PurgeHeadlessAsync(string id, bool purge, IKahuna? headlessKahuna)
    {
        if (!purge)
            return true;

        if (headlessKahuna is null)
        {
            logger.LogWarning(
                "DropDatabase for id={Id}: no descriptor and no shared node available to purge the keyspace; leaving the recovery marker",
                id);
            return false;
        }

        return await PurgeKeyspaceByIdAsync(headlessKahuna, id, null).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes all KV entries belonging to <paramref name="descriptor"/>'s database, using the
    /// descriptor's live schema as a safety net over the persisted keyspace catalog. Returns whether the
    /// purge verifiably completed.
    /// </summary>
    private Task<bool> PurgeClusterKeyspaceAsync(DatabaseDescriptor descriptor, string id)
        => PurgeKeyspaceByIdAsync(descriptor.Kahuna.Kahuna, id, [.. descriptor.Schema.Tables.Values]);

    /// <summary>
    /// Purges the full keyspace of database <paramref name="id"/>, driven by the persisted keyspace
    /// catalog under <c>{id}/meta/keyspace:{tableId}</c> (which records every index id ever allocated,
    /// so historically-dropped indexes are still purged), by the pending <see cref="DeferredPurgeRecord"/>s,
    /// whose data no catalog may name (a table dropped in a branch database), plus an optional
    /// <paramref name="safetyNetTables"/> pass for live tables not yet in the catalog.
    ///
    /// <para><b>Meta is deleted LAST</b> (row/index/stats first). The keyspace catalog lives in the
    /// meta namespace, and a crash-resumed purge rebuilds the row/index target list from it. Deleting
    /// meta last guarantees the catalog is intact until the data it describes is already gone, so a
    /// resume can re-run this method from the id alone (no live descriptor, <c>safetyNetTables = null</c>)
    /// and is fully idempotent — already-deleted keys are harmless no-op deletes.</para>
    ///
    /// Scan bucket = the string before the last '/' of the stored keys. Each scanned batch is deleted
    /// with one non-transactional delete-many call (HLCTimestamp.Zero), so a batch costs one Raft round
    /// rather than one per key. Errors are logged and skipped so a partial failure never wedges the drop.
    /// </summary>
    internal async Task<bool> PurgeKeyspaceByIdAsync(IKahuna kahuna, string id, IReadOnlyList<TableSchema>? safetyNetTables, CancellationToken ct = default)
    {
        string metaBucket = $"{id}/meta";
        string catalogPrefix = $"{id}/meta/keyspace:";

        // First, read the keyspace catalog. Read-only — meta (including the catalog) is deleted last
        // (the final step below) so the catalog survives for every crash-resume. The scan is repeated up to
        // MaxPurgeScanRounds times, accumulating entries idempotently (TryAdd), and stops once a full
        // round adds nothing new. A catalog key transiently missed on one round would otherwise leak
        // its table's entire row/index overlay: on a crashed drop the resume re-scans, but on a
        // *successful* drop the marker is cleared and there is no resume, so re-scanning here is the
        // only guard for that case.
        Dictionary<string, List<string>> catalogByTableId = [];

        // Collected in the same scan: a sequence's counter is not a KV key at all — it lives in
        // Kahuna's reserved sequencer namespace — so no prefix purge can reach it, and the only
        // record of which counters this database owns is the meta family about to be deleted.
        // Read it here, delete the counters after the stats keys, and delete the family last.
        HashSet<string> sequenceIds = new(StringComparer.Ordinal);
        string sequencePrefix = $"{id}/meta/sequence:";

        // Collected in the same scan too: a pending purge record names data that no catalog and no live
        // table may name any more. A table dropped in a branch database is one: the branch has no
        // key-space catalog of its own for a table it inherited, so its own rows are reachable only
        // through the record, which goes with the meta family below.
        Dictionary<string, DeferredPurgeRecord> pendingPurges = new(StringComparer.Ordinal);
        string purgePrefix = MetaKeys.PurgeKeyPrefix(id);

        for (int round = 0; round < MaxPurgeScanRounds; round++)
        {
            CatalogScanRoundsForTesting++;
            int before = catalogByTableId.Count + pendingPurges.Count;
            try
            {
                await foreach ((string key, ReadOnlyKeyValueEntry entry) in kahuna.LocateAndScanRange(
                    HLCTimestamp.Zero, metaBucket, null, true, null, true, 512,
                    HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None).ConfigureAwait(false))
                {
                    if (key.StartsWith(sequencePrefix, StringComparison.Ordinal))
                        sequenceIds.Add(key[sequencePrefix.Length..]);

                    if (key.StartsWith(purgePrefix, StringComparison.Ordinal) && entry.Value is { Length: > 0 } purgeBytes)
                    {
                        try
                        {
                            pendingPurges.TryAdd(key, MetaJsonSerializer.Deserialize(purgeBytes, MetaJsonContext.Default.DeferredPurgeRecord));
                        }
                        catch (Exception ex)
                        {
                            logger.LogWarning(ex, "Failed to parse the purge record {Key} in database {Id}", key, id);
                        }

                        continue;
                    }

                    if (!key.StartsWith(catalogPrefix, StringComparison.Ordinal) || entry.Value is not { Length: > 0 })
                        continue;

                    string tableId = key[catalogPrefix.Length..];
                    try
                    {
                        string[] indexIds = MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.StringArray);
                        catalogByTableId.TryAdd(tableId, [.. indexIds]);
                    }
                    catch (Exception ex)
                    {
                        logger.LogWarning(ex, "Failed to parse keyspace catalog for table {TableId} in database {Id}", tableId, id);
                    }
                }
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to scan meta bucket for catalog while purging database (id={Id})", id);
                break;
            }

            // A confirming round that adds nothing new means the catalog is fully collected.
            if (round > 0 && catalogByTableId.Count + pendingPurges.Count == before)
                break;
        }

        // Build the row, large-value and index bucket prefixes and exact stats keys.
        List<(string bucket, string keyPrefix)> rowIndexPrefixes = [];
        List<string> exactKeys = [];
        HashSet<string> coveredTableIds = [];

        foreach ((string tableId, List<string> indexIds) in catalogByTableId)
        {
            coveredTableIds.Add(tableId);
            rowIndexPrefixes.Add(BucketOf(KvKeyBuilder.RowSpaceOf(id, tableId)));
            rowIndexPrefixes.Add(BucketOf(KvKeyBuilder.LargeValueSpaceOf(id, tableId)));
            exactKeys.Add($"{id}:stats:{tableId}");
            foreach (string indexId in indexIds)
                rowIndexPrefixes.Add(BucketOf(KvKeyBuilder.IndexSpaceOf(id, tableId, indexId)));
        }

        // Safety net: live tables not yet in the catalog (unavailable on a headless resume).
        if (safetyNetTables is not null)
        {
            foreach (TableSchema table in safetyNetTables)
            {
                if (table.Id is null || coveredTableIds.Contains(table.Id))
                    continue;
                rowIndexPrefixes.Add(BucketOf(KvKeyBuilder.RowSpaceOf(id, table.Id)));
                rowIndexPrefixes.Add(BucketOf(KvKeyBuilder.LargeValueSpaceOf(id, table.Id)));
                exactKeys.Add($"{id}:stats:{table.Id}");
                if (table.Indexes is not null)
                    foreach (TableIndexSchema index in table.Indexes)
                        if (!string.IsNullOrEmpty(index.KvId))
                            rowIndexPrefixes.Add(BucketOf(KvKeyBuilder.IndexSpaceOf(id, table.Id, index.KvId)));
            }
        }

        // The data the pending purge records name. A key space the catalog covers already is purged twice,
        // which costs one empty scan.
        foreach (DeferredPurgeRecord pending in pendingPurges.Values)
        {
            if (pending.Kind == DeferredPurgeKind.SequenceCounter)
            {
                if (pending.SequenceId is { Length: > 0 } counterId)
                    sequenceIds.Add(counterId);

                continue;
            }

            if (pending.StorageId is not { Length: > 0 } storageId)
                continue;

            if (pending.Kind == DeferredPurgeKind.TableData)
            {
                rowIndexPrefixes.Add(BucketOf(KvKeyBuilder.RowSpaceOf(id, storageId)));
                rowIndexPrefixes.Add(BucketOf(KvKeyBuilder.LargeValueSpaceOf(id, storageId)));

                if (pending.TableId is { Length: > 0 } droppedTableId)
                    exactKeys.Add($"{id}:stats:{droppedTableId}");

                if (pending.SequenceIds is not null)
                    sequenceIds.UnionWith(pending.SequenceIds);
            }

            foreach (string indexId in pending.IndexIds)
                rowIndexPrefixes.Add(BucketOf(KvKeyBuilder.IndexSpaceOf(id, storageId, indexId)));
        }

        // Track verified completion across every phase — the caller only clears the drop-in-progress
        // marker (and, for a table, the recovery record) when this is true.
        bool complete = true;

        // Purge rows and index entries.
        foreach ((string bucket, string keyPrefix) in rowIndexPrefixes)
            complete &= await PurgeBucketAsync(kahuna, id, bucket, keyPrefix, ct).ConfigureAwait(false);

        // Delete exact stats keys (no '/' suffix so unreachable by bucket scan).
        foreach (string key in exactKeys)
            complete &= await DeleteExactVerifiedAsync(kahuna, key, ct).ConfigureAwait(false);

        // Next, delete the sequencer counters, still before the meta family that named them.
        // Joined to the verified result rather than run as a best-effort side call: the caller
        // clears its recovery marker only on true, and a counter deleted "best effort" would be
        // leaked forever the moment that delete failed, because nothing revisits it.
        foreach (string sequenceId in sequenceIds)
            complete &= await DeleteSequenceVerifiedAsync(kahuna, id, sequenceId, ct).ConfigureAwait(false);

        // Finally, delete the meta namespace LAST (catalog included) so it survived for every resume.
        complete &= await PurgeMetaNamespaceAsync(kahuna, id, ct).ConfigureAwait(false);

        return complete;
    }

    /// <summary>
    /// Deletes the counters and the catalog records of every sequence owned by a reclaimed
    /// relation, so an orphan that is finally reclaimed takes its identity sequences with it.
    /// </summary>
    /// <remarks>
    /// Driven from the persisted records rather than from the live schema, because the relation is
    /// an orphan: it is not in the schema, and on a resumed sweep there may be no descriptor at
    /// all. Each record's owner is read from the record itself, which is the same link the live
    /// path uses.
    /// </remarks>
    private async Task<bool> PurgeOwnedSequencesAsync(IKahuna kahuna, string dbId, string tableId, CancellationToken ct)
    {
        string metaBucket = $"{dbId}/meta";
        string sequencePrefix = MetaKeys.SequenceKeyPrefix(dbId);

        List<string> ownedIds = [];
        OwnedSequenceScansForTesting++;

        try
        {
            // Bounded to the sequence records: the meta bucket also holds every table, history and job
            // record of the database, which this scan has no use for.
            await foreach ((string key, ReadOnlyKeyValueEntry entry) in kahuna.LocateAndScanRange(
                HLCTimestamp.Zero, metaBucket, sequencePrefix, true, MetaKeys.PrefixUpperBound(sequencePrefix), false, 512,
                HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).ConfigureAwait(false))
            {
                if (!key.StartsWith(sequencePrefix, StringComparison.Ordinal) || entry.Value is not { Length: > 0 })
                    continue;

                SequenceSchema sequence = MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.SequenceSchema);

                if (string.Equals(sequence.OwnedByTableId, tableId, StringComparison.Ordinal))
                    ownedIds.Add(key[sequencePrefix.Length..]);
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to scan for sequences owned by orphan table {TableId} in database {Id}", tableId, dbId);
            return false;
        }

        return await DeleteSequencesAsync(kahuna, dbId, ownedIds, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Test-only: counts the scans of the meta bucket that look for the sequences a relation owned. A test
    /// reads it to prove that the purge of a record that names its sequences reads none.
    /// </summary>
    internal static long OwnedSequenceScansForTesting;

    /// <summary>
    /// Deletes the counter and then the catalog record of each sequence in <paramref name="sequenceIds"/>,
    /// and returns true only when all are confirmed gone.
    /// </summary>
    private async Task<bool> DeleteSequencesAsync(IKahuna kahuna, string dbId, IReadOnlyCollection<string> sequenceIds, CancellationToken ct)
    {
        bool complete = true;

        foreach (string sequenceId in sequenceIds)
        {
            // The counter first, and the record that names it **only if the counter really went**.
            // The record is the only durable handle on that counter: a later sweep enumerates the
            // records to learn which counters exist, so deleting one whose counter survived leaves
            // the counter behind with nothing that could ever find it again. `&=` does not
            // short-circuit, which is precisely how that ordering was lost.
            if (!await DeleteSequenceVerifiedAsync(kahuna, dbId, sequenceId, ct).ConfigureAwait(false))
            {
                complete = false;
                continue;
            }

            complete &= await DeleteExactVerifiedAsync(kahuna, MetaKeys.SequenceKey(dbId, sequenceId), ct).ConfigureAwait(false);
        }

        return complete;
    }

    /// <summary>
    /// Deletes one sequence's counter and reports whether it verifiably went.
    /// </summary>
    /// <remarks>
    /// <c>NotFound</c> counts as success: the purge is resumable, so a second pass legitimately
    /// finds the counter already gone. <c>MustRetry</c> does not — it means the attempt did
    /// nothing, and reporting it as success would clear the recovery marker over a counter that
    /// is still there.
    /// </remarks>
    private async Task<bool> DeleteSequenceVerifiedAsync(IKahuna kahuna, string dbId, string sequenceId, CancellationToken ct)
    {
        string name = MetaKeys.KahunaSequenceName(dbId, sequenceId);

        try
        {
            SequenceResponseType type = await SequenceRetryPolicy.RetryWhileMustRetryAsync(
                () => kahuna.LocateAndDeleteSequence(name, SequenceDurability.Persistent, ct),
                ValueStopwatch.StartNew(),
                options.SequenceRetryBudgetMs
            ).ConfigureAwait(false);

            if (type is SequenceResponseType.Success or SequenceResponseType.NotFound)
                return true;

            logger.LogWarning(
                "Failed to delete sequence '{Sequence}' while purging database {Id}: {Response}", name, dbId, type);

            return false;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to delete sequence '{Sequence}' while purging database {Id}", name, dbId);
            return false;
        }
    }

    /// <summary>
    /// Deletes the whole <c>{id}/meta</c> namespace of database <paramref name="id"/> with verified
    /// deletes, in bounded batches, and returns <c>true</c> only after a confirming scan proves the
    /// namespace empty (the <see cref="PurgeBucketAsync"/> contract).
    ///
    /// <para>Shared by the last phase of a full keyspace purge and by the reclamation of a branch
    /// whose creation never published (a crash or an abort between the metadata copy and the registry
    /// publish). In both cases the caller holds a recovery marker that is the <em>only</em> handle on
    /// the namespace, and it must clear that marker only on <c>true</c>. A <c>false</c> here means
    /// some key is still present or its state is unknown, so the marker has to stay for a later
    /// sweep; reporting success on an unverified delete would leak the namespace permanently, because
    /// nothing else ever revisits it.</para>
    /// </summary>
    internal async Task<bool> PurgeMetaNamespaceAsync(IKahuna kahuna, string id, CancellationToken ct = default)
    {
        string metaBucket = $"{id}/meta";

        // The sequence records name counters that live outside every namespace a prefix purge can
        // reach, so they are deleted before the records that name them go. Skipped when the caller
        // is the full keyspace purge — it has already done this in its own phase, and a second pass
        // simply finds nothing, which counts as success.
        bool complete = await PurgeSequenceCountersAsync(kahuna, id, ct).ConfigureAwait(false);

        complete &= await PurgeBucketAsync(kahuna, id, metaBucket, metaBucket, ct).ConfigureAwait(false);

        return complete;
    }

    /// <summary>
    /// Deletes every sequencer counter the database's catalog names, read from the meta family
    /// that is about to be purged.
    /// </summary>
    /// <remarks>
    /// Reading the catalog is the only way to enumerate them: Kahuna's <c>__kahuna:</c> namespace
    /// is closed to the public key-value API, so nothing can list the counters a database owns.
    /// That is also why this must run before the family is deleted — afterwards there is no record
    /// left of what to delete.
    /// </remarks>
    private async Task<bool> PurgeSequenceCountersAsync(IKahuna kahuna, string id, CancellationToken ct)
    {
        string metaBucket = $"{id}/meta";
        string sequencePrefix = $"{id}/meta/sequence:";

        List<string> sequenceIds = [];

        try
        {
            await foreach ((string key, ReadOnlyKeyValueEntry _) in kahuna.LocateAndScanRange(
                HLCTimestamp.Zero, metaBucket, null, true, null, true, 512,
                HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).ConfigureAwait(false))
            {
                if (key.StartsWith(sequencePrefix, StringComparison.Ordinal))
                    sequenceIds.Add(key[sequencePrefix.Length..]);
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to scan the meta bucket for sequences while purging database (id={Id})", id);
            return false;
        }

        bool complete = true;

        foreach (string sequenceId in sequenceIds)
            complete &= await DeleteSequenceVerifiedAsync(kahuna, id, sequenceId, ct).ConfigureAwait(false);

        return complete;
    }

    /// <summary>
    /// Physically reclaims a single orphaned table's keyspace: its row bucket, every index bucket named
    /// in the persisted keyspace catalog (so historically-dropped indexes are covered), its exact stats
    /// key, the keyspace-catalog key, the per-table meta key, and finally its orphan record. Driven by
    /// <c>(dbId, tableId)</c> alone so it is idempotent and resumable — every delete is an autocommit
    /// no-op if already gone. The orphan record is deleted <b>last</b> so a crash mid-purge leaves the
    /// record for the next reclamation pass to finish.
    ///
    /// <para>The caller (the reclaimer / manual purge) is responsible for having confirmed, under the
    /// table fence, that the table is not live (its per-table meta key is absent) before purging — this
    /// method does not re-check.</para>
    /// </summary>
    /// <param name="tableId">
    /// The relation's immutable identity. Its meta, stats, orphan and keyspace-catalog keys are all
    /// filed under this.
    /// </param>
    /// <param name="storageId">
    /// The key-space the rows and index entries actually occupy, when that differs from the identity —
    /// which it does for a materialized view that has been refreshed, because a refresh replaces the
    /// storage while deliberately keeping the identity. Null means the two are the same, as for every
    /// ordinary table. Purging the identity's key-space in that case would delete nothing and silently
    /// leave a full copy of the relation behind forever.
    /// </param>
    /// <param name="knownIndexIds">
    /// Index ids to purge in addition to the ones the key-space catalog names. A table dropped inside a
    /// transaction passes every index it had, because in a branch database the catalog of an inherited
    /// table is absent.
    /// </param>
    /// <param name="ownedSequenceIds">
    /// The sequences the relation owned, when the caller knows them: the purge record of a drop outside a
    /// transaction names them, and an empty list reads no metadata. Null finds them from their catalog keys.
    /// </param>
    /// <param name="deleteOrphanRecord">
    /// False for the purge of a drop without retention, which has no orphan record of its own: a record under
    /// the relation's id can belong to contents a <c>TRUNCATE</c> retired, which this purge does not remove.
    /// Only an older version wrote such a record there; a current one has the <c>~retired</c> suffix.
    /// </param>
    /// <remarks>
    /// Only keys of the purged storage generation and of the relation's identity are deleted. The key-space
    /// catalog under the relation id is left when it differs from the storage id: on a first <c>TRUNCATE</c>
    /// it is the frozen catalog of the retired generation, or, after a <c>RELINK</c> of that generation, the
    /// catalog of another relation's live storage.
    /// </remarks>
    internal async Task<bool> PurgeTableKeyspaceAsync(
        IKahuna kahuna, string dbId, string tableId, string? storageId = null, CancellationToken ct = default,
        IReadOnlyCollection<string>? knownIndexIds = null,
        IReadOnlyCollection<string>? ownedSequenceIds = null,
        bool deleteOrphanRecord = true)
    {
        string dataId = string.IsNullOrEmpty(storageId) ? tableId : storageId;

        // The catalog names the storage generation it describes. A relation whose contents were
        // swapped has one entry per generation, so the entry to read is the one for the key-space
        // this purge is about to sweep — not the relation's identity.
        string catalogKey = $"{dbId}/meta/keyspace:{dataId}";

        // Collect index ids from the keyspace catalog (grow-only; survives DROP TABLE). A failed read
        // means index buckets may be missed, so it counts against completion.
        List<string> indexIds = [];
        bool catalogRead = false;
        try
        {
            (KeyValueResponseType catType, ReadOnlyKeyValueEntry? catEntry) = await kahuna.LocateAndTryGetValue(
                HLCTimestamp.Zero, catalogKey, -1, HLCTimestamp.Zero,
                KeyValueDurability.Persistent, ct).ConfigureAwait(false);
            KahunaRetryPolicy.ThrowIfReadRefused(catType);

            if (catType == KeyValueResponseType.Get && catEntry?.Value is { Length: > 0 })
                indexIds = [.. MetaJsonSerializer.Deserialize(catEntry.Value, MetaJsonContext.Default.StringArray)];

            catalogRead = catType is KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist;

            // Compatibility: a relation swapped before the catalog was keyed by storage generation has
            // its only entry under the relation id. Reading it keeps an old swapped materialized view's
            // index buckets purgeable.
            if (indexIds.Count == 0 && !string.Equals(dataId, tableId, StringComparison.Ordinal))
            {
                (KeyValueResponseType legacyType, ReadOnlyKeyValueEntry? legacyEntry) = await kahuna.LocateAndTryGetValue(
                    HLCTimestamp.Zero, $"{dbId}/meta/keyspace:{tableId}", -1, HLCTimestamp.Zero,
                    KeyValueDurability.Persistent, ct).ConfigureAwait(false);
                KahunaRetryPolicy.ThrowIfReadRefused(legacyType);

                if (legacyType == KeyValueResponseType.Get && legacyEntry?.Value is { Length: > 0 })
                    indexIds = [.. MetaJsonSerializer.Deserialize(legacyEntry.Value, MetaJsonContext.Default.StringArray)];
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to read keyspace catalog for orphan table {TableId} in database {Id}", tableId, dbId);
        }

        // Purge row, large-value and index buckets, and delete the stats/catalog/meta keys — all verified. The orphan
        // record is NOT touched here; it is the recovery marker and is deleted only if everything else
        // is confirmed gone, so an incomplete purge leaves the record for a later sweep to finish.
        // The caller may know index ids the catalog does not hold: a branch database has no catalog of
        // its own for a table it inherited, yet keeps its own entries for that table's indexes.
        if (knownIndexIds is not null)
        {
            foreach (string known in knownIndexIds)
            {
                if (!indexIds.Contains(known))
                    indexIds.Add(known);
            }
        }

        bool complete = catalogRead;
        complete &= await PurgeSpaceAsync(kahuna, dbId, KvKeyBuilder.RowSpaceOf(dbId, dataId), ct).ConfigureAwait(false);
        complete &= await PurgeSpaceAsync(kahuna, dbId, KvKeyBuilder.LargeValueSpaceOf(dbId, dataId), ct).ConfigureAwait(false);
        foreach (string indexId in indexIds)
            complete &= await PurgeSpaceAsync(kahuna, dbId, KvKeyBuilder.IndexSpaceOf(dbId, dataId, indexId), ct).ConfigureAwait(false);

        // The sequences this relation's identity columns own go with it, and only here: a deferred
        // drop deliberately kept them so a RELINK would bring back a table whose identity column
        // can still issue. Reclaim is the point at which the relation stops being recoverable.
        complete &= ownedSequenceIds is null
            ? await PurgeOwnedSequencesAsync(kahuna, dbId, tableId, ct).ConfigureAwait(false)
            : await DeleteSequencesAsync(kahuna, dbId, ownedSequenceIds, ct).ConfigureAwait(false);

        foreach (string key in new[]
        {
            $"{dbId}:stats:{tableId}",
            catalogKey,
            MetaKeys.StorageRewriteKey(dbId, dataId),
            $"{dbId}/meta/table:{tableId}",
        })
            complete &= await DeleteExactVerifiedAsync(kahuna, key, ct).ConfigureAwait(false);

        // Only remove the recovery record once all data is verified gone.
        if (!complete)
            return false;

        return !deleteOrphanRecord || await DeleteExactVerifiedAsync(kahuna, $"{dbId}/meta/orphan:{tableId}", ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Physically reclaims one retired contents generation: its row bucket, every index bucket the
    /// frozen catalog names, the catalog itself, and finally the record that protected it.
    /// </summary>
    /// <remarks>
    /// <para><b>Deliberately narrower than <see cref="PurgeTableKeyspaceAsync"/>.</b> That method also
    /// deletes the relation's meta key and statistics blob, which is right for a dropped relation and
    /// catastrophic here: the relation that owned this generation is still live, and on its first
    /// truncate the retired key-space carries that relation's own id. Deleting by id would remove a
    /// live table from the catalog.</para>
    ///
    /// <para>The record is deleted last and only when everything else is verified gone, so an
    /// interrupted purge is finished by a later sweep rather than losing track of what is left. It is
    /// addressed by its own id (<see cref="OrphanTableRecord.TableId"/>), and deleted through
    /// <see cref="DeleteRetiredContentsRecordAsync"/>.</para>
    /// </remarks>
    internal async Task<bool> PurgeRetiredContentsAsync(
        IKahuna kahuna, string dbId, OrphanTableRecord record, CancellationToken ct = default)
    {
        string retiredStorageId = record.RetiredStorageId;
        string catalogKey = $"{dbId}/meta/keyspace:{retiredStorageId}";

        List<string> indexIds = [];
        bool catalogRead = false;
        try
        {
            (KeyValueResponseType catType, ReadOnlyKeyValueEntry? catEntry) = await kahuna.LocateAndTryGetValue(
                HLCTimestamp.Zero, catalogKey, -1, HLCTimestamp.Zero,
                KeyValueDurability.Persistent, ct).ConfigureAwait(false);
            KahunaRetryPolicy.ThrowIfReadRefused(catType);

            if (catType == KeyValueResponseType.Get && catEntry?.Value is { Length: > 0 })
                indexIds = [.. MetaJsonSerializer.Deserialize(catEntry.Value, MetaJsonContext.Default.StringArray)];

            catalogRead = catType is KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to read the keyspace catalog for retired contents {StorageId} in database {Id}", retiredStorageId, dbId);
        }

        bool complete = catalogRead;
        complete &= await PurgeSpaceAsync(kahuna, dbId, KvKeyBuilder.RowSpaceOf(dbId, retiredStorageId), ct).ConfigureAwait(false);
        complete &= await PurgeSpaceAsync(kahuna, dbId, KvKeyBuilder.LargeValueSpaceOf(dbId, retiredStorageId), ct).ConfigureAwait(false);

        foreach (string indexId in indexIds)
            complete &= await PurgeSpaceAsync(kahuna, dbId, KvKeyBuilder.IndexSpaceOf(dbId, retiredStorageId, indexId), ct).ConfigureAwait(false);

        complete &= await DeleteExactVerifiedAsync(kahuna, catalogKey, ct).ConfigureAwait(false);
        complete &= await DeleteExactVerifiedAsync(kahuna, MetaKeys.StorageRewriteKey(dbId, retiredStorageId), ct).ConfigureAwait(false);

        if (!complete)
            return false;

        return await DeleteRetiredContentsRecordAsync(kahuna, dbId, record, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes a record of retired contents when its key still holds those contents
    /// (<see cref="OrphanTableRecord.IsSameRetiredContents"/>). True when the record is gone, or when
    /// another record holds the key: a deferred drop of the source relation moved a record with an old key
    /// and wrote the dropped table's record there, which this delete must not remove. The moved record
    /// names the same storage, and a later sweep finishes it.
    /// </summary>
    /// <remarks>
    /// The read and the delete are two calls with no lock, so a drop that commits between them is not
    /// seen. The check covers the long window, the purge itself; the drop also locks the key before it
    /// reads it, and only a record that an older version wrote can be at a table's id.
    /// </remarks>
    internal async Task<bool> DeleteRetiredContentsRecordAsync(IKahuna kahuna, string dbId, OrphanTableRecord record, CancellationToken ct)
    {
        string recordKey = MetaKeys.OrphanKey(dbId, record.TableId);

        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, recordKey, -1, HLCTimestamp.Zero,
            KeyValueDurability.Persistent, ct).ConfigureAwait(false);
        KahunaRetryPolicy.ThrowIfReadRefused(type);

        if (type != KeyValueResponseType.Get || entry?.Value is not { Length: > 0 } bytes)
            return true;

        OrphanTableRecord current = MetaJsonSerializer.Deserialize(bytes, MetaJsonContext.Default.OrphanTableRecord);
        if (!OrphanTableRecord.IsSameRetiredContents(current, record))
            return true;

        return await DeleteExactVerifiedAsync(kahuna, recordKey, ct).ConfigureAwait(false);
    }

    // Test-only: counts the number of delete batches the purge has issued, so a test with a low
    // KeyspacePurgeBatchSize can prove the purge actually pages (multiple batches) rather than
    // materialising the whole bucket in one shot.
    internal static long PurgeBatchesForTesting;

    /// <summary>
    /// Test-only: counts the scans a purge starts at the beginning of a bucket. A test reads it to prove
    /// that the scans from the start do not grow with the number of keys: each batch after the first
    /// starts after the previous batch's last key.
    /// </summary>
    internal static long PurgeScansFromStartForTesting;

    /// <summary>
    /// Test-only hook: awaited after each batch of a purge is deleted, with the bucket. A test throws from
    /// it, for its own bucket only, to stop a purge part-way, as a crash would. Null in production; a test
    /// clears it after use.
    /// </summary>
    internal static Func<string, Task>? TestInterceptAfterPurgeBatch;

    // Test-only: counts the keyspace-catalog scan rounds, so a test can prove the collection re-scans
    // (a confirming round) rather than reading the catalog once — the guard against a transient miss.
    internal static long CatalogScanRoundsForTesting;

    /// <summary>
    /// Test-only: counts the confirming re-scans a purge performs after a bucket first reads as
    /// empty. A test reads it to prove one empty scan is not accepted as proof the bucket is drained.
    /// </summary>
    internal static long EmptyPurgeScansForTesting;

    /// <summary>
    /// Test-only: counts the delete-many round trips a purge issues. A test reads it next to
    /// <see cref="PurgeBatchesForTesting"/> to prove a batch is deleted in one round trip, not in one
    /// autocommit delete per key.
    /// </summary>
    internal static long PurgeDeleteRoundTripsForTesting;

    /// <summary>
    /// Pairs a row or index key space with the stored-key prefix its members carry: the key space
    /// is what a scan addresses, and the prefix (the key space plus the <c>'/'</c> key-space
    /// separator) is what every stored key of that space starts with. Composed here, next to the
    /// purge, so the two halves cannot drift apart.
    /// </summary>
    private static (string bucket, string keyPrefix) BucketOf(string keySpace) => (keySpace, keySpace + "/");

    /// <summary>
    /// Purges one row, large-value or index key space of database <paramref name="dbId"/>, and returns true
    /// only when the key space is confirmed empty. Used by <see cref="DeferredPurgeRunner"/> to remove the
    /// data that a published change set or a <c>DROP INDEX</c> made unreachable.
    /// </summary>
    internal Task<bool> PurgeKeySpaceAsync(IKahuna kahuna, string dbId, string keySpace, CancellationToken ct = default)
        => PurgeSpaceAsync(kahuna, dbId, keySpace, ct);

    /// <summary>Deletes one key and returns true only when it is confirmed gone; see <see cref="DeleteExactVerifiedAsync"/>.</summary>
    internal Task<bool> DeleteKeyVerifiedAsync(IKahuna kahuna, string key, CancellationToken ct = default)
        => DeleteExactVerifiedAsync(kahuna, key, ct);

    /// <summary>Purges one row or index key space; see <see cref="PurgeBucketAsync"/> for the contract.</summary>
    private Task<bool> PurgeSpaceAsync(IKahuna kahuna, string id, string keySpace, CancellationToken ct)
    {
        (string bucket, string keyPrefix) = BucketOf(keySpace);
        return PurgeBucketAsync(kahuna, id, bucket, keyPrefix, ct);
    }

    /// <summary>
    /// Deletes every key under <paramref name="keyPrefix"/> in <paramref name="bucket"/> in bounded
    /// batches of <see cref="CamusDBOptions.KeyspacePurgeBatchSize"/>: scan one batch, delete it, and
    /// scan on from the batch's last key; at the end, scan again from the start to confirm. Peak memory is one batch regardless of how large the overlay is — a <c>DROP DATABASE</c>
    /// can span an entire database. The loop ends after <see cref="MaxPurgeScanRounds"/> consecutive
    /// scans make no progress (all-empty or all-failed), which also absorbs a transient scan miss; a
    /// batch that deletes nothing (persistent delete errors) counts as no-progress so the loop can't
    /// spin. Each batch is deleted with one delete-many call (<see cref="DeleteBatchVerifiedAsync"/>),
    /// so the batch size also sets how many keys share one Raft round; every delete is an idempotent
    /// autocommit operation, so a re-scan after a partial batch is safe.
    ///
    /// <para>The all-empty streak is the one that matters for correctness. Reporting a bucket drained
    /// is what lets the caller clear the recovery markers, and once they are gone nothing revisits the
    /// keyspace — so a single scan that came back empty because it failed, rather than because the
    /// bucket was empty, would leak the whole database silently and permanently.</para>
    /// </summary>
    private async Task<bool> PurgeBucketAsync(IKahuna kahuna, string id, string bucket, string keyPrefix, CancellationToken ct)
    {
        int batchSize = options.KeyspacePurgeBatchSize;
        if (batchSize < 1) batchSize = 1;

        // The scan after a deleted batch starts after that batch's last key. A scan from the start would
        // walk again over every key the earlier batches deleted, while the store still keeps their deleted
        // versions, so N keys in batches of B would cost about N²/B inspected entries. Only scans from the
        // start count as proof that the bucket is empty: a scan past the cursor that comes back empty
        // sends the next scan back to the start.
        string? resumeAfter = null;

        int failStreak = 0;
        int emptyStreak = 0;
        while (true)
        {
            ct.ThrowIfCancellationRequested();

            if (resumeAfter is null)
                PurgeScansFromStartForTesting++;

            List<string> batch = [];
            try
            {
                await foreach ((string key, ReadOnlyKeyValueEntry _) in kahuna.LocateAndScanRange(
                    HLCTimestamp.Zero, bucket, resumeAfter, resumeAfter is null, null, true, batchSize,
                    HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).ConfigureAwait(false))
                {
                    if (!key.StartsWith(keyPrefix, StringComparison.Ordinal))
                        continue;

                    batch.Add(key);
                    if (batch.Count >= batchSize)
                        break; // bound memory; the next iteration re-scans for the remainder
                }
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Failed to scan bucket '{Bucket}' while purging database (id={Id})", bucket, id);
                return false; // scan failed → cannot prove the bucket is empty
            }

            // An empty scan is evidence the bucket is drained, not proof of it: a scan that fails
            // after its keys are gone and a scan that fails before reading any look identical from
            // here — both simply end. Treating the first empty batch as "drained" let a failed scan
            // clear the recovery markers, and with the markers gone nothing ever revisits the
            // keyspace. Require MaxPurgeScanRounds consecutive empty scans instead, which is what
            // this method's summary has always claimed and what the catalog scan in
            // PurgeKeyspaceByIdAsync already does.
            //
            // No back-off between the confirming rounds, unlike the delete-failure path below. This
            // method runs once per row bucket AND once per index bucket, so a database with a few
            // tables purges dozens of buckets and any per-round sleep is paid dozens of times over
            // for a drop that is behaving perfectly. Re-issuing the scan is the retry that matters;
            // a page that is merely lagging is already retried with back-off inside the scan itself,
            // and the scan round trip is its own natural spacing.
            if (batch.Count == 0)
            {
                // The end of the bucket past the cursor: confirm from the start.
                if (resumeAfter is not null)
                {
                    resumeAfter = null;
                    continue;
                }

                if (++emptyStreak >= MaxPurgeScanRounds)
                    return true;

                EmptyPurgeScansForTesting++;
                continue;
            }

            emptyStreak = 0;

            PurgeBatchesForTesting++;

            // One delete-many call for the whole batch: one Raft round per batch, not one per key.
            int deleted = await DeleteBatchVerifiedAsync(kahuna, batch, ct).ConfigureAwait(false);

            if (deleted == batch.Count)
            {
                failStreak = 0; // real progress; scan on from the last deleted key
                resumeAfter = batch[^1];
                if (logger.IsEnabled(LogLevel.Debug))
                    logger.LogDebug("Purged {Count} key(s) under bucket '{Bucket}' for dropped database (id={Id})", batch.Count, bucket, id);

                if (TestInterceptAfterPurgeBatch is { } intercept)
                    await intercept(bucket).ConfigureAwait(false);

                continue;
            }

            // Some keys were not confirmed deleted. The cursor stays, so the next scan reads the same
            // window again and retries them. Bound the retries so a persistently failing key
            // does not spin forever; give up and report the bucket as not-yet-empty (the recovery
            // markers stay in place and a later sweep / startup resume retries).
            if (++failStreak >= MaxPurgeScanRounds)
                return false;

            await Task.Delay(failStreak * 20, ct).ConfigureAwait(false);
        }
    }
}
