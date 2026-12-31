/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Runtime.CompilerServices;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// Per-table data access layer built on top of <see cref="IKahuna"/>. This type is the entry point
/// callers use; the work is split across focused collaborators it composes:
///
/// <list type="bullet">
///   <item><see cref="KvKeyBuilder"/> — composes every key and holds the per-index metadata.</item>
///   <item><see cref="KvRangeLockManager"/> — range, point and exclusive key locks.</item>
///   <item><see cref="KvBranchReader"/> — lineage-aware probes and raw iterators.</item>
///   <item><see cref="KvRowAccessor"/> / <see cref="KvIndexAccessor"/> — primary rows and secondary indexes.</item>
///   <item><see cref="KvBatchWriter"/> — the set-based insert/update/delete and bulk purges.</item>
///   <item><see cref="KvLargeValueReader"/> — resolves compressed and out-of-line cells before row bytes are returned.</item>
///   <item><see cref="KahunaRetryPolicy"/> and <see cref="KvConflictMessageBuilder"/> — retry rules and conflict diagnostics.</item>
/// </list>
///
/// <para>Key layout. Every key of one table starts with <c>{dbId}:{tableId}</c>, so databases are
/// isolated in the shared keyspace. The <c>'|'</c> after it is Kahuna's placement-group separator and
/// the last <c>'/'</c> is Kahuna's key-space separator:</para>
///
/// <code>
///   Primary rows:      {dbId}:{tableId}|r/{rowIdHex24}                         -> serialized row bytes
///   Unique index:      {dbId}:{tableId}|i:{indexId}/{encodedKey}               -> rowIdHex24 (UTF-8)
///   Non-unique index:  {dbId}:{tableId}|i:{indexId}/{encodedKey}{rowIdHex24}   -> rowIdHex24 (UTF-8)
///     (rowId appended without separator; it is always exactly 24 lowercase hex chars)
///   Large value:       {dbId}:{tableId}|v/{rowIdHex24}{ordinalHex4}             -> stored cell bytes
/// </code>
///
/// <para><b>Large values.</b> A row may store a variable-length cell compressed, or as a pointer to
/// a value under its own <c>|v</c> key (see <see cref="RowStorageForms"/>). Every row read here takes
/// a <see cref="LargeValueFetch"/>; the default (null) resolves every such cell, so the bytes a caller
/// gets are always decodable. A write of a large value always accompanies a write of its row key in
/// the same batch and transaction, and a delete of a row removes the values its pointers name.</para>
///
/// <para><b>Table id format:</b> newly created tables get a <em>short base-62</em> table id allocated
/// from a per-store persistent monotonic sequence (<c>_system/tableseq</c>) via
/// <see cref="CamusDB.Core.CommandsExecutor.Controllers.DatabaseRegistry.AllocateTableIdAsync"/>.
/// The id is typically 1–4 characters (e.g. <c>"1"</c>, <c>"A0"</c>) and contains none of the key
/// separators (<c>/</c>, <c>:</c>, <c>|</c>, <c>~</c>). Tables created before this change keep their original
/// 24-character lowercase-hex ObjectId (e.g. <c>"6849f3a1c2e7d50b4f8a91d3"</c>); the two forms
/// coexist safely because their lengths and character sets never overlap.</para>
///
/// <para><b>Hash-routing constraint (the default mode).</b> Kahuna addresses a <em>key space</em> —
/// the prefix before the last <c>'/'</c> — for scans, locks and range registration, and under hash
/// routing it places a key space by its <em>placement group</em>, the prefix before the first
/// <c>'|'</c>. A key space must resolve to exactly one partition whether it is reached by a scan
/// (<c>LocateAndScanRange(prefix)</c>) or by a point write (<c>TrySet(key)</c>), or a scan would miss
/// rows a write placed elsewhere. For rows the bucket prefix <c>{dbId}:{tableId}|r</c> is the key
/// space of every row key. For indexes the bucket prefix <c>{dbId}:{tableId}|i:{indexId}</c> is the key
/// space of every key <c>{dbId}:{tableId}|i:{indexId}/{...}</c>, because the last slash sits before
/// the suffix and non-unique keys append the rowId with no extra slash. Do not add slashes to a key
/// or a bucket prefix without re-deriving both sides of that equality.</para>
///
/// <para><b>Why the group separator is there.</b> The rows and every index of a table name the same
/// placement group, <c>{dbId}:{tableId}</c>, so they hash to the same partition. A point update that
/// reads a unique-index entry and then writes the row therefore reads and writes on one partition,
/// which is the condition for Kahuna's one-phase commit path; without the group the two key spaces
/// hash independently and almost every indexed read on a multi-partition cluster is off-partition.
/// The cost is concentration: a table and all its indexes share one partition's leader. This is an
/// on-disk layout, so changing it is a storage-revision change (see
/// <see cref="EmbeddedKahunaOptionsBuilder.CurrentStorageRevision"/>) migrated by logical dump and
/// reimport only.</para>
///
/// <para><b>This is a property of hash routing only, not a layout invariant.</b> When
/// <see cref="CamusDBOptions.KeyRangeShardingEnabled"/> is on, this store's row space — and every
/// eligible index space — is registered for key-range routing instead, and Kahuna may split a
/// space into child ranges owned by different partitions, so one table's keys are no longer
/// confined to a single partition. Correctness there comes from the range map rather than from the
/// hash agreement above: reads resolve every intersecting range descriptor and merge the results in
/// key order, and writes that arrive while a range boundary is moving are refused with
/// <c>MustRetry</c> and retried by <see cref="KahunaRetryPolicy"/>. Kahuna still seeds a key-range
/// space's first range by its placement group, so a table's spaces start together there too.
/// Nothing in the key layout changes.</para>
///
/// <para>All write methods take a <see cref="KvTransaction"/> so they can accumulate acquired locks
/// and modified keys for the 2-phase commit.</para>
/// </summary>
public sealed partial class KvTableStore
{
    private readonly IKahuna kahuna;
    private readonly ILogger logger;

    private readonly KvKeyBuilder keys;
    private readonly KvConflictMessageBuilder messages;
    private readonly KahunaRetryPolicy retry;
    private readonly KvRangeLockManager locks;
    private readonly KvBranchReader branch;
    private readonly KvRowAccessor rows;
    private readonly KvIndexAccessor indexes;
    private readonly KvBatchWriter batch;
    private readonly KvComparedRowWriter comparedRows;
    private readonly KvLargeValueReader largeValues;
    private readonly UniqueRowIdCache? rowIdCache;

    // Branch lineage stores, in nearest-parent-first order. Retained (rather than only their key
    // builders and readers) because RegisterIndexDirections has to propagate into each ancestor.
    // Empty for root databases.
    private readonly (KvTableStore store, HLCTimestamp forkTimestamp)[] ancestorStores;

    /// <summary>
    /// Row ids that cut the table into ranges of about equal row count, from the last scan that read the
    /// whole table (<see cref="RowRangeMarks"/>). Empty until then. The array is never changed after it is
    /// published, so a reader takes the reference once.
    /// </summary>
    private ObjectIdValue[] rowRangeCuts = [];

    /// <summary>
    /// Creates a table store for the given <paramref name="dbId"/> and <paramref name="tableId"/>.
    /// Pass <paramref name="ancestorStores"/> (nearest parent first) when the database is a branch;
    /// read methods will walk the lineage on a miss so inherited rows and index entries are visible
    /// without having been physically copied into the branch namespace.
    /// <paramref name="dbName"/> and <paramref name="tableName"/> are carried purely for
    /// diagnostics (lock-conflict and deadline messages name the object a user recognizes);
    /// they are never part of a KV key, so an empty value only degrades an error message.
    /// Pass <paramref name="ancestorReadGuard"/> when THIS store is itself one of a branch's
    /// ancestor levels: every read it answers is then a frozen as-of-fork snapshot read, and the
    /// guard verifies the branch's snapshot-hold chain so a lapsed hold fails the read closed
    /// instead of returning a silently incomplete result (see <see cref="BranchSnapshotHoldGuard"/>).
    /// </summary>
    public KvTableStore(
        IKahuna kahuna,
        CamusDBOptions options,
        string dbId,
        string tableId,
        string tableName = "",
        ILogger<ICamusDB>? logger = null,
        (KvTableStore store, HLCTimestamp forkTimestamp)[]? ancestorStores = null,
        string dbName = "",
        BranchSnapshotHoldGuard? ancestorReadGuard = null)
    {
        ArgumentNullException.ThrowIfNull(kahuna);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrEmpty(dbId);
        ArgumentException.ThrowIfNullOrEmpty(tableId);

        this.kahuna = kahuna;
        this.logger = logger ?? NullLogger<ICamusDB>.Instance;
        this.ancestorStores = ancestorStores ?? [];

        keys = new KvKeyBuilder(dbId, dbName, tableId, tableName);
        messages = new KvConflictMessageBuilder(keys, options);
        retry = new KahunaRetryPolicy(messages, options);
        locks = new KvRangeLockManager(kahuna, this.logger, keys, messages, retry, options);

        BranchLevel[] levels = new BranchLevel[this.ancestorStores.Length];
        for (int i = 0; i < this.ancestorStores.Length; i++)
        {
            (KvTableStore ancestorStore, HLCTimestamp forkTimestamp) = this.ancestorStores[i];
            levels[i] = new BranchLevel(ancestorStore.keys, ancestorStore.branch, forkTimestamp);
        }

        branch = new KvBranchReader(kahuna, keys, levels, ancestorReadGuard);
        rows = new KvRowAccessor(kahuna, keys, locks, branch, retry);

        // Root databases only: a branch resolves a key through ancestor levels and tombstones, which the
        // remembered-id shortcut does not model. See UniqueRowIdCache for why no invalidation is needed.
        UniqueRowIdCache? rowIdCache = options.PointReadRowIdCacheEnabled && this.ancestorStores.Length == 0
            ? new UniqueRowIdCache(options.PointReadRowIdCacheMaxEntries)
            : null;
        this.rowIdCache = rowIdCache;

        indexes = new KvIndexAccessor(kahuna, keys, locks, branch, retry, rowIdCache);
        batch = new KvBatchWriter(kahuna, this.logger, keys, locks, branch, retry, messages, options, rowIdCache);
        comparedRows = new KvComparedRowWriter(keys, locks, branch, batch, retry);
        largeValues = new KvLargeValueReader(keys, branch, options);

        if (this.ancestorStores.Length >= BranchMetrics.LineageWarningThreshold)
        {
            BranchMetrics.RecordDeepLineageWarning();
            this.logger.LogWarning(
                "Table '{Table}' opened on a branch with lineage depth {Depth}. " +
                "Point reads probe every ancestor level on a miss and scans open one iterator per level. " +
                "Consider compacting the branch chain to reduce read amplification.",
                tableName, this.ancestorStores.Length);
        }
    }

    /// <summary>
    /// Swaps in a newly published configuration snapshot, forwarding it to every collaborator that
    /// reads configuration. Reference assignment is atomic and the record itself stays immutable;
    /// readers pin the field once at the top of an operation, so an in-flight operation keeps the
    /// snapshot it started with and a change takes effect at the next operation boundary.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next)
    {
        messages.ApplyOptions(next);
        retry.ApplyOptions(next);
        locks.ApplyOptions(next);
        batch.ApplyOptions(next);
        largeValues.ApplyOptions(next);
    }

    /// <summary>Key composition and per-index metadata for this table. Read by a descendant's lineage.</summary>
    internal KvKeyBuilder Keys => keys;

    /// <summary>Lineage-aware raw read layer for this table. Read by a descendant's lineage.</summary>
    internal KvBranchReader BranchReader => branch;

    /// <summary>
    /// The Kahuna key space for this table's rows (<c>{dbId}:{tableId}|r</c>) — the prefix before the last
    /// <c>'/'</c> of every row key. This is the exact string to pass to
    /// <see cref="IKahuna.RegisterKeyRange"/> when opting the row space into key-range routing.
    /// </summary>
    public string RowKeySpace => keys.RowBucketPrefix;

    /// <summary>
    /// <c>{dbId}:{tableId}</c> — the placement group every key space of this table shares. Handed to
    /// <see cref="KvTransaction.EnsureSessionStartedAsync"/> by paths that open a deferred session
    /// without going through this store's accessors, so the session anchors on this table's
    /// partition exactly as an accessor-opened session would.
    /// </summary>
    public string PlacementGroup => keys.TableKeyPrefix;

    /// <summary>
    /// The Kahuna key space for a secondary index (<c>{dbId}:{tableId}|i:{indexId}</c>). Pass to
    /// <see cref="IKahuna.RegisterKeyRange"/> when opting an index into key-range routing. All
    /// column types are order-safe for range routing (String included, via its ordered ASCII encoding).
    /// </summary>
    public string IndexKeySpace(string indexId) => keys.BuildIndexBucketPrefix(indexId);

    /// <summary>
    /// The Kahuna key space for this table's out-of-line values (<c>{dbId}:{tableId}|v</c>). Registered
    /// for key-range routing wherever the row space is, and recorded as a query-result dependency beside
    /// the row space.
    /// </summary>
    public string LargeValueKeySpace => keys.LargeValueBucketPrefix;

    /// <summary>
    /// Returns the full KV key for the given row: <c>{dbId}:{tableId}|r/{rowIdHex24}</c>.
    /// Used by the dependency collector to record per-row point dependencies without exposing
    /// the internal key-prefix fields.
    /// </summary>
    public string RowPointKey(ObjectIdValue rowId) => keys.BuildRowKey(rowId);

    /// <summary>
    /// Exposes the underlying <see cref="IKahuna"/> instance for use by the strict-validation
    /// path, which needs direct key probes with <c>LastModified</c> timestamps. Not for general
    /// DML/DDL use — those must go through <see cref="KvTransaction"/> to track lock and key sets.
    /// </summary>
    internal IKahuna Kahuna => kahuna;

    /// <summary>
    /// Number of ancestor levels this store is configured to walk on a read miss.
    /// Zero for root databases (no ancestry). This is the per-read amplification factor:
    /// a point read may probe up to <c>LineageDepth</c> extra levels, and a range scan
    /// opens <c>LineageDepth</c> extra iterators. Exposed for observability and tests;
    /// see <see cref="BranchMetrics"/> for process-wide counters.
    /// </summary>
    public int LineageDepth => branch.Depth;

    // -----------------------------------------------------------------------
    // Index registration (table-open time)
    // -----------------------------------------------------------------------

    /// <summary>
    /// Registers the human-readable display name for an index KvId so that duplicate-key
    /// errors show the mutable index name (e.g., <c>robots.name_idx</c>) rather than the
    /// immutable KvId stored in KV keys. Called by <c>TableOpener</c> for every index entry
    /// when loading a table, before any DML can reference the index.
    /// </summary>
    public void RegisterIndexName(string indexId, string displayName) => keys.RegisterIndexName(indexId, displayName);

    /// <summary>
    /// Registers the per-column sort directions for an index KvId so that key encoding and index
    /// scans invert the ordinal order of descending columns. A null or all-ascending vector keeps the
    /// encoder on its ascending fast path, leaving every existing index byte-identical. Called by
    /// <c>TableOpener</c> for each loaded index and by the index-add path, before any DML can
    /// reference the index.
    ///
    /// <para>The registration propagates into the branch lineage: an ancestor namespace stores this
    /// index with the same descending encoding, so a lineage lookup must encode identically.</para>
    /// </summary>
    public void RegisterIndexDirections(string indexId, OrderType[]? directions)
    {
        keys.RegisterIndexDirections(indexId, directions);

        foreach ((KvTableStore ancestorStore, HLCTimestamp _) in ancestorStores)
            ancestorStore.RegisterIndexDirections(indexId, directions);
    }

    // -----------------------------------------------------------------------
    // Range (prefix) locking — opt-in serializable scans
    // -----------------------------------------------------------------------

    /// <inheritdoc cref="KvRangeLockManager.AcquireRowRangeLockAsync"/>
    public Task AcquireRowRangeLockAsync(KvTransaction tx, bool exclusive = false, CancellationToken cancellationToken = default)
        => locks.AcquireRowRangeLockAsync(tx, exclusive, cancellationToken);

    /// <inheritdoc cref="KvRangeLockManager.AcquireExclusiveRowSpaceFenceAsync"/>
    public Task AcquireExclusiveRowSpaceFenceAsync(KvTransaction tx, CancellationToken cancellationToken = default)
        => locks.AcquireExclusiveRowSpaceFenceAsync(tx, cancellationToken);

    /// <inheritdoc cref="KvRangeLockManager.AcquireIndexRangeLockAsync"/>
    public Task AcquireIndexRangeLockAsync(KvTransaction tx, string indexId, bool exclusive = false, CancellationToken cancellationToken = default)
        => locks.AcquireIndexRangeLockAsync(tx, indexId, exclusive, cancellationToken);

    /// <inheritdoc cref="KvRangeLockManager.AcquireBoundedIndexRangeLockAsync"/>
    public Task AcquireBoundedIndexRangeLockAsync(
        KvTransaction tx,
        string indexId,
        CompositeColumnValue? fromBound, bool fromInclusive,
        CompositeColumnValue? toBound,   bool toInclusive,
        bool unique,
        bool exclusive = false,
        CancellationToken cancellationToken = default,
        int keyColumnCount = 0)
        => locks.AcquireBoundedIndexRangeLockAsync(tx, indexId, fromBound, fromInclusive, toBound, toInclusive, unique, exclusive, cancellationToken, keyColumnCount);

    /// <inheritdoc cref="KvRangeLockManager.InListLocksEachValue"/>
    public bool InListLocksEachValue(KvTransaction tx, string indexId, int valueCount)
        => locks.InListLocksEachValue(tx, indexId, valueCount);

    /// <inheritdoc cref="KvRangeLockManager.AcquireIndexEqualityLockAsync"/>
    public Task AcquireIndexEqualityLockAsync(
        KvTransaction tx,
        string indexId,
        CompositeColumnValue key,
        bool unique,
        int keyColumnCount,
        CancellationToken cancellationToken = default)
        => locks.AcquireIndexEqualityLockAsync(tx, indexId, key, unique, keyColumnCount, cancellationToken);

    // -----------------------------------------------------------------------
    // Primary row operations
    // -----------------------------------------------------------------------

    /// <inheritdoc cref="KvRowAccessor.PointReadCalls"/>
    internal long PrimaryRowPointReadCalls => rows.PointReadCalls;

    /// <inheritdoc cref="KvRowAccessor.BatchReadCalls"/>
    internal long PrimaryRowBatchReadCalls => rows.BatchReadCalls;

    // Each read checks that the statement recorded it, when the statement has a dependency collector. The
    // LockAnd… methods have no check: only a write calls them, and a statement with a collector is read-only.
    private void CheckRowRead(KvTransaction tx) => tx.DependencyCollector?.CheckRead(RowKeySpace, null);

    private void CheckIndexRead(KvTransaction tx, string indexId) => tx.DependencyCollector?.CheckRead(RowKeySpace, IndexKeySpace(indexId));

    /// <inheritdoc cref="KvComparedRowWriter.ReadCalls"/>
    internal long PrimaryRowComparedReadCalls => comparedRows.ReadCalls;

    /// <inheritdoc cref="KvRowAccessor.ReusedMutationReads"/>
    internal long PrimaryRowReusedMutationReads => rows.ReusedMutationReads;

    /// <inheritdoc cref="KvLargeValueReader.FetchCalls"/>
    internal long LargeValueFetchCalls => largeValues.FetchCalls;

    /// <summary>
    /// Point-reads one row. See <see cref="KvRowAccessor.GetRow"/> for the snapshot, locking and
    /// ancestry rules. <paramref name="largeValues"/> selects the compressed and out-of-line cells to
    /// resolve before the bytes are returned; null resolves them all. With <paramref name="aborts"/>, a
    /// retryable abort is recorded there instead of thrown and the answer is a null the caller must not
    /// use (see <see cref="RetryableAbortSink"/>). An UPDATE or a DELETE that finds its row by a unique key
    /// passes <paramref name="forWrite"/>, which locks the row exclusively before the read.
    /// A <c>FOR UPDATE NOWAIT</c> passes <paramref name="noWait"/>: a row lock the read cannot get at once
    /// then fails it with <see cref="CamusDBErrorCodes.LockNotAvailable"/>.
    /// </summary>
    public async ValueTask<ReadOnlyMemory<byte>?> GetRow(KvTransaction tx, ObjectIdValue rowId, CancellationToken cancellationToken = default, LargeValueFetch? largeValues = null, RetryableAbortSink? aborts = null, bool forWrite = false, bool noWait = false)
    {
        CheckRowRead(tx);

        ReadOnlyMemory<byte>? row = await rows.GetRow(tx, rowId, cancellationToken, aborts, forWrite, noWait).ConfigureAwait(false);
        if (row is not { } data || !RowStorageForms.HasTrailer(data.Span) || largeValues is { IsRaw: true })
            return row;

        ReadOnlyMemory<byte>?[] batchOfOne = [row];
        await this.largeValues.ResolveAsync(tx, [rowId], batchOfOne, largeValues, cancellationToken).ConfigureAwait(false);
        return batchOfOne[0];
    }

    /// <summary>
    /// Batch point-read. See <see cref="KvRowAccessor.GetRowsBatch"/>. The out-of-line values of the
    /// whole batch are fetched in one more round trip, and only when some row needs one.
    /// </summary>
    public async Task<ReadOnlyMemory<byte>?[]> GetRowsBatch(KvTransaction tx, IReadOnlyList<ObjectIdValue> rowIds, CancellationToken cancellationToken = default, LargeValueFetch? largeValues = null)
    {
        CheckRowRead(tx);

        ReadOnlyMemory<byte>?[] result = await rows.GetRowsBatch(tx, rowIds, cancellationToken).ConfigureAwait(false);
        await this.largeValues.ResolveAsync(tx, rowIds, result, largeValues, cancellationToken).ConfigureAwait(false);
        return result;
    }

    /// <summary>
    /// Batch point-read of the rows an index scan found, with the shared row locks a Serializable
    /// read-write transaction must hold. See <see cref="KvRowAccessor.GetRowsBatchForRead"/>. A query
    /// that fetches index matches in batches uses this, not <see cref="GetRowsBatch"/>, so a batched
    /// read keeps the locks a per-row <see cref="GetRow"/> would take. <paramref name="noWait"/> has the
    /// meaning it has there.
    /// </summary>
    public async Task<ReadOnlyMemory<byte>?[]> GetRowsBatchForRead(KvTransaction tx, IReadOnlyList<ObjectIdValue> rowIds, CancellationToken cancellationToken = default, LargeValueFetch? largeValues = null, bool noWait = false)
    {
        CheckRowRead(tx);

        ReadOnlyMemory<byte>?[] result = await rows.GetRowsBatchForRead(tx, rowIds, cancellationToken, noWait).ConfigureAwait(false);
        await this.largeValues.ResolveAsync(tx, rowIds, result, largeValues, cancellationToken).ConfigureAwait(false);
        return result;
    }

    /// <summary>
    /// Lock-acquiring batch point-read for a mutation write phase. See
    /// <see cref="KvRowAccessor.GetRowsBatchLockedForMutation"/>. With <paramref name="aborts"/>, a
    /// retryable abort is recorded there instead of thrown and the rows answered are all null.
    /// </summary>
    public async Task<ReadOnlyMemory<byte>?[]> GetRowsBatchLockedForMutation(KvTransaction tx, IReadOnlyList<ObjectIdValue> rowIds, CancellationToken cancellationToken = default, LargeValueFetch? largeValues = null, RetryableAbortSink? aborts = null, bool mayReuseReads = false)
    {
        // The leaf scans and the index probes of a join fetch their rows here too.
        CheckRowRead(tx);

        ReadOnlyMemory<byte>?[] result = await rows.GetRowsBatchLockedForMutation(tx, rowIds, cancellationToken, aborts, mayReuseReads).ConfigureAwait(false);
        if (aborts is { HasAbort: true })
            return result;

        // The rows were read at the latest committed state, so their values are too.
        await this.largeValues.ResolveAsync(tx, rowIds, result, largeValues, cancellationToken, latest: true).ConfigureAwait(false);
        return result;
    }

    /// <summary>
    /// The read an UPDATE or DELETE write phase must use: it locks the rows first and reads them second.
    ///
    /// <para><b>Why the order matters.</b> At Read Committed the locate scan and
    /// <see cref="GetRowsBatchLockedForMutation"/> take no lock, and a pessimistic write takes its
    /// exclusive lock only in <see cref="UpdateRowsBatch"/> or <see cref="DeleteRowsBatch"/>. A value
    /// computed between the read and that lock is computed from a row another transaction may have
    /// changed and committed in the gap. <c>UPDATE t SET v = concat(v, 'x')</c> then overwrites the
    /// other commit, and both transactions succeed: a lost update. Kahuna aborts that stale write only
    /// when the other commit came through the same node, so the engine must not depend on it. Taking
    /// the exclusive row locks before the read closes the gap: the read returns the latest committed
    /// row, and no other writer can change it until this transaction ends.</para>
    ///
    /// <para><b>Per transaction shape.</b> A pessimistic transaction below Serializable takes the
    /// exclusive row locks here (<see cref="KvBatchWriter.AcquireRowLocksForMutationAsync"/>). A
    /// Serializable read-write transaction that locks its reads takes the exclusive point lock of each row
    /// here (<see cref="KvRowAccessor.LockRowsForWriteAsync"/>), so the write has no shared lock to upgrade.
    /// Past the escalation threshold it takes the shared lock on the whole bucket instead, as a read does.
    /// An optimistic transaction takes no lock: its batch read is folded into the commit-time read set, so
    /// a competing commit aborts it at commit.
    /// </para>
    ///
    /// <para>A row that a concurrent commit deleted comes back null, as it does from every batch read.
    /// The caller must skip it and re-check its predicate on the rows that remain.</para>
    ///
    /// <para>With <paramref name="aborts"/>, a retryable abort from the lock or the read is recorded
    /// there instead of thrown, and the caller must test <see cref="RetryableAbortSink.HasAbort"/>
    /// before it reads any row (see <see cref="RetryableAbortSink"/>).</para>
    /// </summary>
    public async Task<ReadOnlyMemory<byte>?[]> LockAndReadRowsForMutationAsync(KvTransaction tx, IReadOnlyList<ObjectIdValue> rowIds, CancellationToken cancellationToken = default, LargeValueFetch? largeValues = null, RetryableAbortSink? aborts = null)
    {
        if (rowIds.Count == 0)
            return [];

        await batch.AcquireRowLocksForMutationAsync(tx, rowIds, cancellationToken, aborts).ConfigureAwait(false);
        if (aborts is { HasAbort: true })
            return new ReadOnlyMemory<byte>?[rowIds.Count];

        await rows.LockRowsForWriteAsync(tx, rowIds, cancellationToken).ConfigureAwait(false);

        // The write phase computes from these rows and writes them back, so a row this transaction
        // already read by key can stand in for the read (KvRangeLockManager.ReusesPointReadsForWrites).
        return await GetRowsBatchLockedForMutation(tx, rowIds, cancellationToken, largeValues, aborts, mayReuseReads: true).ConfigureAwait(false);
    }

    /// <summary>
    /// Locks a page of rows for <c>SELECT … FOR UPDATE</c> and reads each locked row at its latest
    /// committed head. The order is the one <see cref="LockAndReadRowsForMutationAsync"/> keeps, for the
    /// same reason: a row read before its lock could be changed by a commit in the gap, and the
    /// statement would return a value that the lock no longer protects.
    ///
    /// <para><b>The locks.</b> Every row takes the exclusive row-key lock that an UPDATE of the row
    /// takes (<see cref="KvBatchWriter.AcquireRowLocksForLockingReadAsync"/>). A Serializable read-write
    /// transaction also turns its point lock on the row key into an exclusive one, so a
    /// Serializable reader cannot take a shared lock on the row before this transaction ends, and a
    /// later UPDATE of the row finds the lock already exclusive. Both locks follow the policy:
    /// <see cref="RowLockWaitPolicy.Wait"/> waits for a holder under wait-die as an UPDATE does, NOWAIT
    /// fails at once and SKIP LOCKED, which has only the key lock, skips the row at once.</para>
    ///
    /// <para><b>Locks before this step.</b> At Serializable the scan that found the row has already
    /// taken a shared point lock on it, and on each unique index entry it looked up. The query passes
    /// NOWAIT to those reads too (<see cref="CommandsExecutor.Models.Tickets.QueryTicket.NoWait"/>),
    /// because a held row is met there first. A locking read keeps that shared lock: it is the only lock
    /// on a row that the WHERE clause drops, which never reaches this step.</para>
    ///
    /// <para><b>The result.</b> Aligned with <paramref name="rowIds"/>. A row comes back null when a
    /// concurrent commit deleted it, and also, under <see cref="RowLockWaitPolicy.SkipLocked"/>, when
    /// another transaction holds it; <c>Skipped</c> tells the two apart (null for the other policies).
    /// A held row under the other policies throws, after the wait-die wait for the default. Every cell of a returned row is resolved: the caller
    /// re-checks the predicate and returns the row, and either may read any column.</para>
    ///
    /// <para>The locks stay until the transaction commits or rolls back, also on a row the caller then
    /// drops because its re-check fails. Kahuna releases a transaction's locks only when it ends.</para>
    /// </summary>
    internal async Task<(ReadOnlyMemory<byte>?[] Rows, bool[]? Skipped)> LockAndReadRowsForLockingReadAsync(
        KvTransaction tx,
        IReadOnlyList<ObjectIdValue> rowIds,
        RowLockWaitPolicy policy,
        CancellationToken cancellationToken = default)
    {
        if (rowIds.Count == 0)
            return ([], policy == RowLockWaitPolicy.SkipLocked ? [] : null);

        bool[]? skipped = await batch.AcquireRowLocksForLockingReadAsync(tx, rowIds, policy, cancellationToken).ConfigureAwait(false);

        List<ObjectIdValue> locked;
        if (skipped is null || Array.IndexOf(skipped, true) < 0)
        {
            locked = rowIds as List<ObjectIdValue> ?? [.. rowIds];
        }
        else
        {
            locked = new(rowIds.Count);
            for (int i = 0; i < rowIds.Count; i++)
            {
                if (!skipped[i])
                    locked.Add(rowIds[i]);
            }
        }

        if (KvRangeLockManager.IsSerializableReadWrite(tx))
        {
            foreach (ObjectIdValue rowId in locked)
            {
                string key = keys.BuildRowKey(rowId);
                if (!tx.HasPointLock(keys.RowBucketPrefix, key, RangeLockMode.Exclusive))
                    await locks.UpgradeToExclusivePointLockAsync(tx, keys.RowBucketPrefix, key, cancellationToken, noWait: policy == RowLockWaitPolicy.NoWait).ConfigureAwait(false);
            }
        }

        ReadOnlyMemory<byte>?[] lockedRows = await GetRowsBatchLockedForMutation(tx, locked, cancellationToken).ConfigureAwait(false);

        if (ReferenceEquals(locked, rowIds) || locked.Count == rowIds.Count)
            return (lockedRows, skipped);

        ReadOnlyMemory<byte>?[] aligned = new ReadOnlyMemory<byte>?[rowIds.Count];
        int next = 0;
        for (int i = 0; i < rowIds.Count; i++)
        {
            if (!skipped![i])
                aligned[i] = lockedRows[next++];
        }

        return (aligned, skipped);
    }

    /// <summary>
    /// Resolves, in place, the cells <paramref name="largeValues"/> requires in rows that were read
    /// with <see cref="LargeValueFetch.Raw"/>. Lets a mutation read which keys a row points at first
    /// and then resolve only the values it must compare.
    ///
    /// <para>Pass <paramref name="latest"/> for rows read by <see cref="LockAndReadRowsForMutationAsync"/>:
    /// they hold the latest committed state, and their values must be read at it too, not at a
    /// statement timestamp.</para>
    /// </summary>
    internal Task ResolveLargeValuesAsync(KvTransaction tx, IReadOnlyList<ObjectIdValue> rowIds, ReadOnlyMemory<byte>?[] rowData, LargeValueFetch? largeValues, CancellationToken cancellationToken = default, bool latest = false)
        => this.largeValues.ResolveAsync(tx, rowIds, rowData, largeValues, cancellationToken, latest);

    /// <summary>
    /// First scan window: once a marked row is seen, up to this many rows are held so their out-of-line
    /// values are fetched in one batch. Rows before the first marked row stream through unbuffered.
    /// </summary>
    private const int LargeValueScanWindowInitial = 16;

    /// <summary>
    /// Largest scan window, one Kahuna scan page. Each full window doubles the next one up to this size:
    /// a <c>LIMIT</c> query that stops early holds few extra rows, while a scan that reads the whole
    /// table pays one fetch per page instead of one per small window.
    /// </summary>
    private const int LargeValueScanWindowMax = KvStoreConstants.DefaultPageSize;

    /// <summary>
    /// Full or bounded table scan in ascending row-id order. See <see cref="KvRowAccessor.ScanRows"/>
    /// for bounds, snapshot and folding. Rows are streamed; when a row carries marked cells, it and the
    /// rows after it are held in a window (<see cref="LargeValueScanWindowInitial"/> rows, doubling up to
    /// <see cref="LargeValueScanWindowMax"/>) so the window's out-of-line values cost one fetch. A window
    /// also closes before a row that would take its recorded decoded size past
    /// <see cref="CamusDBOptions.LargeValueResolveBatchBytes"/>, so a window of large compressible values
    /// never holds more than that bound plus one row; such a window does not grow the next one. A row a
    /// read-committed re-read finds deleted is skipped.
    ///
    /// <para>Pass <paramref name="forEstimate"/> only when the rows set the price of a plan and never a row of
    /// the result. The scan is then no dependency of a cached statement.</para>
    ///
    /// <para>A scan of the whole table that runs to its end also records where to cut the table into ranges,
    /// for <see cref="TrySplitRowScanAsync"/>. <paramref name="rangeView"/> reads one of those ranges.</para>
    /// </summary>
    public async IAsyncEnumerable<(ObjectIdValue rowId, ReadOnlyMemory<byte> data)> ScanRows(
        KvTransaction tx,
        long? maxRows = null,
        ObjectIdValue? afterRowId = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default,
        ObjectIdValue? untilRowId = null,
        ObjectIdValue? fromRowId = null,
        LargeValueFetch? largeValues = null,
        bool forEstimate = false,
        KvReadView? rangeView = null)
    {
        if (!forEstimate)
            tx.DependencyCollector?.CheckRead(RowKeySpace, RowKeySpace);

        IAsyncEnumerable<(ObjectIdValue rowId, ReadOnlyMemory<byte> data)> source =
            rows.ScanRows(tx, maxRows, afterRowId, cancellationToken, untilRowId, fromRowId, rangeView);

        if (largeValues is { IsRaw: true })
        {
            await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) raw in source.ConfigureAwait(false))
                yield return raw;
            yield break;
        }

        bool wholeTable = maxRows is null && afterRowId is null && untilRowId is null && fromRowId is null;
        RowRangeMarks? marks = wholeTable && !branch.IsBranch ? new() : null;

        List<ObjectIdValue>? windowIds = null;
        List<ReadOnlyMemory<byte>?>? windowRows = null;
        int window = LargeValueScanWindowInitial;
        long budget = this.largeValues.ResolveBatchBytes;
        long windowBytes = 0;

        await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in source.ConfigureAwait(false))
        {
            marks?.Add(rowId, 1);

            if (windowIds is null or { Count: 0 } && !RowStorageForms.HasTrailer(data.Span))
            {
                yield return (rowId, data);
                continue;
            }

            long rowBytes = RowStorageForms.MarkedRawBytes(data.Span);

            if (budget > 0 && windowIds is { Count: > 0 } && windowBytes + rowBytes > budget)
            {
                ReadOnlyMemory<byte>?[] full = [.. windowRows!];
                await this.largeValues.ResolveAsync(tx, windowIds, full, largeValues, cancellationToken).ConfigureAwait(false);

                for (int i = 0; i < full.Length; i++)
                {
                    if (full[i] is { } row)
                        yield return (windowIds[i], row);
                }

                windowIds.Clear();
                windowRows!.Clear();
                windowBytes = 0;

                if (!RowStorageForms.HasTrailer(data.Span))
                {
                    yield return (rowId, data);
                    continue;
                }
            }

            (windowIds ??= new(LargeValueScanWindowInitial)).Add(rowId);
            (windowRows ??= new(LargeValueScanWindowInitial)).Add(data);
            windowBytes += rowBytes;

            if (windowIds.Count < window)
                continue;

            window = Math.Min(window * 2, LargeValueScanWindowMax);

            ReadOnlyMemory<byte>?[] resolved = [.. windowRows];
            await this.largeValues.ResolveAsync(tx, windowIds, resolved, largeValues, cancellationToken).ConfigureAwait(false);

            for (int i = 0; i < resolved.Length; i++)
            {
                if (resolved[i] is { } row)
                    yield return (windowIds[i], row);
            }

            windowIds.Clear();
            windowRows.Clear();
            windowBytes = 0;
        }

        if (windowIds is { Count: > 0 })
        {
            ReadOnlyMemory<byte>?[] resolved = [.. windowRows!];
            await this.largeValues.ResolveAsync(tx, windowIds, resolved, largeValues, cancellationToken).ConfigureAwait(false);

            for (int i = 0; i < resolved.Length; i++)
            {
                if (resolved[i] is { } row)
                    yield return (windowIds[i], row);
            }
        }

        if (marks is not null)
            PublishRowRanges(marks);
    }

    /// <summary>
    /// Replaces the cuts of the table with the ones <paramref name="marks"/> collected. Call it only after a
    /// scan read the whole table. Concurrent scans can publish at the same time; the last one wins.
    /// </summary>
    internal void PublishRowRanges(RowRangeMarks marks) => Volatile.Write(ref rowRangeCuts, marks.ToCuts());

    /// <summary>
    /// The ranges a scan of the whole table by <paramref name="tx"/> can read at the same time, and the view all
    /// of them must read at; null when the table has to be read by one scan. Take the row range lock of the
    /// scan (<see cref="AcquireRowRangeLockAsync"/>) before this call.
    ///
    /// <para><b>One state for all ranges.</b> One scan reads its later pages at the snapshot of its first page.
    /// Separate scans have separate first pages, so they agree only when something else fixes the state: a
    /// read timestamp, or this transaction's lock on the whole row range, which holds back every other writer.
    /// With neither there is no split.</para>
    ///
    /// <para><b>No transaction identity.</b> A scan carries the identity to register its reads for the commit
    /// check, or to see the transaction's own writes (<see cref="KvTransaction.RangeScanIdentityFor"/>). Such a
    /// scan stays whole.</para>
    ///
    /// <para>No split either before a full scan has read the table through this instance, for a table of one
    /// range, and on a branch, whose rows come from a merge of several stores.</para>
    /// </summary>
    internal async ValueTask<RowRangeSplit?> TrySplitRowScanAsync(KvTransaction tx, CancellationToken cancellationToken)
    {
        ObjectIdValue[] cuts = Volatile.Read(ref rowRangeCuts);

        if (cuts.Length == 0 || branch.IsBranch || tx.ValidatesReads)
            return null;

        // The workers read the transaction id at the same time, so the session must be open before they start.
        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        if (!tx.RangeScanIdentityFor(keys.RowBucketPrefix).IsNull())
            return null;

        KvReadView view = tx.QueryReadView;

        if (view.Timestamp.IsNull() && !tx.HasWholeBucketLock(keys.RowBucketPrefix))
            return null;

        return new RowRangeSplit(cuts, view);
    }

    /// <summary>
    /// Inserts a new row. Acquires a pessimistic exclusive lock then writes the key.
    /// Throws <see cref="CamusDBException"/> if the lock or set fails.
    /// </summary>
    public Task InsertRow(KvTransaction tx, ObjectIdValue rowId, byte[] data, CancellationToken cancellationToken = default)
        => rows.WriteRow(tx, rowId, data, cancellationToken);

    /// <summary>
    /// Updates an existing row. Same mechanics as insert — the KV store overwrites the value.
    /// </summary>
    public Task UpdateRow(KvTransaction tx, ObjectIdValue rowId, byte[] data, CancellationToken cancellationToken = default)
        => rows.WriteRow(tx, rowId, data, cancellationToken);

    /// <inheritdoc cref="KvRowAccessor.DeleteRow"/>
    public Task DeleteRow(KvTransaction tx, ObjectIdValue rowId, CancellationToken cancellationToken = default)
        => rows.DeleteRow(tx, rowId, cancellationToken);

    // -----------------------------------------------------------------------
    // Secondary index operations
    // -----------------------------------------------------------------------

    /// <inheritdoc cref="KvIndexAccessor.LookupUnique"/>
    public ValueTask<ObjectIdValue?> LookupUnique(KvTransaction tx, string indexId, CompositeColumnValue key, CancellationToken cancellationToken = default, bool noWait = false)
    {
        CheckIndexRead(tx, indexId);
        return indexes.LookupUnique(tx, indexId, key, cancellationToken, noWait);
    }

    /// <summary>Whether this store remembers key → row-id mappings for its unique lookups (root database, feature on).</summary>
    public bool RemembersUniqueRowIds => rowIdCache is not null;

    /// <summary>Remembered key → row-id mappings held right now (diagnostics and tests).</summary>
    public int RememberedUniqueRowIds => rowIdCache?.Count ?? 0;

    /// <inheritdoc cref="KvIndexAccessor.TryGetCachedUniqueRowId"/>
    public bool TryGetCachedUniqueRowId(string indexId, CompositeColumnValue key, out ObjectIdValue rowId, out string? kvKey)
        => indexes.TryGetCachedUniqueRowId(indexId, key, out rowId, out kvKey);

    /// <inheritdoc cref="KvIndexAccessor.EvictCachedUniqueRowId"/>
    public void EvictCachedUniqueRowId(string kvKey) => indexes.EvictCachedUniqueRowId(kvKey);

    /// <summary>Plants a remembered mapping so a test can exercise the stale-id fallback.</summary>
    internal void RememberUniqueRowIdForTesting(string kvKey, ObjectIdValue rowId) => rowIdCache?.Set(kvKey, rowId);

    /// <summary>The remembered index keys, for tests that plant a mapping under the key the planner built.</summary>
    internal IReadOnlyCollection<string> RememberedUniqueRowIdKeysForTesting() => rowIdCache is null ? [] : [.. rowIdCache.Keys];

    internal bool TryGetCachedUniqueRowIdForTesting(string kvKey, out ObjectIdValue rowId)
    {
        rowId = default;
        return rowIdCache is not null && rowIdCache.TryGet(kvKey, out rowId);
    }

    /// <inheritdoc cref="KvIndexAccessor.LookupUniqueManyAsync"/>
    internal Task<bool[]> LookupUniqueManyAsync(KvTransaction tx, string indexId, IReadOnlyList<CompositeColumnValue> keys, CancellationToken cancellationToken = default)
    {
        CheckIndexRead(tx, indexId);
        return indexes.LookupUniqueManyAsync(tx, indexId, keys, cancellationToken);
    }

    /// <inheritdoc cref="KvIndexAccessor.LookupUniqueRowIdsAsync"/>
    internal Task<ObjectIdValue?[]> LookupUniqueRowIdsAsync(KvTransaction tx, string indexId, IReadOnlyList<CompositeColumnValue> keys, CancellationToken cancellationToken = default)
    {
        CheckIndexRead(tx, indexId);
        return indexes.LookupUniqueRowIdsAsync(tx, indexId, keys, cancellationToken);
    }

    /// <inheritdoc cref="KvIndexAccessor.LockAndLookupUniqueManyAsync"/>
    internal Task<bool[]> LockAndLookupUniqueManyAsync(KvTransaction tx, string indexId, IReadOnlyList<CompositeColumnValue> keys, CancellationToken cancellationToken = default)
        => indexes.LockAndLookupUniqueManyAsync(tx, indexId, keys, cancellationToken);

    /// <inheritdoc cref="KvIndexAccessor.LockUniqueKeysExclusiveAsync"/>
    internal Task LockUniqueKeysExclusiveAsync(KvTransaction tx, string indexId, IReadOnlyList<CompositeColumnValue> keys, CancellationToken cancellationToken = default)
        => indexes.LockUniqueKeysExclusiveAsync(tx, indexId, keys, cancellationToken);

    /// <inheritdoc cref="KvIndexAccessor.LockAndLookupUniqueRowIdsForWriteAsync"/>
    internal Task<(ObjectIdValue?[] RowIds, string?[] KvKeys)> LockAndLookupUniqueRowIdsForWriteAsync(KvTransaction tx, string indexId, IReadOnlyList<CompositeColumnValue> keys, CancellationToken cancellationToken = default)
        => indexes.LockAndLookupUniqueRowIdsForWriteAsync(tx, indexId, keys, cancellationToken);

    /// <inheritdoc cref="KvIndexAccessor.IndexPrefixExistsAsync"/>
    internal Task<bool> IndexPrefixExistsAsync(KvTransaction tx, string indexId, ColumnType[] keyTypes, CompositeColumnValue prefix, bool unique, CancellationToken cancellationToken = default)
    {
        CheckIndexRead(tx, indexId);
        return indexes.IndexPrefixExistsAsync(tx, indexId, keyTypes, prefix, unique, cancellationToken);
    }

    /// <inheritdoc cref="KvIndexAccessor.LookupUniqueUntracked"/>
    internal Task<ObjectIdValue?> LookupUniqueUntracked(string indexId, CompositeColumnValue key, CancellationToken cancellationToken = default)
        => indexes.LookupUniqueUntracked(indexId, key, cancellationToken);

    /// <inheritdoc cref="KvIndexAccessor.LookupUniqueCovering"/>
    public Task<(ObjectIdValue rowId, ReadOnlyMemory<byte> includeTuple)?> LookupUniqueCovering(
        KvTransaction tx,
        string indexId,
        CompositeColumnValue key,
        CancellationToken cancellationToken = default,
        bool noWait = false)
    {
        CheckIndexRead(tx, indexId);
        return indexes.LookupUniqueCovering(tx, indexId, key, cancellationToken, noWait);
    }

    /// <inheritdoc cref="KvIndexAccessor.ScanIndex"/>
    public IAsyncEnumerable<(CompositeColumnValue key, ObjectIdValue rowId, ReadOnlyMemory<byte> includeTuple)> ScanIndex(
        KvTransaction tx,
        string indexId,
        ColumnType[] keyTypes,
        CompositeColumnValue? from,
        CompositeColumnValue? to,
        bool unique,
        bool fromInclusive = true,
        bool toInclusive = true,
        long? maxRows = null,
        CancellationToken cancellationToken = default,
        bool boundsInIndexOrder = false)
    {
        CheckIndexRead(tx, indexId);
        return indexes.ScanIndex(tx, indexId, keyTypes, from, to, unique, fromInclusive, toInclusive, maxRows, cancellationToken, boundsInIndexOrder: boundsInIndexOrder);
    }

    /// <inheritdoc cref="KvIndexAccessor.ScanIndexEquality"/>
    public IAsyncEnumerable<(ObjectIdValue rowId, ReadOnlyMemory<byte> includeTuple)> ScanIndexEquality(
        KvTransaction tx,
        string indexId,
        ColumnType[] keyTypes,
        CompositeColumnValue key,
        int pageSize,
        CancellationToken cancellationToken = default,
        bool unique = false)
    {
        CheckIndexRead(tx, indexId);
        return indexes.ScanIndexEquality(tx, indexId, keyTypes, key, pageSize, cancellationToken, unique);
    }

    /// <inheritdoc cref="KvIndexAccessor.ScanIndexEqualityManyAsync"/>
    internal Task<KvIndexAccessor.IndexEqualityProbe[]> ScanIndexEqualityManyAsync(
        KvTransaction tx,
        string indexId,
        ColumnType[] keyTypes,
        IReadOnlyList<CompositeColumnValue> keys,
        int pageSize,
        CancellationToken cancellationToken = default,
        bool unique = false)
    {
        CheckIndexRead(tx, indexId);
        return indexes.ScanIndexEqualityManyAsync(tx, indexId, keyTypes, keys, pageSize, cancellationToken, unique);
    }

    /// <summary>Writes one index entry: <see cref="KvBatchWriter.PutIndexEntriesBatch"/> with one entry.</summary>
    public Task PutIndexEntry(
        KvTransaction tx,
        string indexId,
        CompositeColumnValue key,
        ObjectIdValue rowId,
        bool unique,
        bool backfillMode = false,
        byte[]? includeTuple = null,
        CancellationToken cancellationToken = default)
        => batch.PutIndexEntriesBatch(tx, indexId, [new IndexEntryWrite(key, rowId, includeTuple)], unique, backfillMode, cancellationToken);

    /// <inheritdoc cref="KvIndexAccessor.DeleteIndexEntry"/>
    public Task DeleteIndexEntry(
        KvTransaction tx,
        string indexId,
        CompositeColumnValue key,
        ObjectIdValue rowId,
        bool unique,
        CancellationToken cancellationToken = default)
        => indexes.DeleteIndexEntry(tx, indexId, key, rowId, unique, cancellationToken);

    // -----------------------------------------------------------------------
    // Batched write paths
    // -----------------------------------------------------------------------

    /// <summary>
    /// This table's index counters, read by <c>SHOW INDEX USAGE</c>; null for a store built outside a
    /// table open (an ancestor store of a branch, a test). Set by <c>TableOpener</c> once the
    /// descriptor's indexes are known, before the store is published, so every statement that reaches
    /// the store sees it. Read sites call <see cref="Diagnostics.TableIndexUsage.BeginRead"/> once per
    /// index access path; the batch writes below count their index entries once per batch.
    /// </summary>
    public Diagnostics.TableIndexUsage? IndexUsage { get; internal set; }

    /// <inheritdoc cref="KvBatchWriter.WriteRowsBatch"/>
    public async Task WriteRowsBatch(KvTransaction tx, IReadOnlyList<RowWrite> rows, CancellationToken cancellationToken = default)
    {
        await batch.WriteRowsBatch(tx, rows, cancellationToken).ConfigureAwait(false);
        IndexUsage?.CountInserts(rows);
    }

    /// <inheritdoc cref="KvBatchWriter.UpdateRowsBatch"/>
    public async Task UpdateRowsBatch(KvTransaction tx, IReadOnlyList<RowUpdate> rows, CancellationToken cancellationToken = default, RetryableAbortSink? aborts = null)
    {
        await batch.UpdateRowsBatch(tx, rows, cancellationToken, aborts).ConfigureAwait(false);

        // An abort recorded on the sink instead of thrown means the batch wrote nothing that will stay.
        if (aborts is not { HasAbort: true })
            IndexUsage?.CountUpdates(rows);
    }

    /// <summary>
    /// Updates one row with a read that leaves nothing in the transaction and a write that Kahuna refuses
    /// when the row changed after that read, and repeats the two until the write goes through. See
    /// <see cref="KvComparedRowWriter"/>, which also says when the answer is false: the caller must then
    /// update the row through <see cref="LockAndReadRowsForMutationAsync"/> and
    /// <see cref="UpdateRowsBatch"/>. True also when an abort was recorded in <paramref name="aborts"/>, so
    /// the caller tests <see cref="RetryableAbortSink.HasAbort"/> first.
    /// </summary>
    internal async Task<bool> TryUpdateComparedRowAsync(
        KvTransaction tx,
        ObjectIdValue rowId,
        Func<ReadOnlyMemory<byte>, Task<RowUpdate?>> compute,
        RetryableAbortSink? aborts = null,
        CancellationToken cancellationToken = default)
    {
        if (await comparedRows.TryUpdateAsync(tx, rowId, compute, aborts, cancellationToken).ConfigureAwait(false) is not { } written)
            return aborts is { HasAbort: true };

        IndexUsage?.CountUpdates([written]);
        return true;
    }

    /// <inheritdoc cref="KvBatchWriter.DeleteRowsBatch"/>
    public async Task DeleteRowsBatch(KvTransaction tx, IReadOnlyList<RowDelete> rows, CancellationToken cancellationToken = default)
    {
        await batch.DeleteRowsBatch(tx, rows, cancellationToken).ConfigureAwait(false);
        IndexUsage?.CountDeletes(rows);
    }

    /// <inheritdoc cref="KvBatchWriter.PutIndexEntriesBatch"/>
    public Task PutIndexEntriesBatch(
        KvTransaction tx,
        string indexId,
        IReadOnlyList<IndexEntryWrite> entries,
        bool unique,
        bool backfillMode,
        CancellationToken cancellationToken = default)
        => batch.PutIndexEntriesBatch(tx, indexId, entries, unique, backfillMode, cancellationToken);

    // -----------------------------------------------------------------------
    // Test-only seams
    // -----------------------------------------------------------------------

    /// <summary>
    /// Test-only: overwrites the row entry for <paramref name="rowId"/> with a
    /// <see cref="BranchKvKind.Tombstone"/> envelope, mirroring the locked write path of a normal row
    /// write. Useful for storage-layer tests that need to inject a tombstone directly without going
    /// through a DELETE DML statement.
    /// </summary>
    internal async Task WriteRowTombstoneForTesting(KvTransaction tx, ObjectIdValue rowId, CancellationToken cancellationToken = default)
    {
        tx.ReserveMutations(1, keys.RowBucketPrefix);
        string key = keys.BuildRowKey(rowId);
        await locks.AcquireExclusiveKeyLockAsync(tx, key, cancellationToken).ConfigureAwait(false);
        await SetTombstoneForTesting(tx, key, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Test-only: overwrites the unique-index entry for <paramref name="key"/> with a
    /// <see cref="BranchKvKind.Tombstone"/> envelope. See <see cref="WriteRowTombstoneForTesting"/>.
    /// </summary>
    internal async Task WriteUniqueIndexTombstoneForTesting(KvTransaction tx, string indexId, CompositeColumnValue key, CancellationToken cancellationToken = default)
    {
        tx.ReserveMutations(1, keys.RowBucketPrefix);
        string kvKey = keys.BuildUniqueIndexKey(indexId, key);
        await locks.AcquireExclusiveKeyLockAsync(tx, kvKey, cancellationToken).ConfigureAwait(false);
        await SetTombstoneForTesting(tx, kvKey, cancellationToken).ConfigureAwait(false);
    }

    private async Task SetTombstoneForTesting(KvTransaction tx, string key, CancellationToken cancellationToken)
    {
        (KeyValueResponseType type, _, _) = await retry.RetryOnMustRetryRegistered(tx, "row tombstone write", key,
            (coordinatorKey, operationId) => kahuna.LocateAndTrySetKeyValue(tx.TransactionId, key, BranchKvCodec.EncodeTombstone(), null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, cancellationToken, coordinatorKey: coordinatorKey, operationId: operationId),
            cancellationToken
        ).ConfigureAwait(false);

        if (type != KeyValueResponseType.Set)
            throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"WriteRowTombstoneForTesting failed for key {key}: {type}");

        tx.TrackModified(key, KeyValueDurability.Persistent);
    }
}
