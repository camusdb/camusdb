/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using System.Runtime.CompilerServices;
using Kahuna;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// Owns every Kahuna lock one table's access paths take: the range (prefix) locks that make a scan
/// serializable, the singleton point locks that implement strict two-phase locking for a read, and
/// the exclusive key locks a write needs to drive 2PC.
///
/// <para><b>Why range locks and point locks are the same mechanism.</b> A Kahuna range lock over
/// <c>[key, key]</c> is a point lock, so read protection and phantom protection are expressed once.
/// Two transactions holding <c>Shared</c> locks over overlapping ranges coexist; Kahuna's write-path
/// fence is what rejects a phantom mutation into a range someone holds.</para>
///
/// <para><b>Deadlock avoidance is by timestamp order, not by detection.</b> When an
/// <c>AlreadyLocked</c> denial names its holder, the requester compares transaction start
/// timestamps: an older requester waits for a younger holder, a younger requester aborts at once and
/// is replayed from BeginAsync. Waits therefore only ever point older-to-younger, so no wait cycle
/// can form and two transactions contending in reverse order can never both abort. One requester is
/// exempt from the age rule: a transaction that holds no range lock, no key lock and has staged no
/// write (<see cref="KvTransaction.HoldsNoLocksOrWrites"/>) is nobody's holder, so its wait can never
/// close a cycle, and it waits out the lock-wait deadline whatever its age. The exclusive key locks
/// follow the same rule (<see cref="AcquireExclusiveKeyLockAsync"/>, and the batched acquire of
/// <see cref="KvBatchWriter"/>), so every wait in either mechanism points older to younger or starts
/// from a transaction that holds nothing.</para>
///
/// <para><b>A write held back by a lock follows the rule too.</b> Kahuna refuses a set into a key that
/// another transaction's range lock covers, or that carries its live write intent, with
/// <c>MustRetry</c>, and names that transaction. The batched set of <see cref="KvBatchWriter"/> orders
/// the wait by the same rule. This is what decides a write-skew pair, in which each of two transactions
/// scans a range and then writes into the range of the other. A single-key set or delete and a batched
/// physical delete get no holder from Kahuna, so they wait out the lock-wait deadline whatever their
/// age.</para>
///
/// <para><b>A live write intent is a lock holder too.</b> Kahuna refuses a Shared or Exclusive
/// range acquire while a covered key carries another transaction's live write intent, and names
/// that writer as the holder. The rules above therefore also order a reader against an in-flight
/// writer, which is the reader-side half of strict two-phase locking; the write path's refusal of
/// a mutation under a foreign range lock is the other half.</para>
///
/// <para><b>Optimistic transactions still lock their scans.</b> The write path skips the explicit
/// exclusive lock under optimistic locking, but a Serializable scan takes its shared range lock
/// regardless of <see cref="KvTransaction.Locking"/>: a range is not a key, and only the lock keeps a
/// scan phantom-free. A read of a single key is different. By default an optimistic transaction takes
/// no lock for it and proves it at commit (<see cref="ValidatesPointReadsAtCommit"/>);
/// <see cref="CamusDBOptions.SerializableOptimisticPointLocks"/> true makes it take the shared point
/// lock and upgrade it at the write, as a pessimistic transaction does.</para>
///
/// <para><b>A pinned snapshot never locks.</b> A transaction with a <see cref="KvTransaction.ReadTimestamp"/>
/// (the Serializable read-only shape) reads every key as of that timestamp, on every page, range and
/// partition, so its read is consistent with no lock at all. <see cref="ScanTakesPredicateLock"/> is the
/// one place that decides which transactions take a scan lock, in every routing mode.</para>
/// </summary>
internal sealed class KvRangeLockManager
{
    private readonly IKahuna kahuna;
    private readonly ILogger logger;
    private readonly KvKeyBuilder keys;
    private readonly KvConflictMessageBuilder messages;
    private readonly KahunaRetryPolicy retry;

    /// <summary>Configuration snapshot; swapped atomically by <see cref="ApplyOptions"/>.</summary>
    private CamusDBOptions options;

    // Safety-net expiry for an exclusive range (prefix) lock. The lock is released explicitly when
    // the owning transaction commits or rolls back; this expiry only bounds a leak if the client
    // dies mid-transaction. A range scan that needs serializable isolation should comfortably
    // finish inside this window.
    private int RangeLockExpiresMs => options.RangeLockExpiresMs;

    internal KvRangeLockManager(
        IKahuna kahuna,
        ILogger logger,
        KvKeyBuilder keys,
        KvConflictMessageBuilder messages,
        KahunaRetryPolicy retry,
        CamusDBOptions options)
    {
        this.kahuna = kahuna;
        this.logger = logger;
        this.keys = keys;
        this.messages = messages;
        this.retry = retry;
        this.options = options;
    }

    /// <summary>Swaps in a newly published configuration snapshot. See <see cref="KvTableStore.ApplyOptions"/>.</summary>
    internal void ApplyOptions(CamusDBOptions next) => options = next;

    /// <summary>
    /// True when this transaction is the one shape that needs phantom protection as part of strict
    /// two-phase locking. Read paths use it to decide whether a shared predicate lock is taken at
    /// all; it is deliberately independent of <see cref="KvTransaction.Locking"/>.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool IsSerializableReadWrite(KvTransaction tx)
        => tx is { IsolationLevel: CamusIsolationLevel.Serializable, TransactionMode: CamusTransactionMode.ReadWrite };

    /// <summary>
    /// Decides whether a scan by <paramref name="tx"/> takes a shared predicate (range) lock at all.
    /// The lock is the phantom fence of strict two-phase locking, so only a Serializable read-write
    /// transaction takes it (<see cref="IsSerializableReadWrite"/>), and it does so in every routing mode.
    ///
    /// <para><b>Read Committed takes no scan lock, in either routing mode.</b> Read Committed promises
    /// no phantom protection, and a lock held to commit made its scans block, or abort, every writer
    /// into the scanned range. Under key-range routing the pages of one scan can come from several
    /// ranges on several partitions, but that is the same latest-state read per page that a hash-routed
    /// scan does across its pages. A Read Committed write still locks each key it writes.</para>
    ///
    /// <para>A transaction that reads at a pinned snapshot (<see cref="KvTransaction.ReadTimestamp"/> set,
    /// the Serializable read-only shape) never locks either. Kahuna serves every key it reads as of that
    /// timestamp, so the read is consistent by MVCC alone (see
    /// <c>docs/transactions-locking-and-isolation.md</c> §9.3). A split is no reason to lock: the Kahuna
    /// scan re-resolves the range map per page and reads a moved range at the fixed timestamp from the
    /// source's retained rows.</para>
    ///
    /// <para>The Zero-identity case is not decided here. Such a transaction cannot own a lock, and
    /// <see cref="AcquireRangeLockAsync"/> skips it after the session start.</para>
    /// </summary>
    private static bool ScanTakesPredicateLock(KvTransaction tx) => IsSerializableReadWrite(tx);

    /// <summary>
    /// True when <paramref name="tx"/> proves its single-key reads at commit instead of locking them: a
    /// Serializable read-write optimistic transaction whose reads are folded into its read set, on a node configured with
    /// <see cref="CamusDBOptions.SerializableOptimisticPointLocks"/> false. Kahuna checks every key the
    /// transaction read and did not write against the committed head at commit, the absence of a key
    /// included, and checks a key it read and then wrote as the base of that write. A range is not a key,
    /// so scans keep their locks.
    /// </summary>
    /// <summary>
    /// The flags of a write by <paramref name="tx"/>: <paramref name="flags"/>, plus the flag that makes the
    /// write give way to an older running reader of the key when the transaction takes no lock for the keys
    /// it reads (<see cref="ValidatesPointReadsAtCommit"/>). Such a transaction has nothing else that orders
    /// it against a reader, and without the flag the older reader is refused at its commit instead.
    /// </summary>
    internal KeyValueFlags WriteFlags(KvTransaction tx, KeyValueFlags flags)
        => ValidatesPointReadsAtCommit(tx) ? flags | KeyValueFlags.YieldToOlderReaders : flags;

    internal bool ValidatesPointReadsAtCommit(KvTransaction tx)
        => !options.SerializableOptimisticPointLocks
            && IsSerializableReadWrite(tx)
            && tx.Locking == KeyValueTransactionLocking.Optimistic
            && tx.FoldReads;

    /// <summary>
    /// True when a write phase of <paramref name="tx"/> may take a row from the transaction's own earlier
    /// read by key (<see cref="KvTransaction.RememberPointRead"/>) and not read it again.
    ///
    /// <para>It holds for a transaction that proves its single-key reads at commit
    /// (<see cref="ValidatesPointReadsAtCommit"/>). Kahuna holds such a transaction to the row version
    /// of its first read of a key: a second read returns that version, or an abort when another
    /// transaction committed the key in between. The first read is in the read set the commit checks,
    /// and it is the base of a write of the key, which the commit checks too. So a write computed from
    /// the first read commits only when the row did not change, with or without the second read.</para>
    ///
    /// <para>A transaction that locks its reads, or reads at a statement timestamp, gets its guarantee
    /// from the order of the lock and the read, and must read again.</para>
    /// </summary>
    internal bool ReusesPointReadsForWrites(KvTransaction tx)
        => options.TransactionReadReuseEnabled && ValidatesPointReadsAtCommit(tx);

    /// <summary>
    /// The age half of the wait-die rule: true when <paramref name="tx"/> started before the
    /// transaction that holds the lock it was refused, so a wait from it points older to younger and
    /// cannot close a cycle. A transaction id is its start timestamp. An unknown holder (Zero) gives
    /// false, because no order can be proven. The other half, a requester that holds nothing, is
    /// <see cref="KvTransaction.HoldsNoLocksOrWrites"/>; range locks and key locks apply both.
    /// </summary>
    internal static bool RequesterIsOlder(KvTransaction tx, HLCTimestamp holder)
        => holder != HLCTimestamp.Zero && tx.TransactionId.CompareTo(holder) < 0;

    /// <summary>
    /// Returns <c>true</c> if <paramref name="tx"/> holds a singleton <b>Shared</b> point lock
    /// <c>[key, key]</c> for the given <paramref name="bucketPrefix"/>. Used by write paths
    /// to detect the read-then-write pattern and trigger the S→X upgrade.
    ///
    /// <para>The mode is part of the test on purpose: a key this transaction has already promoted
    /// to Exclusive (an earlier write in the same transaction) needs no second upgrade, and asking
    /// for one only spends a round trip re-asserting a lock it holds.</para>
    /// </summary>
    internal static bool HasSharedPointLock(KvTransaction tx, string bucketPrefix, string key)
        => tx.HasPointLock(bucketPrefix, key, RangeLockMode.Shared);

    // -----------------------------------------------------------------------
    // Range (prefix) locking — opt-in serializable scans
    // -----------------------------------------------------------------------

    /// <summary>
    /// Acquires a <b>shared</b> lock over the table's entire row range for <paramref name="tx"/>,
    /// giving a serializable, phantom-free view: a concurrent transaction cannot insert, update,
    /// or delete any row in this table until <paramref name="tx"/> commits or rolls back (the
    /// write-path fence blocks mutations into the locked range), while other read scans over the
    /// same range coexist. Call this <b>before</b> a cursor scan (<see cref="KvTableStore.ScanRows"/>)
    /// that must not observe concurrent mutations across page boundaries — the default scan path only
    /// guarantees a snapshot, not serializability. The lock is tracked on the transaction and
    /// released automatically on commit/rollback.
    ///
    /// Whether the lock is taken at all is decided by <see cref="ScanTakesPredicateLock"/>: only for a
    /// Serializable read-write transaction.
    /// </summary>
    internal Task AcquireRowRangeLockAsync(KvTransaction tx, bool exclusive = false, CancellationToken cancellationToken = default)
    {
        if (!ScanTakesPredicateLock(tx))
            return Task.CompletedTask;

        return AcquireRangeLockAsync(
            tx,
            keys.RowBucketPrefix,
            null,
            true,
            null,
            true,
            cancellationToken,
            exclusive ? RangeLockMode.Exclusive : RangeLockMode.Shared
        );
    }

    /// <summary>
    /// Takes an <b>unconditional exclusive</b> lock over this table's entire row key range for
    /// <paramref name="tx"/>, in every routing mode and at every isolation level.
    /// </summary>
    /// <remarks>
    /// <para>This is the write fence a contents swap needs, and it is deliberately not
    /// <see cref="AcquireRowRangeLockAsync"/>. That method is a scan helper: in hash routing it takes
    /// no lock at all unless the transaction is Serializable read-write, because an ordinary scan has
    /// no phantom to protect against. A truncate does — it is about to make every row in the range
    /// unreachable, so a writer that staged a row into the old key-space and commits afterwards would
    /// have its write acknowledged into storage nothing reads. Kahuna's durable range-lock write fence
    /// aborts exactly those writers, optimistic and pessimistic alike, and makes later ones wait.</para>
    ///
    /// <para>The lock is registered on the transaction, renewed by the coordinator for the session's
    /// lifetime, and released when the transaction finalizes. Hold it across the schema-log commit and
    /// the checkpoint: the cut timestamp is only a valid linearization point while it is held.</para>
    /// </remarks>
    internal Task AcquireExclusiveRowSpaceFenceAsync(KvTransaction tx, CancellationToken cancellationToken = default)
        => AcquireRangeLockAsync(
            tx,
            keys.RowBucketPrefix,
            null,
            true,
            null,
            true,
            cancellationToken,
            RangeLockMode.Exclusive
        );

    /// <summary>
    /// Locks an index's entire key range for <paramref name="tx"/> (serializable index
    /// scan / phantom protection over the index bucket). Used for full-index scans where no
    /// tighter bound is known. For bounded range scans use
    /// <see cref="AcquireBoundedIndexRangeLockAsync"/>.
    ///
    /// Pass <paramref name="exclusive"/> = true for UPDATE/DELETE locate scans: the Exclusive
    /// mode blocks concurrent Serializable+RW readers from acquiring a Shared lock on the same
    /// range, preventing them from observing a partial mutation during the write phase.
    ///
    /// Whether the lock is taken at all is decided by <see cref="ScanTakesPredicateLock"/>: only for a
    /// Serializable read-write transaction. In hash mode the lock covers the single partition that owns
    /// the index bucket.
    /// </summary>
    internal Task AcquireIndexRangeLockAsync(KvTransaction tx, string indexId, bool exclusive = false, CancellationToken cancellationToken = default)
    {
        if (!ScanTakesPredicateLock(tx))
            return Task.CompletedTask;

        return AcquireRangeLockAsync(
            tx,
            keys.BuildIndexBucketPrefix(indexId),
            null,
            true,
            null,
            true,
            cancellationToken,
            exclusive ? RangeLockMode.Exclusive : RangeLockMode.Shared
        );
    }

    /// <summary>
    /// Like <see cref="AcquireIndexRangeLockAsync"/> but locks only the sub-range
    /// <c>[fromBound, toBound]</c> instead of the whole bucket. This delivers the per-range
    /// concurrency win promised by key-range sharding: two transactions scanning disjoint
    /// portions of the same index don't conflict. The bounds are encoded with
    /// <see cref="KeyEncoder"/> to match the stored key format. For non-unique indexes
    /// <see cref="KvStoreConstants.IndexKeySentinel"/> (U+FFFF) is appended so all rowId suffixes of
    /// the last value are included — see the constant's declaration for the invariant this relies on.
    ///
    /// Pass <paramref name="exclusive"/> = true for UPDATE/DELETE locate scans (same rationale
    /// as <see cref="AcquireIndexRangeLockAsync"/>).
    ///
    /// Fires under the same conditions as <see cref="AcquireIndexRangeLockAsync"/>.
    /// </summary>
    internal Task AcquireBoundedIndexRangeLockAsync(
        KvTransaction tx,
        string indexId,
        CompositeColumnValue? fromBound, bool fromInclusive,
        CompositeColumnValue? toBound,   bool toInclusive,
        bool unique,
        bool exclusive = false,
        CancellationToken cancellationToken = default,
        int keyColumnCount = 0)
    {
        if (!ScanTakesPredicateLock(tx))
            return Task.CompletedTask;

        string bucketPrefix = keys.BuildIndexBucketPrefix(indexId);
        string keyPrefix    = bucketPrefix + "/";

        OrderType[]? directions = keys.DirectionsOf(indexId);
        string? fromEncoded = fromBound is not null ? KeyEncoder.Encode(fromBound, directions) : null;
        string? toEncoded   = toBound   is not null ? KeyEncoder.Encode(toBound, directions)   : null;

        // Non-unique stored key = {encodedValue}{rowId24}. The IndexKeySentinel (U+FFFF) sorts after
        // every rowId suffix, so it is appended to push a bound past all of a value's row entries.
        //
        // Start bound: for an exclusive lower bound (fromInclusive=false, i.e. ">") the lock must
        // begin strictly after value V's rows. Without the sentinel, {encode(V)} exclusive still
        // covers {encode(V)+rowId} (those sort after {encode(V)}), wrongly locking value V and
        // overlapping a disjoint "<= V" lock. Appending the sentinel makes the bound clear V's rows.
        // For an inclusive lower bound (">=") value V is wanted, so no sentinel.
        //
        // A prefix bound (fewer components than the index has key columns) behaves like the
        // non-unique case even on a unique index: real keys carry the remaining columns' encodings
        // after the bound, so the sentinel is what makes the lock span the prefix's rows. Without
        // this a prefix scan on a unique index would lock a bare point while reading a whole range,
        // leaving the phantom inserts it is supposed to fence unfenced. keyColumnCount == 0 means
        // the caller did not say, so the bound is assumed full-width (previous behaviour).
        bool fromIsPrefixBound = keyColumnCount > 0 && fromBound is not null && fromBound.Values.Length < keyColumnCount;
        bool toIsPrefixBound   = keyColumnCount > 0 && toBound   is not null && toBound.Values.Length   < keyColumnCount;

        string? startKey = fromEncoded is not null
            ? ((unique && !fromIsPrefixBound) || fromInclusive ? keyPrefix + fromEncoded : keyPrefix + fromEncoded + KvStoreConstants.IndexKeySentinel)
            : null;

        // End bound: the sentinel is appended ONLY when toInclusive=true, to cover all rowId suffixes
        // of the last value. When toInclusive=false ("<") it must be omitted: appending it would
        // extend the exclusive bound from {encode(V)} to {encode(V)+U+FFFF}, which includes
        // {encode(V)} itself and any {encode(V)+rowId} entries, causing a false range-overlap with
        // the next disjoint lock whose fromBound is exactly {encode(V)}.
        string? endKey   = toEncoded is not null
            ? ((unique && !toIsPrefixBound) || !toInclusive ? keyPrefix + toEncoded : keyPrefix + toEncoded + KvStoreConstants.IndexKeySentinel)
            : null;

        return AcquireRangeLockAsync(
            tx,
            bucketPrefix,
            startKey,
            fromInclusive,
            endKey,
            toInclusive,
            cancellationToken,
            exclusive ? RangeLockMode.Exclusive : RangeLockMode.Shared
        );
    }

    /// <summary>
    /// Locks the entries of one index key: every stored entry equal to <paramref name="key"/> on the
    /// index's leading columns, and the place a new entry for that key would be inserted. It is the
    /// predicate lock of an equality probe of a non-unique index, the read an index nested-loop join
    /// runs once per outer key and a semi-join runs once per outer row: the bounded lock
    /// <c>[key, key]</c> of <see cref="AcquireBoundedIndexRangeLockAsync"/>, which for a non-unique
    /// index spans every row-id suffix of the value. A unique index probed with its whole key takes a
    /// point lock in <see cref="KvIndexAccessor.LookupUnique"/> instead. A unique index probed with
    /// its leading columns only takes this lock with <paramref name="unique"/> true: the key is then
    /// shorter than <paramref name="keyColumnCount"/>, and the lock spans every entry that starts with it.
    ///
    /// <para><b>Escalation:</b> a join probes a page of outer keys at a time and a semi-join one key
    /// per outer row, so a large outer side would take one lock per distinct key. Once the transaction
    /// holds <see cref="CamusDBOptions.LockEscalationThreshold"/> locks on the index bucket, a single
    /// whole-bucket Shared lock is taken instead and every later key is covered by it, exactly as
    /// <see cref="AcquireSharedPointLockAsync"/> escalates per-key point locks. A key whose lock the
    /// transaction already holds costs nothing (see <see cref="AcquireRangeLockAsync"/>).</para>
    ///
    /// <para>Fires under the same conditions as <see cref="AcquireIndexRangeLockAsync"/>: only a
    /// Serializable read-write transaction takes it.</para>
    /// </summary>
    internal Task AcquireIndexEqualityLockAsync(
        KvTransaction tx,
        string indexId,
        CompositeColumnValue key,
        bool unique,
        int keyColumnCount,
        CancellationToken cancellationToken)
    {
        if (!ScanTakesPredicateLock(tx))
            return Task.CompletedTask;

        string bucketPrefix = keys.BuildIndexBucketPrefix(indexId);

        if (tx.HasWholeBucketLock(bucketPrefix))
            return Task.CompletedTask;

        if (tx.CountRangeLocksForBucket(bucketPrefix) >= options.LockEscalationThreshold)
            return AcquireRangeLockAsync(tx, bucketPrefix, null, true, null, true, cancellationToken);

        return AcquireBoundedIndexRangeLockAsync(
            tx, indexId,
            key, true, key, true,
            unique, exclusive: false,
            cancellationToken, keyColumnCount);
    }

    /// <summary>
    /// Decides the lock granularity of an IN-list scan that seeks one range for each of
    /// <paramref name="valueCount"/> values. True means each value takes its own bounded lock, so
    /// the scan fences only the values it reads and a write to a key between two list values does
    /// not conflict. False means the caller takes one lock over the span from the smallest to the
    /// largest value instead (or no lock at all, when the transaction takes no predicate lock).
    ///
    /// <para>The per-value form is bounded by <see cref="CamusDBOptions.LockEscalationThreshold"/>,
    /// counted with the range locks the transaction already holds on the index: each lock is one
    /// acquire and one entry the coordinator renews. A longer list falls back to the span lock,
    /// which is one lock of any size and still narrower than the whole index. A transaction that
    /// holds the whole-bucket lock needs no more locks, so it also reports false; the span acquire
    /// is then covered and costs nothing.</para>
    /// </summary>
    internal bool InListLocksEachValue(KvTransaction tx, string indexId, int valueCount)
    {
        if (!ScanTakesPredicateLock(tx))
            return false;

        string bucketPrefix = keys.BuildIndexBucketPrefix(indexId);

        if (tx.HasWholeBucketLock(bucketPrefix))
            return false;

        return (long)tx.CountRangeLocksForBucket(bucketPrefix) + valueCount <= options.LockEscalationThreshold;
    }

    /// <summary>
    /// Core range-lock implementation used by both the whole-bucket and bounded variants.
    /// Acquires a range lock of the given <paramref name="mode"/> (default <c>Shared</c>),
    /// retrying on <c>MustRetry</c>; tracks the acquired lock on the transaction for release
    /// at commit/rollback.
    ///
    /// <para><b>Shared</b> — the correct mode for read scans (SELECT). Two transactions scanning
    /// overlapping ranges coexist (S∩S), while Kahuna's write-path fence rejects phantom mutations
    /// from other transactions into the locked range.</para>
    ///
    /// <para><b>Exclusive</b> — used when a Serializable+RW txn promotes a shared singleton
    /// lock it already holds on a key it is about to write. Kahuna promotes the existing Shared
    /// entry to Exclusive in-place if no other transaction holds a conflicting overlapping lock;
    /// if one does, <c>AlreadyLocked</c> is returned and the caller receives a
    /// <see cref="CamusDBErrorCodes.TransactionConflict"/> exception.</para>
    ///
    /// <para><b><paramref name="noWait"/></b> — the lock belongs to a row or an index entry that a
    /// <c>SELECT … FOR UPDATE NOWAIT</c> reads. A held lock then fails at once with
    /// <see cref="CamusDBErrorCodes.LockNotAvailable"/>, in either mode and whatever the ages. The
    /// transient answers are waited out as always: a holder that has decided its commit and only
    /// settles is not a held lock.</para>
    /// </summary>
    private async Task AcquireRangeLockAsync(
        KvTransaction tx,
        string bucketPrefix,
        string? startKey, bool startInclusive,
        string? endKey,   bool endInclusive,
        CancellationToken cancellationToken,
        RangeLockMode mode = RangeLockMode.Shared,
        bool noWait = false)
    {
        ArgumentNullException.ThrowIfNull(tx);

        // Start the deferred Kahuna session (if not yet started) before any lock attempt.
        // For zero-snapshot and eager-start transactions this is a no-op.
        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        // A range lock needs a real transaction identity to own and later release it. The
        // Zero-snapshot read-only fast path (point reads, and all reads in single-partition mode)
        // has no such identity, so it cannot take a range lock — skip. The autocommit SELECT is
        // always this shape, in every routing mode.
        if (tx.TransactionId == HLCTimestamp.Zero)
            return;

        // Enforce the serializable transaction lifetime deadline. Only Serializable+RW
        // transactions acquire range locks whose expiry would silently break isolation;
        // other transactions take range locks only as write fences (a truncate's row-space fence, a
        // foreign-key rendezvous lock) and have no serializability to protect, so they are exempt
        // (consistent with the CommitAsync gate).
        if (IsSerializableReadWrite(tx) && tx.IsExpired(options.MaxSerializableTransactionLifetimeMs))
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionLifetimeExceeded,
                $"Serializable transaction {tx.UniqueId} exceeded the maximum lifetime " +
                $"({options.MaxSerializableTransactionLifetimeMs} ms); roll back and retry from BeginAsync");

        // A Shared lock the transaction already holds, or that a whole-bucket lock of its own already
        // covers, needs no second acquire: every range lock is held to commit under strict two-phase
        // locking and renewed by the coordinator, so re-asserting it only spends a round trip. A read
        // path that runs once per outer row (a semi-join probe, a correlated scan) relies on this to
        // lock its table once. The lifetime check above still runs, so an over-deadline transaction
        // is refused on its next acquire whether or not it holds the lock. An Exclusive request is
        // never skipped: it may be the S→X promotion of these same bounds.
        if (mode == RangeLockMode.Shared
            && (tx.HasWholeBucketLock(bucketPrefix) || tx.HasRangeLock(bucketPrefix, startKey, startInclusive, endKey, endInclusive)))
            return;

        long deadline = retry.LockWaitDeadlineTicks();
        long replicationDeadline = retry.ReplicationWaitDeadlineTicks();
        int retries = 0;

        // Register the range-lock acquisition with the coordinator so it folds into the session working
        // set. This is what lets the coordinator renew the lock's TTL for the life of the transaction
        // (retiring the client-side heartbeat) and release it on finalize. A range lock always has a real
        // transaction identity (checked above), so the coordinator key is always present here.
        //
        // The operation id is bound to this exact range-lock declaration. It is RETAINED across transient
        // MustRetry/WaitingForReplication retries, so if a completion ack was lost the coordinator replays
        // the effect under the same id instead of stranding the original registration and double-folding
        // the lock. A confirmed AlreadyLocked denial is a definite negative observation, so a wait-then-
        // retry after one starts a fresh attempt id (a genuinely new acquire attempt).
        TransactionOperationId rangeLockOperationId = TransactionOperationId.NewRandom();

        while (true)
        {
            // A forward refused by the dead partition leader is the same transient as a MustRetry answer:
            // waited out below under the same id, surfaced past the deadline as MustRetry.
            (KeyValueResponseType type, HLCTimestamp holder) = await KahunaRetryPolicy.InvokeOrTransient(
                () => kahuna.LocateAndTryAcquireRangeLock(
                    tx.TransactionId, bucketPrefix,
                    startKey, startInclusive, endKey, endInclusive,
                    RangeLockExpiresMs, KeyValueDurability.Persistent, mode, cancellationToken,
                    tx.CoordinatorKey, rangeLockOperationId),
                (KeyValueResponseType.MustRetry, HLCTimestamp.Zero),
                cancellationToken).ConfigureAwait(false);

            if (type == KeyValueResponseType.Locked)
            {
                tx.TrackRangeLock(
                    bucketPrefix,
                    startKey,
                    startInclusive,
                    endKey,
                    endInclusive,
                    KeyValueDurability.Persistent,
                    mode
                );

                if (options.LockTracingEnabled && logger.IsEnabled(LogLevel.Debug))
                {
                    string modeStr = mode.ToString();
                    Log.LogRangeLockAcquired(logger, modeStr, bucketPrefix,
                        startKey ?? "-∞", startInclusive, endKey ?? "+∞", endInclusive, tx.UniqueId);
                }
                return;
            }

            // Transient: a routing flip answers MustRetry and is waited out on the lock-wait deadline; a
            // covered key still settling a committed predecessor answers WaitingForReplication and is
            // waited out on the longer replication-wait deadline, because no transaction holds it.
            if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
            {
                bool replicationWait = type == KeyValueResponseType.WaitingForReplication;
                if (Stopwatch.GetTimestamp() >= (replicationWait ? replicationDeadline : deadline))
                {
                    string operation = $"{mode} range-lock acquisition on {messages.DescribeBucket(bucketPrefix)} over " +
                                       KvConflictMessageBuilder.DescribeBounds(bucketPrefix, startKey, startInclusive, endKey, endInclusive);
                    throw new CamusDBException(
                        CamusDBErrorCodes.TransactionMustRetry,
                        replicationWait ? messages.ReplicationWaitDeadlineMessage(tx, operation) : messages.LockWaitDeadlineMessage(tx, operation));
                }
                ServerDiagnostics.AddKvRetryWait("rangelock_transient");
                await Task.Delay(KahunaRetryPolicy.RetryDelayMs(retries++), cancellationToken).ConfigureAwait(false);
                continue;
            }

            // Aborted: the coordinator refused to register the acquire because this transaction's session is
            // already closed (reaped or finalized) or has spent its operation budget. No retry under this
            // transaction can succeed, so this is not waited out like MustRetry; it is retryable from
            // BeginAsync, which is how the exclusive key-lock path treats the same answer. Reporting it as an
            // internal error made the client give up on an ordinary replayable transaction.
            if (type == KeyValueResponseType.Aborted)
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionMustRetry,
                    $"{mode} range-lock acquisition on {messages.DescribeBucket(bucketPrefix)} of table '{keys.DisplayTableName}' " +
                    "was aborted by Kahuna (the transaction's session " +
                    "is closed or out of operation budget) — retry the operation from BeginAsync");

            // AlreadyLocked is a serialization conflict with a foreign holder: for Shared, another txn
            // holds an overlapping Exclusive lock or a live write intent on a covered key; for Exclusive,
            // another txn holds an overlapping Shared or Exclusive lock (including the S→X upgrade case)
            // or such an intent.
            //
            // Resolve it by deadlock-avoidance ordering on the holder's start timestamp (its
            // transaction id, returned alongside the denial). An OLDER requester (smaller HLC) WAITS
            // for the younger holder to release; a YOUNGER requester ABORTS immediately and is replayed
            // from BeginAsync. Waits therefore only ever point older→younger, so no wait cycle can form
            // and two transactions contending in reverse order can never both abort — the older wins
            // deterministically. With no holder reported (Zero), no ordering is possible, so fall back
            // to immediate abort.
            //
            // A requester that holds nothing yet is the exception: a wait cycle needs every waiter to
            // also be a holder someone else waits on, and a transaction with no range lock and no
            // staged write is nobody's holder. It may wait out its deadline whatever its age. This is
            // what lets a fresh scan, or a DDL fence transaction such as TRUNCATE, ride out a short
            // in-flight writer instead of failing on its first lock.
            if (type == KeyValueResponseType.AlreadyLocked)
            {
                if (noWait)
                    throw new CamusDBException(
                        CamusDBErrorCodes.LockNotAvailable,
                        messages.NoWaitRangeLockMessage(tx, mode, bucketPrefix, startKey, startInclusive, endKey, endInclusive));

                bool requesterIsOlder = RequesterIsOlder(tx, holder);
                bool mayWait = requesterIsOlder || tx.HoldsNoLocksOrWrites;
                if (mayWait && Stopwatch.GetTimestamp() < deadline)
                {
                    ServerDiagnostics.AddKvRetryWait(requesterIsOlder ? "rangelock_holder_wait" : "rangelock_empty_requester_wait");
                    await Task.Delay(KahunaRetryPolicy.RetryDelayMs(retries++), cancellationToken).ConfigureAwait(false);
                    // A confirmed denial ends this observation; the wait-then-retry is a fresh acquire
                    // attempt, so mint a new id rather than replay the denied one.
                    rangeLockOperationId = TransactionOperationId.NewRandom();
                    continue; // wait for the younger holder to finish
                }

                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionConflict,
                    messages.HeldRangeLockMessage(tx, mode, bucketPrefix, startKey, startInclusive, endKey, endInclusive, waited: mayWait));
            }

            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Failed to acquire {mode} range lock on '{bucketPrefix}': {type}");
        }
    }

    /// <summary>
    /// Acquires a shared (S) range lock whose start and end are both the same <paramref name="key"/>,
    /// effectively locking exactly one point. Used by read paths in Serializable read-write
    /// transactions to implement strict 2PL: the lock is held until commit/rollback, preventing
    /// a concurrent writer from committing a mutation to that key while this transaction is live.
    ///
    /// Two transactions acquiring shared point locks on the same key coexist (S∩S compatible).
    /// Conflict is detected at the writer's prepare/commit time via Kahuna's range-lock fence.
    ///
    /// <para><b>Escalation:</b> once the per-bucket point-lock count reaches
    /// <see cref="CamusDBOptions.LockEscalationThreshold"/>, a single whole-bucket Shared lock
    /// (<c>[null,null)</c>) is acquired instead. All subsequent reads on the same bucket skip the
    /// per-point RPC — the whole-bucket lock already covers them. Old per-point entries are kept in
    /// tracking and released at commit.</para>
    ///
    /// <para><b>Already covered:</b> a transaction that reads the same key more than once (a very
    /// common shape — read a row, re-read it later in the same statement or transaction) needs no
    /// second acquire. The first one is held to commit under strict two-phase locking, so every
    /// later read is already protected and re-asserting it only spends a round trip. An Exclusive
    /// singleton counts as covering too, since it is strictly stronger than the Shared lock wanted
    /// here.</para>
    ///
    /// <para><b><paramref name="noWait"/></b> makes a held lock fail at once (see
    /// <see cref="AcquireRangeLockAsync"/>), the escalated whole-bucket lock included.</para>
    /// </summary>
    internal Task AcquireSharedPointLockAsync(
        KvTransaction tx,
        string bucketPrefix,
        string key,
        CancellationToken cancellationToken,
        bool noWait = false)
    {
        if (ValidatesPointReadsAtCommit(tx))
            return Task.CompletedTask;

        // Whole-bucket lock already covers this point — no new RPC needed.
        if (tx.HasWholeBucketLock(bucketPrefix))
            return Task.CompletedTask;

        // Already holding this exact point (Shared, or Exclusive after a write) — likewise covered.
        if (tx.HasPointLock(bucketPrefix, key))
            return Task.CompletedTask;

        // Past the threshold: promote to a single whole-bucket Shared lock.
        // Old per-point entries remain tracked and are released at commit/rollback.
        if (tx.CountPointLocksForBucket(bucketPrefix) >= options.LockEscalationThreshold)
            return AcquireRangeLockAsync(
                tx,
                bucketPrefix,
                null,
                true,
                null,
                true,
                cancellationToken,
                noWait: noWait
            );

        return AcquireRangeLockAsync(
            tx,
            bucketPrefix,
            key,
            true,
            key,
            true,
            cancellationToken,
            noWait: noWait
        );
    }

    /// <summary>
    /// The batch form of <see cref="AcquireSharedPointLockAsync"/>: takes the shared point lock on each
    /// of <paramref name="lockKeys"/>, the keys one page of a read is about to fetch. A read that
    /// found its rows through an index calls it once for each page.
    ///
    /// <para><b>One escalation decision for the page.</b> A key the transaction already holds costs
    /// nothing, and repeats are dropped. If the locks the transaction holds on the bucket plus the
    /// new ones stay at or below <see cref="CamusDBOptions.LockEscalationThreshold"/>, each new key
    /// gets its own lock. If not, one whole-bucket Shared lock is taken and none of the page's keys
    /// gets a lock of its own. So the transaction never holds more point locks on a bucket than the
    /// threshold, and a page that crosses it does not spend acquires on locks the whole-bucket lock
    /// then makes redundant.</para>
    ///
    /// <para><b>Concurrent on purpose.</b> Each acquire is one round trip to the leader of the
    /// partition that owns the bucket, and Kahuna has no call that takes several range locks. One
    /// after another, a page of rows costs one round trip for each row, and that cost is what made a
    /// low escalation threshold look necessary. At most
    /// <see cref="KvStoreConstants.PointLockConcurrency"/> acquires are in flight. The concurrent
    /// acquires are safe for the reason given at <see cref="AcquireForeignKeyLocksAsync"/>: the
    /// lock tracking and the session start of the transaction are synchronized. The first failure
    /// cancels the rest and propagates, and the locks already granted stay tracked and are released
    /// with the transaction.</para>
    ///
    /// <para>Unlike <see cref="AcquireForeignKeyLocksAsync"/>, a transaction with no identity is
    /// skipped without an error, as <see cref="AcquireRangeLockAsync"/> skips it: the caller gates on
    /// <see cref="IsSerializableReadWrite"/>, and such a transaction always has an identity.</para>
    ///
    /// <para><paramref name="noWait"/> has the meaning it has in <see cref="AcquireSharedPointLockAsync"/>.</para>
    /// </summary>
    internal async Task AcquireSharedPointLocksAsync(
        KvTransaction tx,
        string bucketPrefix,
        IReadOnlyList<string> lockKeys,
        CancellationToken cancellationToken,
        bool noWait = false)
    {
        if (lockKeys.Count == 0 || tx.HasWholeBucketLock(bucketPrefix) || ValidatesPointReadsAtCommit(tx))
            return;

        if (lockKeys.Count == 1)
        {
            await AcquireSharedPointLockAsync(tx, bucketPrefix, lockKeys[0], cancellationToken, noWait).ConfigureAwait(false);
            return;
        }

        List<string>? pending = null;
        HashSet<string> seen = new(lockKeys.Count, StringComparer.Ordinal);

        for (int i = 0; i < lockKeys.Count; i++)
        {
            string key = lockKeys[i];

            if (seen.Add(key) && !tx.HasPointLock(bucketPrefix, key))
                (pending ??= new(lockKeys.Count - i)).Add(key);
        }

        if (pending is null)
            return;

        if ((long)tx.CountPointLocksForBucket(bucketPrefix) + pending.Count > options.LockEscalationThreshold)
        {
            await AcquireRangeLockAsync(tx, bucketPrefix, null, true, null, true, cancellationToken, noWait: noWait).ConfigureAwait(false);
            return;
        }

        if (pending.Count == 1)
        {
            await AcquireRangeLockAsync(tx, bucketPrefix, pending[0], true, pending[0], true, cancellationToken, noWait: noWait).ConfigureAwait(false);
            return;
        }

        await Parallel.ForEachAsync(
            pending,
            new ParallelOptions { MaxDegreeOfParallelism = KvStoreConstants.PointLockConcurrency, CancellationToken = cancellationToken },
            (key, ct) => new ValueTask(AcquireRangeLockAsync(tx, bucketPrefix, key, true, key, true, ct, noWait: noWait))
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// True when a statement of <paramref name="tx"/> that writes the rows of <paramref name="bucketPrefix"/>
    /// takes the exclusive point lock of a row before it reads the row. It holds for a Serializable read-write
    /// transaction that locks its reads. A transaction that holds a lock on the whole bucket needs no lock per
    /// row, and one that proves its reads at commit (<see cref="ValidatesPointReadsAtCommit"/>) takes none.
    /// </summary>
    internal bool LocksRowsBeforeWriteRead(KvTransaction tx, string bucketPrefix)
        => IsSerializableReadWrite(tx) && !ValidatesPointReadsAtCommit(tx) && !tx.HasWholeBucketLock(bucketPrefix);

    /// <summary>
    /// Takes the exclusive point lock on one row that an UPDATE or a DELETE reads and then writes. The caller
    /// asks <see cref="LocksRowsBeforeWriteRead"/> first.
    ///
    /// <para><b>Why the lock is exclusive from the start.</b> Shared locks are compatible, so two statements
    /// could both read the row and then each block the upgrade of the other: the younger transaction fails
    /// although it could have waited. The shared lock also makes the transaction a holder, and a younger holder
    /// may not wait (see <see cref="KvTransaction.HoldsNoLocksOrWrites"/>). With the exclusive lock as its first
    /// lock, a statement waits for the holder of the row whatever the age of the two transactions.</para>
    ///
    /// <para><b>Escalation stays with the read.</b> When one more point lock would pass
    /// <see cref="CamusDBOptions.LockEscalationThreshold"/>, this method takes nothing, and the locked read that
    /// follows takes the lock on the whole bucket (<see cref="AcquireSharedPointLockAsync"/>).</para>
    /// </summary>
    internal Task AcquireExclusiveRowLockAsync(KvTransaction tx, string bucketPrefix, string rowKey, CancellationToken cancellationToken)
    {
        if (tx.HasPointLock(bucketPrefix, rowKey, RangeLockMode.Exclusive))
            return Task.CompletedTask;

        if (!tx.HasPointLock(bucketPrefix, rowKey) && tx.CountPointLocksForBucket(bucketPrefix) >= options.LockEscalationThreshold)
            return Task.CompletedTask;

        return AcquireRangeLockAsync(tx, bucketPrefix, rowKey, true, rowKey, true, cancellationToken, RangeLockMode.Exclusive);
    }

    /// <summary>
    /// The batch form of <see cref="AcquireExclusiveRowLockAsync"/>, for the rows of one write phase. It decides
    /// escalation once for the batch, as <see cref="AcquireSharedPointLocksAsync"/> does, and then takes the
    /// locks with the same bounded concurrency. The write that follows has no shared lock to upgrade, and an
    /// upgrade costs one more round trip for each row.
    /// </summary>
    internal async Task AcquireExclusiveRowLocksAsync(KvTransaction tx, string bucketPrefix, IReadOnlyList<string> rowKeys, CancellationToken cancellationToken)
    {
        List<string> pending = new(rowKeys.Count);
        HashSet<string> seen = new(rowKeys.Count, StringComparer.Ordinal);
        int added = 0;

        for (int i = 0; i < rowKeys.Count; i++)
        {
            string key = rowKeys[i];

            if (!seen.Add(key) || tx.HasPointLock(bucketPrefix, key, RangeLockMode.Exclusive))
                continue;

            pending.Add(key);

            // An upgrade replaces the shared entry, so it does not add to the count.
            if (!tx.HasPointLock(bucketPrefix, key))
                added++;
        }

        if (added > 0 && (long)tx.CountPointLocksForBucket(bucketPrefix) + added > options.LockEscalationThreshold)
            return;

        if (pending.Count == 0)
            return;

        await Parallel.ForEachAsync(
            pending,
            new ParallelOptions { MaxDegreeOfParallelism = KvStoreConstants.PointLockConcurrency, CancellationToken = cancellationToken },
            (key, ct) => new ValueTask(AcquireRangeLockAsync(tx, bucketPrefix, key, true, key, true, ct, RangeLockMode.Exclusive))
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Takes the foreign-key rendezvous lock — a shared point lock — on each key of a parent's
    /// referenced unique index. A child writer holds it until commit, so a parent writer that deletes
    /// or re-keys the entry is fenced until the child finishes, and a child that arrives while a parent
    /// write is pending is refused (wait-die) until that write finishes. This is the whole of the
    /// concurrency protection a foreign key needs; see the foreign-key design notes in
    /// <c>docs/foreign-keys.md</c>.
    ///
    /// <para><b>Every isolation level, both locking modes.</b> Unlike
    /// <see cref="AcquireSharedPointLockAsync"/>, this lock is not gated on Serializable read-write. A
    /// Read Committed child that skipped it could commit a row whose parent a concurrent DELETE removes
    /// in the same instant, and an optimistic one could too: its read set validates the parent key it
    /// read, but not the parent-side probe, which found nothing to validate.</para>
    ///
    /// <para><b>Optimistic children can lose.</b> A parent writer that meets the lock holds the key's
    /// exclusive lock while it waits, so an optimistic child's read of the key no longer validates at
    /// commit and the child aborts with <see cref="CamusDBErrorCodes.TransactionConflict"/>. That is the
    /// safe outcome — the parent's write proceeds only after the child is gone — and it is the ordinary
    /// optimistic trade: conflicts surface at commit.</para>
    ///
    /// <para><b>Never escalated.</b> A whole-bucket shared lock on the parent's index would block every
    /// new parent INSERT until this transaction commits. Escalation exists to bound the number of locks
    /// a transaction holds, and this one is bounded already: at most one per child row written, and
    /// <c>MaxMutationsPerTransaction</c> bounds those.</para>
    ///
    /// <para><b>Batched on purpose.</b> A key the transaction already holds (Shared, or Exclusive
    /// because it wrote the parent itself) costs nothing, and repeats are dropped. The whole-bucket check
    /// walks every lock the transaction holds, so it runs once per call, not once per key. The rest are
    /// acquired with at most <see cref="KvStoreConstants.ForeignKeyLockConcurrency"/> in flight: each is
    /// one round trip to the parent partition's leader, and Kahuna has no batched shared-lock call. The
    /// concurrent acquires are safe because the transaction's lock tracking and session start are
    /// synchronized; the first failure cancels the rest and propagates, and locks already granted are
    /// released with the transaction.</para>
    ///
    /// <para>The transaction must have an identity. A lock without one cannot be released, and
    /// <see cref="AcquireRangeLockAsync"/> would skip it without a trace, so its absence is an error
    /// here rather than a silent gap in the protection.</para>
    /// </summary>
    internal async Task AcquireForeignKeyLocksAsync(
        KvTransaction tx,
        string bucketPrefix,
        IReadOnlyList<string> lockKeys,
        CancellationToken cancellationToken)
    {
        if (lockKeys.Count == 0)
            return;

        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        if (tx.TransactionId == HLCTimestamp.Zero)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "A foreign-key check needs a read-write transaction with an identity to hold its locks");

        if (tx.HasWholeBucketLock(bucketPrefix))
        {
            ServerDiagnostics.AddForeignKeyOperation(ServerDiagnostics.ForeignKeyOperation.LockCovered, lockKeys.Count);
            return;
        }

        List<string>? pending = null;
        HashSet<string> seen = new(lockKeys.Count, StringComparer.Ordinal);
        int covered = 0;

        foreach (string key in lockKeys)
        {
            if (!seen.Add(key))
                continue;

            if (tx.HasPointLock(bucketPrefix, key))
            {
                covered++;
                continue;
            }

            (pending ??= new(lockKeys.Count)).Add(key);
        }

        if (covered > 0)
            ServerDiagnostics.AddForeignKeyOperation(ServerDiagnostics.ForeignKeyOperation.LockCovered, covered);

        if (pending is null)
            return;

        ServerDiagnostics.AddForeignKeyOperation(ServerDiagnostics.ForeignKeyOperation.LockAcquired, pending.Count);

        if (pending.Count == 1)
        {
            await AcquireRangeLockAsync(tx, bucketPrefix, pending[0], true, pending[0], true, cancellationToken).ConfigureAwait(false);
            return;
        }

        await Parallel.ForEachAsync(
            pending,
            new ParallelOptions { MaxDegreeOfParallelism = KvStoreConstants.ForeignKeyLockConcurrency, CancellationToken = cancellationToken },
            (key, ct) => new ValueTask(AcquireRangeLockAsync(tx, bucketPrefix, key, true, key, true, ct))
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// The parent side of the rendezvous for an <b>optimistic</b> writer: takes an exclusive point lock
    /// on each referenced key that the statement deleted or re-keyed, before the statement probes the
    /// child index.
    ///
    /// <para><b>Why an optimistic parent needs it.</b> A pessimistic writer takes the key's exclusive
    /// lock before it writes, and that write intent is what refuses a child's shared lock. An optimistic
    /// writer takes no lock: Kahuna only stages its delete as an MVCC entry, which a shared range-lock
    /// request does not check. Without this lock a child could lock and read the key as present while
    /// the delete is pending, commit, and leave an orphan when the parent commits.</para>
    ///
    /// <para><b>Why it closes both orderings.</b> Range locks conflict by mode in both directions. A
    /// child that already holds the shared lock makes this request wait (wait-die) until the child ends,
    /// and the probe that follows then sees the child's committed row. A child that arrives later is
    /// refused until this transaction ends, and then reads the key as gone.</para>
    ///
    /// <para>A key this transaction already holds exclusively is skipped. The acquires run with at most
    /// <see cref="KvStoreConstants.ForeignKeyLockConcurrency"/> in flight, as for the shared lock.</para>
    /// </summary>
    internal Task AcquireForeignKeyExclusiveLocksAsync(
        KvTransaction tx,
        string bucketPrefix,
        IReadOnlyList<string> lockKeys,
        CancellationToken cancellationToken) =>
        AcquireExclusivePointLocksAsync(tx, bucketPrefix, lockKeys, foreignKeyCheck: true, cancellationToken);

    /// <summary>
    /// The arbiter fence of <c>INSERT … ON CONFLICT</c>: an exclusive point lock on each unique-index
    /// entry the statement is about to probe and then may write. The same lock as
    /// <see cref="AcquireForeignKeyExclusiveLocksAsync"/>, for the same reason — in optimistic mode the
    /// write path takes no lock of its own, and a range lock is what Kahuna's write path checks — but
    /// it is not counted as a foreign-key operation.
    /// </summary>
    internal Task AcquireUniqueKeyExclusiveLocksAsync(
        KvTransaction tx,
        string bucketPrefix,
        IReadOnlyList<string> lockKeys,
        CancellationToken cancellationToken) =>
        AcquireExclusivePointLocksAsync(tx, bucketPrefix, lockKeys, foreignKeyCheck: false, cancellationToken);

    private async Task AcquireExclusivePointLocksAsync(
        KvTransaction tx,
        string bucketPrefix,
        IReadOnlyList<string> lockKeys,
        bool foreignKeyCheck,
        CancellationToken cancellationToken)
    {
        if (lockKeys.Count == 0)
            return;

        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        if (tx.TransactionId == HLCTimestamp.Zero)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                foreignKeyCheck
                    ? "A foreign-key check needs a read-write transaction with an identity to hold its locks"
                    : "An exclusive unique-key lock needs a read-write transaction with an identity to hold it");

        List<string>? pending = null;
        HashSet<string> seen = new(lockKeys.Count, StringComparer.Ordinal);

        foreach (string key in lockKeys)
        {
            if (!seen.Add(key) || tx.HasPointLock(bucketPrefix, key, RangeLockMode.Exclusive))
                continue;

            (pending ??= new(lockKeys.Count)).Add(key);
        }

        if (pending is null)
            return;

        if (foreignKeyCheck)
            ServerDiagnostics.AddForeignKeyOperation(ServerDiagnostics.ForeignKeyOperation.ParentLock, pending.Count);

        if (pending.Count == 1)
        {
            await AcquireRangeLockAsync(tx, bucketPrefix, pending[0], true, pending[0], true, cancellationToken, RangeLockMode.Exclusive).ConfigureAwait(false);
            return;
        }

        await Parallel.ForEachAsync(
            pending,
            new ParallelOptions { MaxDegreeOfParallelism = KvStoreConstants.ForeignKeyLockConcurrency, CancellationToken = cancellationToken },
            (key, ct) => new ValueTask(AcquireRangeLockAsync(tx, bucketPrefix, key, true, key, true, ct, RangeLockMode.Exclusive))
        ).ConfigureAwait(false);
    }

    /// <summary>
    /// Upgrades a shared singleton range lock on <paramref name="key"/> to exclusive in-place.
    /// Called by write paths in Serializable read-write transactions when the same transaction
    /// already holds a shared point lock on the key it is about to write.
    ///
    /// After the upgrade no other transaction can acquire a new shared or exclusive range lock on
    /// this key until the upgrading transaction commits or rolls back. Kahuna validates the upgrade
    /// by checking that no other transaction holds a conflicting overlapping lock; if one does,
    /// <c>AlreadyLocked</c> is returned and a <see cref="CamusDBErrorCodes.TransactionConflict"/>
    /// exception is raised. With <paramref name="noWait"/> the exception is
    /// <see cref="CamusDBErrorCodes.LockNotAvailable"/> and is raised at once, also when the other
    /// transaction has only read the key.
    /// </summary>
    internal Task UpgradeToExclusivePointLockAsync(
        KvTransaction tx,
        string bucketPrefix,
        string key,
        CancellationToken cancellationToken,
        bool noWait = false)
        => ValidatesPointReadsAtCommit(tx)
            ? Task.CompletedTask
            : AcquireRangeLockAsync(tx, bucketPrefix, key, true, key, true, cancellationToken, RangeLockMode.Exclusive, noWait);

    /// <summary>
    /// Takes the per-key exclusive write lock that drives the 2PC commit path for a single-key
    /// mutation. This is a different Kahuna mechanism from the range lock above and each is
    /// load-bearing for a different invariant: the write intent this sets is what the commit
    /// finalizes, while an exclusive range lock is what excludes concurrent readers and phantoms.
    ///
    /// <para>Optimistic transactions take no explicit exclusive write lock — the write's implicit
    /// point lock plus commit-time validation replace it. That skip applies to the write lock only:
    /// under Serializable the read/scan predicate locks still apply (see the class summary).</para>
    ///
    /// <para><b>A held key waits under wait-die.</b> When another transaction holds the key, Kahuna
    /// answers <c>AlreadyLocked</c> at once and names the holder. The requester polls with back-off
    /// until <see cref="CamusDBOptions.LockWaitDeadlineMs"/> when it is older than the holder
    /// (<see cref="RequesterIsOlder"/>) or holds nothing (<see cref="KvTransaction.HoldsNoLocksOrWrites"/>),
    /// the rule the range locks above apply. A younger requester that holds something fails at once.
    /// Both failures are the retryable <see cref="CamusDBErrorCodes.TransactionConflict"/>. Each attempt
    /// after a denial registers under a fresh operation id: the denied attempt is finished and recorded
    /// no lock, and its id would only replay the denial (see <see cref="Catalogs.Meta.CatalogKeyLock"/>).</para>
    /// </summary>
    internal async Task AcquireExclusiveKeyLockAsync(KvTransaction tx, string key, CancellationToken cancellationToken)
    {
        // Start the deferred Kahuna session before the optimistic/pessimistic branch so the
        // session is open for the write that follows even when optimistic skips the lock.
        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        if (tx.Locking == KeyValueTransactionLocking.Optimistic)
            return;

        long deadline = retry.LockWaitDeadlineTicks();
        int waits = 0;

        while (true)
        {
            // RetryOnMustRetryRegistered mints a new operation id on every call, which is what an attempt
            // after a denial needs; it keeps that id across its own transient retries.
            (KeyValueResponseType lockType, _, _, HLCTimestamp holder) = await retry.RetryOnMustRetryRegistered(tx, "exclusive lock acquisition", key,
                (coordinatorKey, operationId) => kahuna.LocateAndTryAcquireExclusiveLock(tx.TransactionId, key, 0, KeyValueDurability.Persistent, cancellationToken, coordinatorKey: coordinatorKey, operationId: operationId),
                cancellationToken
            ).ConfigureAwait(false);

            if (lockType == KeyValueResponseType.Locked)
            {
                tx.MarkHoldsKeyLocks();

                if (options.LockTracingEnabled)
                    Log.LogPointLockAcquired(logger, key, tx.UniqueId);

                return;
            }

            if (lockType == KeyValueResponseType.AlreadyLocked)
            {
                bool requesterIsOlder = RequesterIsOlder(tx, holder);
                bool mayWait = requesterIsOlder || tx.HoldsNoLocksOrWrites;

                if (mayWait && Stopwatch.GetTimestamp() < deadline)
                {
                    ServerDiagnostics.AddKvRetryWait(requesterIsOlder ? "keylock_holder_wait" : "keylock_empty_requester_wait");
                    await Task.Delay(KahunaRetryPolicy.RetryDelayMs(waits++), cancellationToken).ConfigureAwait(false);
                    continue;
                }

                throw new CamusDBException(CamusDBErrorCodes.TransactionConflict, messages.HeldKeyLockMessage(tx, key, waited: mayWait));
            }

            // A range that lost quorum or changed leadership (e.g. under a partition) aborts the lock
            // acquisition; that is transient and retryable from BeginAsync, not corruption.
            if (lockType == KeyValueResponseType.Aborted)
                throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, $"Lock acquisition on {key} was aborted by Kahuna — retry the operation from BeginAsync");

            throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Failed to acquire lock on {key}: {lockType}");
        }
    }
}
