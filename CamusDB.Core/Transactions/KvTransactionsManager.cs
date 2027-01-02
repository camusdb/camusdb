/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Diagnostics;
using Kahuna;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using CamusDB.Core.Cache;
using CamusDB.Core.Config;
using CamusDB.Core.Storage;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.Diagnostics;

namespace CamusDB.Core.Transactions;

/// <summary>
/// Transaction lifecycle manager backed by Kahuna.
///
/// Replaces the legacy <c>TransactionsManager</c> (B+Tree + BufferPool based) with
/// a thin coordinator that delegates begin/commit/rollback to the embedded
/// <see cref="IKahuna"/> instance.
///
/// Concurrency model: <b>pessimistic locking</b>.
/// Each write first acquires an exclusive Kahuna lock on the key, then writes.
/// This gives standard read-committed isolation without client-side retry loops.
/// Optimistic (MVCC snapshot + CAS at commit) would reduce lock contention on
/// read-heavy workloads but requires conflict detection and retry; deferred to a
/// future phase once the basic executor is wired.
///
/// Usage pattern:
/// <code>
///   KvTransaction tx = await manager.BeginAsync(ct);
///   try {
///       await store.InsertRow(tx, id, data, ct);
///       await manager.CommitAsync(tx, ct);
///   } catch {
///       await manager.RollbackIfNotCompletedAsync(tx, ct);
///       throw;
///   }
/// </code>
/// </summary>
public sealed class KvTransactionsManager : IDisposable
{
    private readonly IKahuna kahuna;

    /// <summary>Configuration for the engine these transactions belong to; injected, never ambient.</summary>
    private CamusDBOptions options;

    /// <summary>
    /// Swaps in a newly published configuration snapshot. Reference assignment is atomic and the
    /// record itself stays immutable; readers pin the field once at the top of an operation, so an
    /// in-flight operation keeps the snapshot it started with and a change takes effect at the
    /// next operation boundary.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next) => options = next;
    private readonly ILogger logger;

    /// <summary>
    /// Receives the per-transaction "committed" / "rolled back" Debug lines. Every transaction writes
    /// one, including the read-only scan transactions of background work such as the TTL sweep, so
    /// these lines go to their own category (<c>CamusDB.Core.Transactions.KvTransactionsManager</c>
    /// when the host supplies it) and an operator can keep the rest of the engine's Debug output
    /// without them. Falls back to the main logger when no dedicated one is supplied.
    /// </summary>
    private readonly ILogger lifecycleLogger;

    // Bounded back-off for opening a Kahuna transaction while a partition leader is still being
    // elected / catching up (transient MustRetry / WaitingForReplication). 32 attempts at 25 ms
    // covers ~0.8s of node warmup, enough to absorb the startup race that background bootstrap work
    // (e.g. the orphan-branch scrub) hits before failing with a retryable error.
    private const int MaxStartRetries = 32;
    private const int StartRetryDelayMs = 25;

    // Same-handle retry for commit/rollback when the coordinator returns the non-terminal MustRetry
    // ("outcome not known yet, or transient work remains — retry with the same handle"). The retry is
    // bounded by a wall-clock budget rather than an attempt count: every condition behind MustRetry —
    // a leadership flip mid-finalize, an in-progress drain, a participant write shed after ageing in
    // the storage layer's pre-dispatch queue, a durable decision not yet marked complete — is measured
    // in time, and a saturated node makes each one take longer without taking more tries. An attempt
    // cap therefore shrinks the effective budget exactly when the node most needs it, turning a
    // recoverable in-doubt commit into a spurious error. Once the budget is spent the caller is told to
    // retry the SAME finalize (CADB0509) — never to replay the business operation, which could
    // double-apply.
    private const int FinalizeRetryBaseDelayMs = 25;
    private const int FinalizeRetryMaxDelayMs = 500;

    /// <summary>Capped exponential back-off for the finalize retry loop: 25, 50, 100, 200, 400, 500, 500…</summary>
    private static int FinalizeRetryDelayMs(int attempt) =>
        (int)Math.Min((long)FinalizeRetryBaseDelayMs << Math.Min(attempt, 16), FinalizeRetryMaxDelayMs);

    /// <summary>
    /// Waits out the back-off before the next same-handle finalize attempt, or reports that the retry
    /// budget is spent. Returns <see langword="false"/> — without sleeping — when the next delay would
    /// not leave room for another attempt inside
    /// <see cref="CamusDBOptions.TransactionFinalizeRetryBudgetMs"/>, so the loop never overshoots the
    /// budget by a whole back-off interval and a non-positive budget yields exactly one attempt.
    /// </summary>
    private async ValueTask<bool> DelayBeforeFinalizeRetryAsync(int attempt, ValueStopwatch elapsed, CancellationToken cancellationToken)
    {
        int delayMs = FinalizeRetryDelayMs(attempt);

        if (elapsed.GetElapsedMilliseconds() + delayMs > options.TransactionFinalizeRetryBudgetMs)
            return false;

        await Task.Delay(delayMs, cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// The clock of this node, which mints every snapshot and tracking identity of this manager with no
    /// Kahuna transaction and no network call. It also takes the commit timestamps of other nodes, within the
    /// clock offset limit. Null in a test that builds the manager without one: a read then sees the latest
    /// committed values instead of a snapshot.
    /// </summary>
    private readonly NodeClock? clock;

    /// <summary>Holds <see cref="SnapshotFloor"/> as one object, so a reader with no lock never sees half of a timestamp.</summary>
    private sealed class FloorHolder(Kommander.Time.HLCTimestamp value)
    {
        public Kommander.Time.HLCTimestamp Value { get; } = value;
    }

    private FloorHolder? snapshotFloor;

    /// <summary>
    /// The lowest timestamp at which this node may read the database of this manager in a snapshot that the
    /// server picks, or Zero when there is no such bound: the commit timestamp of the last transaction whose
    /// schema changes this node published, and the fork timestamp of a branch. The schema that a statement
    /// binds describes the rows from this timestamp on. In memory only.
    /// </summary>
    internal Kommander.Time.HLCTimestamp SnapshotFloor =>
        Volatile.Read(ref snapshotFloor)?.Value ?? Kommander.Time.HLCTimestamp.Zero;

    /// <summary>
    /// True while the clock of this node did not reach <see cref="SnapshotFloor"/>, because the floor is past
    /// the clock offset limit. Idle eviction must keep the database open in this state: the floor of a schema
    /// publish is lost with this object, and a reopened database would then read rows older than its schema.
    /// </summary>
    internal bool HasUnreachedSnapshotFloor => clock is not null && clock.IsBehind(SnapshotFloor);

    /// <summary>
    /// Raises <see cref="SnapshotFloor"/> to <paramref name="timestamp"/> and merges it into the clock of this
    /// node, so every snapshot minted afterwards is above it. When <paramref name="timestamp"/> is Zero, the
    /// reading of the local clock stands in. A lower timestamp than the current floor changes nothing.
    ///
    /// <para><b>A timestamp past the clock offset limit</b> stays the floor, and the clock does not move. A
    /// snapshot below the floor would show rows that are older than the schema, so <see cref="MintSnapshot"/>
    /// refuses each statement that needs a snapshot, with a retryable error, until real time is within the
    /// limit of the floor. This method itself never refuses: a schema publish is an entry of the Raft log, and
    /// each node must apply it.</para>
    /// </summary>
    /// <param name="timestamp">The new lowest snapshot.</param>
    /// <param name="source">What carried it: a <see cref="Diagnostics.ServerDiagnostics.Tags.ClockSource"/> value.</param>
    internal void RaiseSnapshotFloor(Kommander.Time.HLCTimestamp timestamp, string source)
    {
        if (timestamp.IsNull())
        {
            if (clock is null)
                return;

            timestamp = clock.Now();
        }

        // The floor is stored before the merge. A snapshot minted between the two then meets the floor and
        // merges it itself.
        while (true)
        {
            FloorHolder? current = Volatile.Read(ref snapshotFloor);

            if (current is not null && current.Value >= timestamp)
                break;

            if (ReferenceEquals(Interlocked.CompareExchange(ref snapshotFloor, new FloorHolder(timestamp), current), current))
                break;
        }

        clock?.TryMerge(timestamp, source, out _);
    }

    /// <summary>
    /// Mints a snapshot timestamp from the local clock, above <paramref name="atLeast"/> (the causal token of a
    /// client, or Zero) and above <see cref="SnapshotFloor"/>. Every snapshot that the server picks for a
    /// statement or a transaction of this database comes from here. In memory, with no Kahuna call.
    ///
    /// <para>Throws the retryable <see cref="CamusDBErrorCodes.TransactionMustRetry"/> when one of the two
    /// bounds is past the clock offset limit, because a snapshot below it would miss what the statement must
    /// see. Call it before the statement reads and before a Kahuna session starts. The refusal ends without
    /// intervention, when real time is within the limit of the bound.</para>
    ///
    /// <para>The message about a causal token starts with "The causal token ", and the message about the
    /// snapshot floor does not (see <see cref="EnsureCausalTokenWithinBound"/>).</para>
    /// </summary>
    private Kommander.Time.HLCTimestamp MintSnapshot(NodeClock from, Kommander.Time.HLCTimestamp atLeast)
    {
        Kommander.Time.HLCTimestamp floor = SnapshotFloor;
        bool byFloor = floor >= atLeast;
        Kommander.Time.HLCTimestamp bound = byFloor ? floor : atLeast;

        if (bound.IsNull())
            return from.Now();

        string source = byFloor
            ? Diagnostics.ServerDiagnostics.Tags.ClockSource.SnapshotFloor
            : Diagnostics.ServerDiagnostics.Tags.ClockSource.CausalToken;

        if (from.TryMerge(bound, source, out Kommander.Time.HLCTimestamp snapshot))
            return snapshot;

        throw new CamusDBException(
            CamusDBErrorCodes.TransactionMustRetry,
            byFloor
                ? $"This node cannot read the database yet: its schema is valid from {bound}, which is too far ahead of the " +
                  "clock of this node. The wall clock of the node that made the last schema change or the branch was " +
                  "probably fast. Nothing was read or written. Retry the operation"
                : $"The causal token {bound} is too far ahead of the clock of this node, and nothing was started. Retry the operation");
    }

    /// <summary>
    /// Mints a snapshot of the database for work that the engine starts, with no causal token (see
    /// <see cref="MintSnapshot(NodeClock, Kommander.Time.HLCTimestamp)"/>).
    /// </summary>
    internal Kommander.Time.HLCTimestamp MintSnapshot() =>
        clock is null ? Kommander.Time.HLCTimestamp.Zero : MintSnapshot(clock, Kommander.Time.HLCTimestamp.Zero);

    /// <summary>
    /// Confirms that a branch can fork at <paramref name="forkTimestamp"/>, the id of a Kahuna transaction, and
    /// throws the retryable <see cref="CamusDBErrorCodes.TransactionMustRetry"/> when it cannot. Call it before
    /// the creation writes anything, because the registry keeps the fork timestamp for the life of the branch.
    ///
    /// <para>Two cases are refused. A timestamp past the clock offset limit comes from a node with a fast clock,
    /// and no node could read the branch until real time reached it. A timestamp below
    /// <see cref="SnapshotFloor"/> is older than the schema that the branch copies, so the branch would hold
    /// rows that do not match its schema.</para>
    /// </summary>
    internal void EnsureForkTimestampIsUsable(Kommander.Time.HLCTimestamp forkTimestamp)
    {
        if (clock is null)
            return;

        if (!clock.TryMerge(forkTimestamp, Diagnostics.ServerDiagnostics.Tags.ClockSource.ForkTimestamp, out _))
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionMustRetry,
                $"The branch was not created: its fork timestamp {forkTimestamp} is too far ahead of the clock of this node. " +
                "The wall clock of a node in the cluster is probably fast. Nothing was changed; retry the statement");

        if (forkTimestamp < SnapshotFloor)
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionMustRetry,
                $"The branch was not created: its fork timestamp {forkTimestamp} is older than the schema of the source " +
                $"database, which is valid from {SnapshotFloor}. The clocks of two nodes in the cluster differ. Nothing was " +
                "changed; retry the statement");
    }

    /// <summary>
    /// The causal token that a finished commit returns: a timestamp at which a read sees the commit. It never
    /// throws, because the commit is already durable and the client must get its success.
    ///
    /// <para>The coordinator can run on another node with a faster clock, so the commit timestamp is merged
    /// into the local clock first, and the token is above it. When the commit timestamp is past the clock offset
    /// limit, the clock does not move and the token is the commit timestamp itself. A begin with that token is
    /// refused until real time is within <see cref="MaxCausalTokenLeadMs"/> of it, and a read on this node with
    /// no token can miss the commit until then.</para>
    ///
    /// <para>Kahuna answers zero for a commit that wrote no persistent key. There is nothing for a later read to
    /// miss then, and a reading of the local clock is the token.</para>
    /// </summary>
    private Kommander.Time.HLCTimestamp TokenOfCommit(KvTransaction tx)
    {
        Kommander.Time.HLCTimestamp committedAt = tx.CommitTimestamp;

        if (clock is null)
            return committedAt.IsNull() ? tx.TransactionId : committedAt;

        if (committedAt.IsNull())
            return clock.Now();

        return clock.TryMerge(committedAt, Diagnostics.ServerDiagnostics.Tags.ClockSource.CommitAnswer, out Kommander.Time.HLCTimestamp token)
            ? token
            : committedAt;
    }

    /// <summary>
    /// How far, in milliseconds, a client's causal token may be ahead of the wall clock of this node. See
    /// <see cref="EnsureCausalTokenWithinBound"/>. The value is the one Kahuna uses for a snapshot read: a
    /// partition leader refuses a read whose timestamp leads its own clock by more. It is a constant,
    /// because the two bounds must agree.
    /// </summary>
    internal const int MaxCausalTokenLeadMs = 5_000;

    /// <summary>
    /// Refuses a causal token that would move the clock of this node too far ahead. Call it on every
    /// token that a client sends, before the token reaches the clock and before a Kahuna session starts, so
    /// that a refused begin leaves nothing behind.
    ///
    /// <para><b>Why a bound is necessary.</b> The mint folds the token into the node's hybrid logical
    /// clock, which never goes back, and Raft messages carry the new value to every node. The TTL sweep
    /// and the retention of dropped objects measure age on that clock. Without a bound, one token from
    /// the future makes every node delete rows that did not expire.</para>
    ///
    /// <para><b>The rule.</b> A token at or below the node's clock is always accepted, because it moves
    /// nothing. This covers a cluster whose clock already leads the wall clock. Any other token may lead
    /// the wall clock by <see cref="MaxCausalTokenLeadMs"/>. The reference is the wall clock and not the
    /// node's clock: each accepted token would raise the second one, and a sequence of tokens could then
    /// move it without limit.</para>
    ///
    /// <para>The refusal is <see cref="CamusDBErrorCodes.TransactionMustRetry"/>. A valid token can be
    /// past the bound in two cases. The node that made it has a clock that leads by more than the bound, and
    /// this node did not hear from it yet: a retry then succeeds soon. Or the token is the timestamp of a
    /// commit past the clock offset limit (<see cref="TokenOfCommit"/>): a retry then succeeds when real time
    /// is within the bound of that commit.</para>
    ///
    /// <para>The bound is smaller than each clock offset limit that a node accepts, so a token that passes here
    /// also passes the merge of <see cref="NodeClock.TryMerge"/>, unless the wall clock steps back between the
    /// two.</para>
    ///
    /// <para><b>The message is part of the client protocol.</b> The code has other causes, so the drivers
    /// recognize a refused token by the first words, "The causal token ", and then drop it. Do not change those
    /// words, and do not start another message of this code with them.</para>
    /// </summary>
    private void EnsureCausalTokenWithinBound(Kommander.Time.HLCTimestamp? causalToken)
    {
        if (causalToken is not { } token || token.IsNull())
            return;

        if (token.L <= 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"The causal token {token} is not valid: its time component must be positive");

        if (token.L - DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() <= MaxCausalTokenLeadMs)
            return;

        Kommander.Time.HLCTimestamp local = clock?.Now() ?? Kommander.Time.HLCTimestamp.Zero;
        if (token <= local)
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.TransactionMustRetry,
            $"The causal token {token} is more than {MaxCausalTokenLeadMs} ms ahead of the clock of this node, " +
            "and nothing was started. Retry the operation. If the refusal continues, the token does not come " +
            "from this cluster, or the clock of a node is wrong");
    }

    /// <summary>
    /// Optional cache reference. When non-null, <see cref="CommitAsync"/> drives the
    /// <see cref="CachePublishGate"/> write protocol (mark in-flight → commit/abort) and
    /// calls <see cref="IQueryResultCache.InvalidateByModifiedKeys"/> after a successful commit
    /// so stale entries are evicted before any subsequent cache probe on this node.
    /// Null when the cache is disabled; all gate calls are skipped without overhead.
    /// </summary>
    private readonly IQueryResultCache? _cache;

    /// <summary>
    /// Live transactions, keyed by <see cref="KvTransaction.ClientId"/> — the identity that is
    /// immutable from construction (a deferred-start transaction's <c>TransactionId</c> changes when
    /// its session starts, so it must not be the key). A concurrent dictionary keeps begin/finalize
    /// O(1) and lock-free; the previous <c>List</c> + global lock made every finalize an O(n) scan
    /// under a lock every other begin/finalize contended on. Consumed only by the test-fixture bulk
    /// rollback and disposal, so neither ordering nor duplicates matter.
    /// </summary>
    private readonly ConcurrentDictionary<Kommander.Time.HLCTimestamp, KvTransaction> activeTransactions = new();

    public KvTransactionsManager(
        IKahuna kahuna,
        CamusDBOptions options,
        NodeClock? clock = null,
        ILogger<ICamusDB>? logger = null,
        IQueryResultCache? cache = null,
        DiskSpaceMonitor? diskSpace = null,
        ILogger<KvTransactionsManager>? lifecycleLogger = null)
    {
        ArgumentNullException.ThrowIfNull(kahuna);
        this.kahuna = kahuna;
        this.options = options;
        this.clock = clock;
        this.logger = logger ?? NullLogger<ICamusDB>.Instance;
        this.lifecycleLogger = lifecycleLogger ?? this.logger;
        _cache = cache;
        this.diskSpace = diskSpace ?? new DiskSpaceMonitor(options.DataDirectory, this.logger);
    }

    /// <summary>
    /// Watches free space on the volume that holds <see cref="CamusDBOptions.DataDirectory"/> for
    /// the write-admission gate. The data directory is <see cref="ConfigMutability.Restart"/>-class,
    /// so latching it here at construction is correct; the watermark itself is read from the live
    /// <see cref="options"/> snapshot on every check.
    ///
    /// <para>A database opened by the engine receives the node's shared monitor, the one the node
    /// stats call also reads, so the stats call's <c>below_watermark</c> is this gate's own answer.
    /// A manager built without one (the registry's, tests) watches the same volume with its own
    /// cache.</para>
    /// </summary>
    private readonly DiskSpaceMonitor diskSpace;

    /// <summary>
    /// Write-admission gate installed on every read-write transaction as
    /// <see cref="KvTransaction.WriteAdmissionGate"/>: refuses a new mutation with
    /// <see cref="CamusDBErrorCodes.InsufficientDiskSpace"/> while the data volume's free space is
    /// below <see cref="CamusDBOptions.MinFreeDiskBytes"/>. Runs before the mutation is counted,
    /// so nothing reaches the storage engine — the refusal is what keeps a nearly-full disk out of
    /// a hard ENOSPC during a memtable flush. Reads the watermark from the current options
    /// snapshot on every call, so a runtime change takes effect at the next statement.
    /// </summary>
    private void EnsureDiskSpaceForWrites()
    {
        long minFreeBytes = options.MinFreeDiskBytes;
        if (minFreeBytes <= 0)
            return;

        if (!diskSpace.IsBelow(minFreeBytes, out long freeBytes))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InsufficientDiskSpace,
            $"Write rejected: the data volume has {freeBytes} bytes free, below the 'min_free_disk_bytes' " +
            $"watermark of {minFreeBytes}; free disk space on this node or lower the watermark, then retry");
    }

    /// <summary>
    /// True while any transaction started here has not reached a terminal state — either still
    /// <see cref="KvTransactionStatus.Active"/> or <see cref="KvTransactionStatus.Finalizing"/>.
    ///
    /// <para>Read by idle eviction, which must refuse to dispose a database whose transactions are
    /// still running. <c>Finalizing</c> counts as unfinished on purpose: a commit or rollback that
    /// returned the coordinator's non-terminal <c>MustRetry</c> stays in that state, deliberately
    /// tracked, because the client is told to retry the <em>same</em> finalize. Treating it as idle
    /// would let eviction dispose the very transaction the caller is coming back to resolve.</para>
    ///
    /// <para>Deliberately checks the status rather than the dictionary's count: a finalized transaction
    /// can linger in the map until its untrack lands, and treating that as "busy" would make a database
    /// with churn permanently un-evictable.</para>
    /// </summary>
    public bool HasUnfinishedTransactions
    {
        get
        {
            foreach (KvTransaction tx in activeTransactions.Values)
            {
                if (tx.Status is KvTransactionStatus.Active or KvTransactionStatus.Finalizing)
                    return true;
            }

            return false;
        }
    }

    /// <summary>
    /// Rolls back every transaction still marked <see cref="KvTransactionStatus.Active"/>.
    /// Used by test fixtures that reuse a long-lived Kahuna node across methods.
    /// </summary>
    public async Task RollbackAllActiveAsync(CancellationToken cancellationToken = default)
    {
        foreach (KvTransaction tx in activeTransactions.Values)
        {
            try
            {
                await RollbackIfNotCompletedAsync(tx, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                // best-effort cleanup
            }
        }

        // Through Untrack, not a bare TryRemove: every exit from the tracking map must go through the
        // one place that keeps the active-transaction gauge equal to the map.
        foreach (KeyValuePair<Kommander.Time.HLCTimestamp, KvTransaction> entry in activeTransactions)
        {
            if (entry.Value.Status != KvTransactionStatus.Active)
                Untrack(entry.Value);
        }
    }

    /// <summary>
    /// Mints the tracking identity (<see cref="KvTransaction.ClientId"/>) for a transaction this
    /// manager registers. Every tracked identity must come from THIS node's clock: the HTTP/gRPC
    /// transaction coordinator keys its tracking map by <c>(ClientId.L, ClientId.C)</c> — the wire
    /// handle carries no node component — so identities minted by two different clocks can collide
    /// on that pair. A Kahuna session id is minted by whichever node leads the session's
    /// coordinator partition, i.e. by another node's clock for most sessions in a cluster; using it
    /// as the tracking identity let a session id equal a locally-minted id from the same
    /// millisecond, silently binding two live transactions to one tracking key. A statement or
    /// finalize for one transaction then resolved the other: a write could stage into a colliding
    /// autocommit read (which committed it as a one-legged transaction), and a commit could land on
    /// a colliding empty transaction and report success while its own staged writes were never
    /// committed. One local monotonic clock never produces the same (physical, counter) pair
    /// twice, which makes the key collision-free. Falls back to the session id only when no local
    /// mint was provided (single-clock test fixtures, where the ambiguity cannot arise).
    /// </summary>
    private Kommander.Time.HLCTimestamp MintTrackingId(Kommander.Time.HLCTimestamp sessionId)
        => clock?.Now() ?? sessionId;

    private void Track(KvTransaction tx)
    {
        // A collision here means two live transactions share a tracking identity — the exact
        // corruption the local-mint rule above exists to prevent. Refuse loudly instead of
        // overwriting: an overwritten entry silently routes one transaction's statements and
        // finalize to the other.
        if (!activeTransactions.TryAdd(tx.ClientId, tx))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Transaction tracking identity {tx.ClientId} is already registered to a live transaction");

        // Lifecycle accounting rides the tracking map, and only the tracking map. TryAdd above
        // succeeded exactly once for this transaction and the pair-remove in Untrack succeeds exactly
        // once, so the counter cannot double-count a retried commit and the up/down gauge cannot
        // drift: its value is the size of activeTransactions by construction. Recording at the ten
        // separate status assignments instead would have to be right at every one of them, and a
        // gauge that is wrong on one path reads as a leak forever.
        Diagnostics.ServerDiagnostics.RecordTransaction(
            Diagnostics.ServerDiagnostics.Tags.Operation.Begin,
            Diagnostics.ServerDiagnostics.Tags.Outcome.Ok);

        Diagnostics.ServerDiagnostics.AddActiveTransaction(ModeTag(tx), 1);

        EnsureLeaseRenewal();
    }

    private void Untrack(KvTransaction tx)
    {
        // Nothing looks for the outcome of this transaction any more, so its write counts as committed.
        if (tx.OpenCacheFence is { } openFence)
        {
            tx.OpenCacheFence = null;
            openFence.OutcomeUnknown(FenceTimeOfUnknownCommit());
        }

        // Pair-remove: only removes the entry when it still maps to this exact transaction, so a
        // later transaction reusing the same client id is never untracked by a stale finalize.
        if (!activeTransactions.TryRemove(new KeyValuePair<Kommander.Time.HLCTimestamp, KvTransaction>(tx.ClientId, tx)))
            return;

        Diagnostics.ServerDiagnostics.AddActiveTransaction(ModeTag(tx), -1);

        // The terminal status is assigned immediately before every untrack, so it is the outcome.
        // A transaction that leaves the map without one was dropped rather than finalized (only
        // Dispose does that, draining a manager that still holds live transactions), which is a
        // cancellation from the caller's point of view — recorded rather than silently omitted, so
        // begin and terminal counts stay balanced.
        (string operation, string outcome) = tx.Status switch
        {
            KvTransactionStatus.Committed =>
                (Diagnostics.ServerDiagnostics.Tags.Operation.Commit, Diagnostics.ServerDiagnostics.Tags.Outcome.Ok),
            KvTransactionStatus.RolledBack =>
                (Diagnostics.ServerDiagnostics.Tags.Operation.Rollback, Diagnostics.ServerDiagnostics.Tags.Outcome.Ok),
            _ =>
                (Diagnostics.ServerDiagnostics.Tags.Operation.Rollback, Diagnostics.ServerDiagnostics.Tags.Outcome.Canceled),
        };

        Diagnostics.ServerDiagnostics.RecordTransaction(operation, outcome);
    }

    /// <summary>
    /// The mode tag for the active-transaction gauge. Read from <see cref="KvTransaction.IsReadOnly"/>
    /// because it is fixed at construction: the increment and the decrement must carry the same tag or
    /// the gauge splits into two series that each drift, and a transaction's declared mode can be
    /// changed by <c>SET TRANSACTION</c> between the two.
    /// </summary>
    private static string ModeTag(KvTransaction tx)
        => tx.IsReadOnly
            ? Diagnostics.ServerDiagnostics.Tags.TransactionMode.ReadOnly
            : Diagnostics.ServerDiagnostics.Tags.TransactionMode.ReadWrite;

    /// <summary>
    /// Starts a new Kahuna transaction and returns a <see cref="KvTransaction"/> that
    /// carries the timestamp and accumulates keys for the 2PC commit.
    ///
    /// <para><b>Special case — Serializable + ReadOnly:</b> picks one server HLC read timestamp
    /// <c>T</c> for the whole transaction and stores it in
    /// <see cref="KvTransaction.ReadTimestamp"/>. The Kahuna transaction minted to obtain <c>T</c>
    /// is immediately rolled back so no server-side transaction state persists — the RO serializable
    /// tx is stateless on the Kahuna side (no commit/rollback needed at end) and every read is issued
    /// as-of <c>T</c>. <see cref="KvTransaction.TransactionId"/> is
    /// <see cref="HLCTimestamp.Zero"/>, identical to the Read Committed fast path, so
    /// commit/rollback remain no-ops.</para>
    ///
    /// <para><b>All other combinations:</b> <paramref name="isolationLevel"/> and
    /// <paramref name="transactionMode"/> are carried as metadata only, with no change to the
    /// underlying Kahuna transaction. Selection precedence: explicit argument →
    /// <see cref="CamusDBOptions.DefaultIsolationLevel"/> → <see cref="CamusIsolationLevel.ReadCommitted"/>.</para>
    ///
    /// <para>Every transaction begun here, except the Serializable read-only snapshot, reads each Read
    /// Committed SELECT, and the read phase of each Read Committed write statement, at one statement
    /// timestamp (<see cref="TryMintStatementTimestamp"/>).
    /// <paramref name="causalToken"/> is the lowest such timestamp: a client passes the causal token of
    /// its last commit so that a statement on a node whose clock is behind still sees that commit. The
    /// snapshot of a Serializable read-only transaction is also at least the token. A token too far ahead
    /// of the clock is refused (<see cref="EnsureCausalTokenWithinBound"/>).</para>
    /// </summary>
    public async Task<KvTransaction> BeginAsync(
        CamusIsolationLevel? isolationLevel = null,
        CamusTransactionMode? transactionMode = null,
        int? mutationLimitOverride = null,
        KeyValueTransactionLocking? locking = null,
        ReadValidation? readValidation = null,
        DecisionDurability? decisionDurability = null,
        bool deferStart = false,
        TransactionPriority? priority = null,
        CancellationToken cancellationToken = default,
        Kommander.Time.HLCTimestamp? causalToken = null)
    {
        CamusIsolationLevel level = isolationLevel ?? options.DefaultIsolationLevel;
        CamusTransactionMode mode = transactionMode ?? CamusTransactionMode.ReadWrite;

        EnsureCausalTokenWithinBound(causalToken);

        // Serializable + ReadOnly: mint a server HLC timestamp T and return a stateless
        // zero-identity transaction that carries T as its read snapshot.
        if (level == CamusIsolationLevel.Serializable && mode == CamusTransactionMode.ReadOnly)
            return await BeginSerializableReadOnlyAsync(
                priority ?? options.DefaultTransactionPriority, causalToken, cancellationToken).ConfigureAwait(false);

        // Concurrency strategy: caller-chosen, defaulting to pessimistic (acquire-then-write, block on
        // conflict). Optimistic defers conflict detection to the coordinator's read-set validation at
        // commit; it is opt-in per transaction. See options.DefaultTransactionLocking.
        KeyValueTransactionLocking lockingMode = locking ?? options.DefaultTransactionLocking;
        ReadValidation readValidationMode = readValidation ?? options.DefaultReadValidation;
        DecisionDurability decisionDurabilityMode = decisionDurability ?? options.DefaultDecisionDurability;

        // Admission priority: caller-chosen, defaulting to the engine-wide setting. Consulted only by
        // the Kahuna node's admission gate when a concurrency ceiling is configured; with the default
        // ceiling of zero it is recorded and never gates. See options.DefaultTransactionPriority.
        TransactionPriority priorityMode = priority ?? options.DefaultTransactionPriority;

        string uniqueId = Guid.NewGuid().ToString("N");
        int mutationLimit = mutationLimitOverride ?? options.MaxMutationsPerTransaction;

        // Deferred start is opt-in and used ONLY for explicit client transactions begun through
        // /start-transaction, where a subsequent SET TRANSACTION LOCKING may reconfigure the locking
        // mode before the Kahuna session opens. Internally-begun transactions (catalog/registry/stats
        // and autocommit statements) start eagerly: they never run SET TRANSACTION, and eager start
        // keeps every write/lock path — including those outside KvTableStore — valid without a
        // deferred-session guard. A deferred transaction can only reach KvTableStore and CatalogsManager
        // write/lock paths, which call EnsureSessionStartedAsync.
        if (deferStart && clock is not null)
        {
            // Build a KvTransaction shell with a locally-minted client id but no Kahuna session yet.
            // The session opens lazily on the first write/lock/folded-read operation via SessionStarter,
            // using the locking/isolation/mode values current at that point (after any SET TRANSACTION
            // statements). Kahuna pins the locking mode at session start, so this is the only way
            // SET TRANSACTION LOCKING can take effect.
            Kommander.Time.HLCTimestamp clientId = clock.Now();
            KvTransaction txDeferred = new(
                Kommander.Time.HLCTimestamp.Zero, uniqueId, isReadOnly: false, level, mode,
                mutationLimit: mutationLimit, locking: lockingMode, readValidation: readValidationMode,
                clientId: clientId, priority: priorityMode)
            {
                WriteAdmissionGate = EnsureDiskSpaceForWrites
            };
            txDeferred.EnableStatementSnapshots(causalToken ?? Kommander.Time.HLCTimestamp.Zero);

            DecisionDurability capturedDecision = decisionDurabilityMode;
            txDeferred.SessionStarter = async (placementGroup, ct) =>
            {
                // Anchor the session to the partition of the first table this transaction touches,
                // so the table's data leader owns the registrations and the commit, and they stay
                // local when the transaction executes there (see SessionAnchorOf).
                (string coordinatorKey, int? coordinatorPartition) = SessionAnchorOf(placementGroup, uniqueId);

                // Priority is read from the transaction (not captured above) for the same reason
                // Locking is: a SET TRANSACTION PRIORITY between BeginAsync and the first operation
                // must be the value the admission gate sees, and the gate runs inside this call.
                TransactionHandle h = await StartKahunaTransactionAsync(
                    coordinatorKey, "start Kahuna transaction",
                    txDeferred.Locking, txDeferred.ReadValidation, capturedDecision,
                    txDeferred.Priority, ct, coordinatorPartition,
                    readFloor: WantsReadFloor(txDeferred.IsolationLevel, txDeferred.TransactionMode, txDeferred.Locking)
                ).ConfigureAwait(false);

                // A pinned start returns the key in its pinned form, and every later operation,
                // commit and rollback must send that form to reach the session's partition.
                txDeferred.SetSession(h.TransactionId, string.IsNullOrEmpty(h.CoordinatorKey) ? coordinatorKey : h.CoordinatorKey);
                txDeferred.SessionReplacer = replaceCt => ReplaceSessionAsync(txDeferred, coordinatorKey, coordinatorPartition, capturedDecision, replaceCt);
            };

            Track(txDeferred);
            return txDeferred;
        }

        // Eager start (the default): starts the Kahuna session immediately. Used for every
        // internally-begun and autocommit transaction, and whenever deferral was not requested. The
        // tracking identity is minted locally, never taken from the session handle — see
        // MintTrackingId for why a remote-minted session id must not key the tracking maps.
        TransactionHandle handle = await StartKahunaTransactionAsync(
            uniqueId, 
            "start Kahuna transaction", 
            lockingMode, 
            readValidationMode, 
            decisionDurabilityMode,
            priorityMode, 
            cancellationToken,
            readFloor: WantsReadFloor(level, mode, lockingMode)
        ).ConfigureAwait(false);

        KvTransaction tx = new(
            handle.TransactionId,
            uniqueId,
            isReadOnly: false,
            level,
            mode,
            mutationLimit: mutationLimit,
            locking: lockingMode,
            readValidation: readValidationMode,
            clientId: MintTrackingId(handle.TransactionId),
            priority: priorityMode
        )
        {
            WriteAdmissionGate = EnsureDiskSpaceForWrites
        };
        tx.EnableStatementSnapshots(causalToken ?? Kommander.Time.HLCTimestamp.Zero);
        tx.SessionReplacer = replaceCt => ReplaceSessionAsync(tx, uniqueId, null, decisionDurabilityMode, replaceCt);
        Track(tx);

        // No client-side range-lock heartbeat: range-lock acquisitions are registered with the
        // coordinator, which renews their lease for the life of the session and releases them on
        // finalize. An abandoned session's locks are bounded by the session Timeout + server reaper.

        return tx;
    }

    /// <summary>
    /// Starts a Kahuna transaction to mint one server HLC timestamp <c>T</c>, then returns a
    /// Serializable read-only transaction whose <see cref="KvTransaction.ReadTimestamp"/> is pinned
    /// to <c>T</c> for the lifetime of the transaction.
    ///
    /// <para>The node that leads the session's partition mints <c>T</c>, and its clock can be behind
    /// <paramref name="causalToken"/> or <see cref="SnapshotFloor"/>. The snapshot is then a local HLC reading
    /// above the two, so the transaction sees the commit that the client passed the token of, and rows that
    /// match the schema. The two timestamps can differ: Kahuna reads at the snapshot, and uses the transaction
    /// id only to track the session. The local reading is taken before the session starts, because it can be
    /// refused, and a refused begin must leave no session.</para>
    ///
    /// <para>Unlike the old approach (start + immediately rollback → zero-identity), the Kahuna
    /// transaction is kept alive so the caller receives a real, registerable
    /// <see cref="KvTransaction.TransactionId"/>. This allows the HTTP layer to track and resume the
    /// transaction across multiple requests. The transaction never acquires any locks and never writes
    /// any data — it is finalized via rollback on commit or rollback (see
    /// <see cref="CommitAsync"/>).</para>
    ///
    /// <para>Lock-free holds in every routing mode. The scan-lock helpers lock only for a Serializable
    /// read-write transaction (see <c>KvRangeLockManager.ScanTakesPredicateLock</c>), so under key-range
    /// sharding the snapshot is neither refused by a writer's range lock nor a holder that a writer
    /// waits for.</para>
    /// </summary>
    private async Task<KvTransaction> BeginSerializableReadOnlyAsync(
        TransactionPriority priority, 
        Kommander.Time.HLCTimestamp? causalToken,
        CancellationToken cancellationToken
    )
    {
        string uniqueId = Guid.NewGuid().ToString("N");

        Kommander.Time.HLCTimestamp floor = SnapshotFloor;
        Kommander.Time.HLCTimestamp lowest = causalToken is { } token && token > floor ? token : floor;
        Kommander.Time.HLCTimestamp lowestReading =
            lowest.IsNull() || clock is null ? lowest : MintSnapshot(clock, lowest);

        // A serializable read-only snapshot acquires no locks and writes nothing, so the locking mode
        // is immaterial; pessimistic keeps the start options identical to the read-write default.
        TransactionHandle handle = await StartKahunaTransactionAsync(
            uniqueId, 
            "mint read-timestamp for serializable RO transaction",
            KeyValueTransactionLocking.Pessimistic, 
            ReadValidation.None, 
            DecisionDurability.BestEffort,
            priority, 
            cancellationToken
        ).ConfigureAwait(false);
        
        Kommander.Time.HLCTimestamp t = handle.TransactionId;

        Kommander.Time.HLCTimestamp snapshot = lowest > t ? lowestReading : t;

        // Keep the Kahuna transaction alive as the tracking handle — its HLC timestamp T is also the
        // snapshot read timestamp, unless the causal token or the snapshot floor is later. Reads go out
        // with the snapshot as readTimestamp (no Kahuna write intents); the empty transaction is finalized
        // (rolled back) by CommitAsync / RollbackAsync.
        KvTransaction tx = new(
            transactionId:   t,
            uniqueId:        uniqueId,
            isReadOnly:      true,
            isolationLevel:  CamusIsolationLevel.Serializable,
            transactionMode: CamusTransactionMode.ReadOnly,
            readTimestamp:   snapshot,
            clientId:        MintTrackingId(t),
            priority:        priority
        );
        
        Track(tx);
        
        return tx;
    }

    /// <summary>
    /// The coordinator key, and the partition to pin it to when there is one, for a deferred session
    /// whose first operation touches the table of <paramref name="placementGroup"/>.
    ///
    /// <para><b>Hash-routed table.</b> Kahuna hashes an unpinned coordinator key with the data placement
    /// rule, so the anchored key <c>{placementGroup}|tx/{sessionId}</c> lands on the partition of the
    /// table's rows and indexes. No pin is needed.</para>
    ///
    /// <para><b>Key-range routed table.</b> The table's partition comes from its range descriptor, which
    /// no key string names, so the session is pinned (<c>KeyValueTransactionOptions.CoordinatorPartitionId</c>)
    /// to the partition of the row space's one range. Kahuna seeds every key space of one placement
    /// group on that partition, so until the first split it holds the rows and every index. The pin is
    /// fixed for the life of the session: a later split or move costs forwarded calls, never a wrong
    /// answer.</para>
    ///
    /// <para><b>Divided row space.</b> The partition then depends on the row key, which this call does
    /// not see. The session keeps the bare id and its hash spread, because the hashed anchored key would
    /// put every session of the table on one unrelated leader. A key space that this node routes by
    /// hash (not registered as key-range here, or not seeded yet) follows the hash rule, as Kahuna's
    /// router does.</para>
    ///
    /// <para>The range map is this node's applied view and can lag. A stale partition costs forwarded
    /// calls; a partition that no longer exists is refused by the start, and
    /// <see cref="StartKahunaTransactionAsync"/> then starts unpinned. Every node of the cluster must
    /// read pinned keys (Kahuna 1.13.4 or later): an older node refuses operation registrations for a
    /// pinned session.</para>
    /// </summary>
    private (string CoordinatorKey, int? PartitionId) SessionAnchorOf(string? placementGroup, string sessionId)
    {
        if (placementGroup is null)
            return (sessionId, null);

        string anchored = KvKeyBuilder.SessionAnchorKeyOf(placementGroup, sessionId);

        if (!options.KeyRangeShardingEnabled)
            return (anchored, null);

        string rowSpace = string.Concat(placementGroup, KvKeyBuilder.RowSpaceSuffix);

        KahunaKeySpaceRangesResponse? space = null;
        foreach (KahunaKeySpaceRangesResponse candidate in kahuna.GetRangeMap(rowSpace).KeySpaces)
        {
            if (string.Equals(candidate.KeySpace, rowSpace, StringComparison.Ordinal))
            {
                space = candidate;
                break;
            }
        }

        if (space is null
            || !string.Equals(space.RoutingMode, "KeyRange", StringComparison.Ordinal)
            || space.Descriptors.Count == 0)
            return (anchored, null);

        if (space.Descriptors.Count == 1)
            return (anchored, space.Descriptors[0].PartitionId);

        return (sessionId, null);
    }

    /// <summary>
    /// Opens a Kahuna transaction, tolerating the transient startup/leadership signals
    /// <see cref="KeyValueResponseType.MustRetry"/> and <see cref="KeyValueResponseType.WaitingForReplication"/>
    /// with a bounded back-off before giving up.
    ///
    /// <para>Kahuna returns these while a partition's leader is still being elected or its log is
    /// catching up — most visibly right after process start, when background bootstrap work (e.g. the
    /// orphan-branch scrub) begins a transaction before the embedded node has warmed up. They are
    /// <b>not</b> failures, so a single-shot start is wrong: it turns a normal warmup race into an
    /// error. Every other Kahuna call path in the engine already retries these signals; the
    /// transaction-start path must do the same.</para>
    ///
    /// <para>If the signal persists past <see cref="MaxStartRetries"/> the transaction genuinely
    /// cannot be routed yet, so this throws <see cref="CamusDBErrorCodes.TransactionMustRetry"/>
    /// (CADB0504, transient — the caller should retry the whole operation) rather than the permanent
    /// CADB0501. Any other non-<see cref="KeyValueResponseType.Set"/> response is a real failure and
    /// is surfaced immediately.</para>
    /// </summary>
    /// <summary>
    /// Whether a transaction asks Kahuna to hold its reads to one point in time. A Serializable read-write
    /// transaction with optimistic locking that takes no lock for its single-key reads
    /// (<see cref="CamusDBOptions.SerializableOptimisticPointLocks"/> false) needs it: without the locks
    /// nothing stops another transaction from changing a row between two of its reads, and although its
    /// commit is then refused, the statements in between would return rows that never held those values
    /// together. With the locks the rows cannot change, and Read Committed promises no such thing.
    /// </summary>
    private bool WantsReadFloor(CamusIsolationLevel level, CamusTransactionMode mode, KeyValueTransactionLocking locking)
        => !options.SerializableOptimisticPointLocks
            && level == CamusIsolationLevel.Serializable
            && mode == CamusTransactionMode.ReadWrite
            && locking == KeyValueTransactionLocking.Optimistic;

    /// <summary>
    /// Puts a new Kahuna session in place of the one <paramref name="tx"/> has, with the same options and the
    /// same anchor. For <see cref="KvTransaction.TryRenewAgeAsync"/>, which checks that the old session holds
    /// nothing.
    ///
    /// <para>The new session is seated before the old one is rolled back. A lease renewal that finds the old
    /// session gone marks the transaction as ended only while it still has the old id
    /// (<see cref="RenewClientLeasesAsync"/>). A rollback that fails is not an error of the statement: the old
    /// session holds nothing that was confirmed, and its node removes it at the end of its lease or
    /// timeout.</para>
    /// </summary>
    private async Task ReplaceSessionAsync(
        KvTransaction tx,
        string coordinatorKey,
        int? coordinatorPartition,
        DecisionDurability decisionDurability,
        CancellationToken cancellationToken)
    {
        TransactionHandle old = tx.Handle;

        TransactionHandle fresh = await StartKahunaTransactionAsync(
            coordinatorKey, "start Kahuna transaction", tx.Locking, tx.ReadValidation, decisionDurability,
            tx.Priority, cancellationToken, coordinatorPartition,
            readFloor: WantsReadFloor(tx.IsolationLevel, tx.TransactionMode, tx.Locking)
        ).ConfigureAwait(false);

        tx.SetSession(fresh.TransactionId, string.IsNullOrEmpty(fresh.CoordinatorKey) ? coordinatorKey : fresh.CoordinatorKey);

        try
        {
            await kahuna.LocateAndRollbackTransaction(old, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogDebug(ex, "The replaced storage session {SessionId} of transaction {UniqueId} was not rolled back; its node removes it later", old.TransactionId, tx.UniqueId);
        }
    }

    private async Task<TransactionHandle> StartKahunaTransactionAsync(
        string coordinatorKey, 
        string operation, 
        KeyValueTransactionLocking locking,
        ReadValidation readValidation, 
        DecisionDurability decisionDurability,
        TransactionPriority priority, 
        CancellationToken cancellationToken,
        int? coordinatorPartition = null,
        bool readFloor = false
    )
    {
        KeyValueResponseType type = KeyValueResponseType.MustRetry;
        TransactionHandle handle = default;

        for (int attempt = 0; attempt <= MaxStartRetries; attempt++)
        {
            Diagnostics.QueryStageProfile.KahunaScope startCall = Diagnostics.QueryStageProfile.MeasureKahuna(Diagnostics.KahunaCallKind.Start);
            (type, handle) = await kahuna.LocateAndStartTransaction(
                new KeyValueTransactionOptions
                {
                    // The coordinator pins the server-side session to one partition leader by hashing
                    // this key with the data placement rule, and every registered operation is routed
                    // by it. Reused as the transaction's stable routing identity for commit/rollback.
                    // A deferred-start transaction passes an anchored key inside the first touched
                    // table's placement group; eager starts pass the bare GUID.
                    CoordinatorKey    = coordinatorKey,
                    // When set, the session is placed on this partition instead of by the hash of the
                    // key, and the handle carries the key in its pinned form (see SessionAnchorOf).
                    CoordinatorPartitionId = coordinatorPartition,
                    Locking           = locking,
                    ReadFloor         = readFloor,
                    ReadValidation    = readValidation,
                    DecisionDurability = decisionDurability,
                    // Consulted by the node's admission gate to decide which queued transaction starts
                    // next. Inert unless a concurrency ceiling is configured on the node.
                    Priority          = priority,
                    // How long this start will queue at the gate before being refused, deliberately
                    // not the session Timeout below. Those measure unrelated things: Timeout is how
                    // long an admitted transaction may live, this is how long an unadmitted one waits
                    // to begin — and a transaction meant to run for an hour is not thereby willing to
                    // wait an hour at the door. Non-positive leaves the node's own default budget.
                    AdmissionWaitMs   = options.TransactionAdmissionWaitMs,
                    // Bound an abandoned session server-side: the Kahuna reaper reclaims a session that
                    // is never finalized after this window plus its grace period, releasing its range
                    // locks. Non-positive leaves the server default.
                    Timeout           = options.MaxSerializableTransactionLifetimeMs,
                    // The session usually lives on another node (the leader of the first table), which
                    // cannot tell when this node dies. With a lease it rolls the session back once this
                    // node's renewals stop (RenewClientLeasesLoopAsync), long before the timeout above.
                    ClientLeaseMs     = Math.Max(0, options.TransactionClientLeaseMs)
                },
                cancellationToken
            ).ConfigureAwait(false);
            startCall.Dispose();

            // A pin read from a lagging range map can name a partition that no longer exists. The
            // start refuses it with nothing started, and the session is opened unpinned instead:
            // the pin only saves forwarded calls, so losing it is never a correctness issue.
            if (type == KeyValueResponseType.InvalidInput && coordinatorPartition is not null)
            {
                if (logger.IsEnabled(LogLevel.Debug))
                    logger.LogDebug(
                        "Kahuna refused to pin the session of {CoordinatorKey} to partition {PartitionId}; starting it unpinned",
                        coordinatorKey, coordinatorPartition);

                coordinatorPartition = null;
                attempt--;
                continue;
            }

            if (type is not (KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication))
                break;

            if (attempt < MaxStartRetries)
                await Task.Delay(StartRetryDelayMs, cancellationToken).ConfigureAwait(false);
        }

        if (type == KeyValueResponseType.Set)
            return handle;

        // The node's admission gate refused the transaction outright (its concurrency ceiling and
        // queue are both full). Nothing was started, so the refusal is retryable by the caller —
        // but unlike a warmup MustRetry it is a load signal, not a routing race, so it surfaces
        // without burning the local retry loop (the server already applied its admission wait).
        if (type == KeyValueResponseType.AdmissionRefused)
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionMustRetry,
                $"Failed to {operation}: the node refused admission (concurrency ceiling and queue full); nothing was started — retry the operation"
            );

        // A still-transient signal after exhausting retries is retryable (CADB0504); anything else is
        // a real, non-retryable failure.
        if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionMustRetry,
                $"Failed to {operation}: {type} after {MaxStartRetries} retries; the node may still be starting up — retry the operation"
            );

        throw new CamusDBException(
            CamusDBErrorCodes.TransactionAlreadyCompleted,
            $"Failed to {operation}: {type}"
        );
    }

    /// <summary>
    /// Returns a synthetic read-only transaction whose <see cref="KvTransaction.TransactionId"/>
    /// is <see cref="HLCTimestamp.Zero"/>. Kahuna treats the zero timestamp as a signal to perform
    /// non-transactional reads (latest committed value, read-committed per key). No Kahuna
    /// <c>StartTransaction</c> or <c>CommitTransaction</c> round-trips are needed.
    /// </summary>
    public KvTransaction CreateReadOnlyTransaction() => KvTransaction.CreateReadOnly();

    /// <summary>
    /// Begins the read-only transaction of an autocommit SELECT. It never contacts Kahuna, has no
    /// identity (<see cref="HLCTimestamp.Zero"/>), and its commit and rollback are no-ops, so the
    /// caller needs no cleanup on any path.
    ///
    /// <para>The read is pinned at a local HLC timestamp <c>T ≥ causalToken</c>, so every key, page and
    /// range the statement reads is served as of one point. This holds under both defaults: under the
    /// Read Committed default the autocommit SELECT reads one consistent view, as each SELECT of an
    /// explicit Read Committed transaction does (<see cref="TryMintStatementTimestamp"/>). The
    /// transaction carries the default level as its label (<see cref="KvTransaction.CreateSnapshotReadOnly"/>).</para>
    ///
    /// <para><b>Costs of the pin.</b> A read at <c>T</c> waits for a transaction that already started its
    /// commit when that commit can land at or before <c>T</c>, where a latest read would not wait. It does
    /// not wait for an open transaction: Kahuna serves the committed value and puts that transaction's
    /// commit above <c>T</c>. And a node
    /// whose clock is behind does not show a commit that another node made at a later clock time, so a
    /// client that reads its own commit through another node passes that commit's causal token. A token
    /// too far ahead of the clock is refused (<see cref="EnsureCausalTokenWithinBound"/>).</para>
    ///
    /// <para>The snapshot is also above <see cref="SnapshotFloor"/>. When the floor is past the clock offset
    /// limit, the begin is refused with a retryable error.</para>
    ///
    /// <para>A manager built without a local clock returns the latest-value transaction
    /// (<see cref="KvTransaction.CreateReadOnly"/>). Every manager the engine builds has one.</para>
    ///
    /// <para>The routing mode does not change the shape. Under key-range sharding a pinned snapshot
    /// stays consistent across a split, because Kahuna re-resolves the range map per page and reads a
    /// moved range at the fixed timestamp, and it takes no range lock (see
    /// <c>KvRangeLockManager.ScanTakesPredicateLock</c>). So a writer can neither refuse the read nor
    /// be made to wait for it. A transaction that needs to hold a range lock is an explicit one,
    /// begun with <see cref="BeginAsync"/>.</para>
    ///
    /// <para><paramref name="declaredReadOnly"/> is true when the request asked for a read-only
    /// transaction. The snapshot is the same either way. A declared one also refuses the statements
    /// that change state outside it, such as <c>nextval()</c> (see
    /// <see cref="KvTransaction.IsDeclaredReadOnly"/>).</para>
    /// </summary>
    public KvTransaction BeginReadOnly(Kommander.Time.HLCTimestamp? causalToken = null, bool declaredReadOnly = false)
    {
        EnsureCausalTokenWithinBound(causalToken);

        if (clock is not null)
            return KvTransaction.CreateSnapshotReadOnly(
                    MintSnapshot(clock, causalToken ?? Kommander.Time.HLCTimestamp.Zero), options.DefaultIsolationLevel, declaredReadOnly)
                .WithStatementLocalSnapshot();

        return KvTransaction.CreateReadOnly(declaredReadOnly);
    }

    /// <summary>
    /// Moves the snapshot of the autocommit read <paramref name="tx"/> to a new local HLC reading above
    /// <see cref="SnapshotFloor"/>, and returns it. Throws the retryable error of <see cref="MintSnapshot()"/>
    /// when the floor is past the clock offset limit; the transaction then keeps its snapshot.
    /// </summary>
    internal Kommander.Time.HLCTimestamp RefreshStatementLocalSnapshot(KvTransaction tx)
    {
        if (clock is null)
            return tx.ReadTimestamp;

        tx.MoveStatementLocalSnapshot(MintSnapshot());
        return tx.ReadTimestamp;
    }

    /// <summary>
    /// Mints the read timestamp of one statement of <paramref name="tx"/>, from the local HLC and above the
    /// transaction's <see cref="KvTransaction.CausalFloor"/> and <see cref="SnapshotFloor"/>: a SELECT, or
    /// the read phase of an <c>UPDATE</c>, a <c>DELETE</c> or an <c>INSERT … SELECT</c>. Returns false when
    /// the statement reads the latest committed value instead: the transaction does not take statement
    /// snapshots (<see cref="KvTransaction.TakesStatementSnapshot"/>), or no local clock is attached.
    ///
    /// <para>The mint is a local clock event, with no Kahuna round trip. It throws a retryable error when a
    /// bound is past the clock offset limit (<see cref="MintSnapshot(NodeClock, Kommander.Time.HLCTimestamp)"/>),
    /// so call it before the statement reads or writes.</para>
    /// </summary>
    public bool TryMintStatementTimestamp(KvTransaction tx, out Kommander.Time.HLCTimestamp timestamp)
    {
        if (clock is null || !tx.TakesStatementSnapshot)
        {
            timestamp = Kommander.Time.HLCTimestamp.Zero;
            return false;
        }

        timestamp = MintSnapshot(clock, tx.CausalFloor);
        return true;
    }

    /// <summary>
    /// The snapshot timestamp of a transaction that <c>SET TRANSACTION</c> makes Serializable and read-only
    /// (see <see cref="KvTransaction.ApplyIsolationLevel"/>). A transaction whose Kahuna session is open reads
    /// at its own identity, as <see cref="BeginSerializableReadOnlyAsync"/> does, unless its
    /// <see cref="KvTransaction.CausalFloor"/> or <see cref="SnapshotFloor"/> is later. Every other one reads
    /// at a new local HLC reading above the two, as <see cref="BeginReadOnly"/> mints for an autocommit SELECT.
    /// Returns Zero when no local clock is attached. The mint is a local clock event, with no Kahuna round trip,
    /// and it throws a retryable error when a bound is past the clock offset limit.
    /// </summary>
    public Kommander.Time.HLCTimestamp MintReadSnapshot(KvTransaction tx)
    {
        ArgumentNullException.ThrowIfNull(tx);

        if (clock is null)
            return Kommander.Time.HLCTimestamp.Zero;

        Kommander.Time.HLCTimestamp identity = tx.TransactionId;

        if (!identity.IsNull() && identity >= tx.CausalFloor && identity >= SnapshotFloor)
            return identity;

        return MintSnapshot(clock, tx.CausalFloor);
    }

    /// <summary>
    /// Commits the transaction via Kahuna 2PC.
    /// Throws <see cref="CamusDBException"/> if the transaction was already completed
    /// or if Kahuna aborts the commit.
    ///
    /// <para>When a result cache is attached, this also drives the cache write protocol: the results that the
    /// write makes stale are held before the commit request, so none of them is served while the write can be
    /// readable (<see cref="Cache.CommitCacheFence"/>). A commit removes them, and so does an errored response,
    /// after which nothing more is learned. A definite abort gives them back. An attempt with no outcome
    /// (unresolved retries, a lost response, a cancellation or exception after the first commit request)
    /// leaves them held until a later attempt or a rollback finds the outcome.</para>
    ///
    /// <para>The return value is the causal token: a reading of the local clock after the commit. A
    /// commit sets <see cref="KvTransaction.CommitTimestamp"/> from the Kahuna answer, and the token is
    /// above that value, or equal to it when that value is past the clock offset limit
    /// (<see cref="TokenOfCommit"/>). A commit that skips Kahuna (a zero-snapshot transaction, or a Serializable
    /// read-only one) leaves the commit timestamp at zero.</para>
    ///
    /// <para>A commit that returns <c>CADB0509</c> has no outcome yet. The node then asks for the outcome
    /// itself (<see cref="FollowUpFinalizeAsync"/>), and a COMMIT sent again for the same transaction gets
    /// what the node found: the token when the transaction committed, the refusal when it did not.</para>
    /// </summary>
    public async Task<Kommander.Time.HLCTimestamp> CommitAsync(KvTransaction tx, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(tx);

        // Null for a transaction whose every finalize so far ended with an outcome: it takes no gate.
        if (tx.FinalizeResumeGate is not { } resumeGate)
            return await CommitAndFollowUpAsync(tx, cancellationToken).ConfigureAwait(false);

        // An earlier finalize returned with no outcome. The node may be asking again right now, and one
        // request at a time goes out for a transaction.
        await resumeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (tx.TryGetOutcomeFoundByNode(out Kommander.Time.HLCTimestamp commitToken, out CamusDBException? commitRefusal))
            {
                // A publish of the transaction's schema changes that is still owed is completed below.
                if (tx.Status == KvTransactionStatus.Committed && tx.SchemaChanges is not { PublicationOutstanding: true })
                    return commitToken;

                if (tx.Status == KvTransactionStatus.RolledBack && commitRefusal is not null)
                    throw new CamusDBException(commitRefusal.Code, commitRefusal.Message);
            }

            return await CommitAndFollowUpAsync(tx, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            resumeGate.Release();
        }
    }

    /// <summary>
    /// One attempt of the client to commit, and the start of the node's follow-up when the attempt leaves
    /// the transaction with no outcome: <c>CADB0509</c>, a cancellation, or any other exit that leaves it
    /// <see cref="KvTransactionStatus.Finalizing"/>.
    /// </summary>
    private async Task<Kommander.Time.HLCTimestamp> CommitAndFollowUpAsync(KvTransaction tx, CancellationToken cancellationToken)
    {
        try
        {
            return await CommitCoreAsync(tx, cancellationToken, byNode: false).ConfigureAwait(false);
        }
        finally
        {
            if (tx.Status == KvTransactionStatus.Finalizing)
                StartFinalizeFollowUp(tx);
        }
    }

    /// <summary>
    /// The commit itself (see <see cref="CommitAsync"/>). <paramref name="byNode"/> is true for an attempt
    /// of the node's follow-up: it sends one request with no retry inside, and it does not count as an
    /// attempt of the client, so a schema change that waits for the commit still sees it as left by its
    /// client until it has an outcome.
    /// </summary>
    private async Task<Kommander.Time.HLCTimestamp> CommitCoreAsync(KvTransaction tx, CancellationToken cancellationToken, bool byNode)
    {

        // An aborted transaction ends in a rollback whatever the caller asked for, as in PostgreSQL. The
        // refusal then names the statement that aborted it, so a commit that stored nothing is never
        // mistaken for one that did, and nothing is left open for the caller to clean up.
        if (tx.RollbackOnlyReason is { } rollbackOnly)
        {
            await RollbackIfNotCompletedAsync(tx, cancellationToken).ConfigureAwait(false);

            throw new CamusDBException(
                CamusDBErrorCodes.TransactionRollbackOnly,
                $"Transaction {tx.UniqueId} was aborted by a failed statement and has been rolled back: {rollbackOnly}");
        }

        // A read-only transaction must have staged no write: every write path refuses one first
        // (KvTransaction.RefusesWrites). The Serializable read-only commit below is a rollback of the
        // Kahuna transaction, so a write that got past those checks would be discarded while the
        // client is told it committed. Fail the commit and roll back instead.
        if (tx.RefusesWrites && tx.WriteCount > 0)
        {
            await RollbackIfNotCompletedAsync(tx, cancellationToken).ConfigureAwait(false);

            throw new CamusDBException(
                CamusDBErrorCodes.ReadOnlyTransaction,
                $"Transaction {tx.UniqueId} is read-only but staged a write; it has been rolled back and nothing was committed");
        }

        if (tx.TransactionId == Kommander.Time.HLCTimestamp.Zero)
        {
            // Zero-snapshot fast path: no Kahuna transaction to finalize. Covers serializable read-only
            // snapshots and a deferred-start transaction committed before its session ever opened (e.g.
            // BEGIN then COMMIT with no statement). Finalize once and untrack so a tracked transaction
            // does not linger as Active in activeTransactions; Untrack is a no-op for the untracked pure
            // snapshot, and the Active guard keeps a repeat call idempotent without flipping status.
            if (tx.Status == KvTransactionStatus.Active)
            {
                tx.Status = KvTransactionStatus.Committed;
                Untrack(tx);
            }

            // Return the minted snapshot T if available (Serializable snapshot reads),
            // otherwise return the current local HLC so RC reads also emit a usable token.
            if (!tx.ReadTimestamp.IsNull())
                return tx.ReadTimestamp;
            
            return clock?.Now() ?? Kommander.Time.HLCTimestamp.Zero;
        }

        // A COMMIT retried after the rows committed and the publish of the transaction's schema changes
        // was not confirmed: it completes the publish, never the transaction again.
        if (tx.Status == KvTransactionStatus.Committed && tx.SchemaChanges is { PublicationOutstanding: true } outstanding)
        {
            await outstanding.ResumePublicationAsync(tx, cancellationToken).ConfigureAwait(false);

            return TokenOfCommit(tx);
        }

        // A transaction that already reached a terminal outcome cannot be finalized again. A
        // Finalizing transaction is NOT terminal: it is the resume path for a commit that returned
        // the non-terminal MustRetry, so it must fall through and retry the same handle.
        if (tx.Status is KvTransactionStatus.Committed or KvTransactionStatus.RolledBack)
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionAlreadyCompleted,
                $"Transaction {tx.UniqueId} is already {tx.Status}"
            );

        // Serializable+ReadOnly transactions hold no write intents and no range locks — a lightweight
        // rollback of the empty Kahuna transaction is equivalent to commit and avoids the full 2PC
        // roundtrip. An explicit ReadCommitted+ReadOnly transaction is excluded: it takes no scan lock,
        // but an optimistic one folds its reads into the coordinator's working set for commit-time
        // validation, so it goes through the normal commit path below.
        if (tx is { IsReadOnly: true, TransactionMode: CamusTransactionMode.ReadOnly, IsolationLevel: CamusIsolationLevel.Serializable })
        {
            tx.Status = KvTransactionStatus.Committed;
            Untrack(tx);
            try
            {
                using (Diagnostics.QueryStageProfile.MeasureKahuna(Diagnostics.KahunaCallKind.Rollback))
                    await kahuna.LocateAndRollbackTransaction(tx.Handle, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort: the empty tx expires server-side on its own.
            }
            return clock?.Now() ?? tx.TransactionId;
        }

        // The wrapper of an autocommit schema statement that committed its work in DDL transactions of its
        // own. Holding no lock and no write, it has nothing to commit and no lock whose expiry the lifetime
        // check guards, so it is released like the read-only case above. Committing it instead could fail
        // on the lifetime check or on a Kahuna session reclaimed during a long statement, and report a
        // change that already took effect as failed, which a retry loop then replays.
        if (tx is { Status: KvTransactionStatus.Active, StatementCommittedApart: true, SchemaChanges: null, HoldsNoLocksOrWrites: true })
        {
            tx.Status = KvTransactionStatus.Committed;
            Untrack(tx);
            try
            {
                using (Diagnostics.QueryStageProfile.MeasureKahuna(Diagnostics.KahunaCallKind.Rollback))
                    await kahuna.LocateAndRollbackTransaction(tx.Handle, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort: the empty session expires server-side on its own.
            }
            return clock?.Now() ?? tx.TransactionId;
        }

        // Pre-finalize checks run only on the first attempt (Active). A resumed commit (Finalizing,
        // retrying its handle after a non-terminal MustRetry) has already passed them and must not be
        // diverted — least of all into the lifetime-expiry rollback below, which would abort a commit
        // that may already be in flight.
        bool firstFinalizeAttempt = tx.Status == KvTransactionStatus.Active;
        if (firstFinalizeAttempt)
        {
            // The schema lease. The node could not be reached at some time since the transaction planned
            // its first write, long enough for the schema leader to go on without it, or it cannot renew
            // its lease now. An index or a constraint may have been added that these writes do not
            // maintain, and this node may not know of it yet. Nothing has left the node, so the refusal is
            // a definite non-commit.
            if (tx.SchemaLeasePin is { } leaseEpoch && SchemaLease is { } lease && !lease.Holds(leaseEpoch))
            {
                await AbandonRefusedCommitAsync(tx, cancellationToken).ConfigureAwait(false);

                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionConflict,
                    $"Transaction {tx.UniqueId} cannot commit: this node lost contact with the cluster after the transaction " +
                    "planned its writes and cannot confirm that its schema was current; the transaction was rolled back, " +
                    "retry it from BeginAsync");
            }

            // The schema-version pin. A table this transaction read or wrote changed its row layout
            // (a column added or dropped, a column element moved state) or was dropped after the
            // statement was planned. Nothing staged has left the node, so the refusal is a definite
            // non-commit with the retryable code, and the transaction is rolled back here so a client
            // that replays from BeginAsync leaves no lock behind.
            // A transaction whose DDL changed the schema checks its pins against its own view of the
            // schema, where the tables it created or changed exist.
            string? schemaRefusal;
            bool pinsHold = tx.SchemaChanges is { } pinChanges
                ? pinChanges.TryValidateSchemaPins(tx, out schemaRefusal)
                : tx.TryValidateSchemaPins(out schemaRefusal);

            if (!pinsHold)
            {
                await AbandonRefusedCommitAsync(tx, cancellationToken).ConfigureAwait(false);

                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionConflict,
                    $"Transaction {tx.UniqueId} cannot commit: {schemaRefusal}; a schema change landed after the " +
                    "transaction planned its statements, so the transaction was rolled back, retry it from BeginAsync");
            }

            // The schema changes of the transaction: announced in the schema log, and the decision key and
            // the new layouts staged in this transaction, while it can still write. A refusal is a
            // definite non-commit.
            if (tx.SchemaChanges is { } preparing)
            {
                // The write-shape check of the gate below, made before the announcement: the announcement
                // stamps the tables the change set touches, and the pins are dropped after it.
                if (!tx.WriteShapePinsHold(out IWriteShapeSource? stampedTable))
                {
                    await AbandonRefusedCommitAsync(tx, cancellationToken).ConfigureAwait(false);

                    throw new CamusDBException(
                        CamusDBErrorCodes.TransactionConflict,
                        $"Transaction {tx.UniqueId} cannot commit: table '{stampedTable!.WriteShapeName}' gained an index or a " +
                        "constraint after the transaction wrote to it, so the staged writes do not maintain it; " +
                        "the transaction was rolled back, retry it from BeginAsync");
                }

                try
                {
                    await preparing.PrepareCommitAsync(tx, cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    await AbandonRefusedCommitAsync(tx, cancellationToken).ConfigureAwait(false);
                    throw;
                }

                if (preparing.HasChanges)
                    tx.ClearWriteShapePins();
            }

            // The write-shape fence. A table this transaction wrote gained an index or a constraint
            // after the write was planned, so the staged work is incomplete: it lacks the index entry,
            // or it never ran the constraint check. The backfill and the validation pass read
            // committed rows only, so neither can repair a commit that lands after them. The gate
            // also moves the transaction to Finalizing in the same critical section, which is what
            // lets a schema change wait for exactly the commits that passed before its stamp.
            if (!tx.TryEnterCommit(out IWriteShapeSource? changedTable))
            {
                await AbandonRefusedCommitAsync(tx, cancellationToken).ConfigureAwait(false);

                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionConflict,
                    $"Transaction {tx.UniqueId} cannot commit: table '{changedTable!.WriteShapeName}' gained an index or a " +
                    "constraint after the transaction wrote to it, so the staged writes do not maintain it; " +
                    "the transaction was rolled back, retry it from BeginAsync");
            }

            // Enforce the serializable transaction lifetime deadline before touching Kahuna. Only
            // Serializable+RW transactions acquire range locks whose TTL could expire mid-transaction;
            // ReadCommitted and Serializable+RO transactions are exempt. A Serializable+RW transaction
            // that has outlived MaxSerializableTransactionLifetimeMs is aborted here so its range locks
            // never expire while still considered "live" — that would silently break serializable
            // isolation. The staged writes/locks/session are handed to a coordinator rollback (not just
            // abandoned to the reaper); the caller then rolls back and retries from BeginAsync.
            if (tx is { IsolationLevel: CamusIsolationLevel.Serializable, TransactionMode: CamusTransactionMode.ReadWrite } &&
                tx.IsExpired(options.MaxSerializableTransactionLifetimeMs))
            {
                await AbandonRefusedCommitAsync(tx, cancellationToken).ConfigureAwait(false);

                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionLifetimeExceeded,
                    $"Serializable transaction {tx.UniqueId} exceeded the maximum lifetime " +
                    $"({options.MaxSerializableTransactionLifetimeMs} ms); roll back and retry from BeginAsync");
            }
        }

        else if (tx.SchemaChanges is { IsCommitPrepared: false })
        {
            // A finalize that resumes without a prepared change set resumes a rollback that was cut off.
            // Committing it would keep the rows and drop the schema changes they belong to.
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionAlreadyCompleted,
                $"Transaction {tx.UniqueId} is being rolled back; retry ROLLBACK on the same transaction");
        }
        else if (!byNode && tx.RollbackRequested)
        {
            // A rollback was asked for and has no outcome yet. The node goes on with it, so a commit
            // request sent now could meet a transaction that is half rolled back.
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionAlreadyCompleted,
                $"Transaction {tx.UniqueId} is being rolled back; retry ROLLBACK on the same transaction");
        }

        // Install the finalize fence locally: from here the transaction is no longer Active, so a
        // stray data operation is rejected (see KvTransaction.EnsureSessionStartedAsync), and a
        // concurrent/duplicate finalize sees a non-Active status. The status only advances to a
        // terminal value once Kahuna returns one.
        tx.Status = KvTransactionStatus.Finalizing;

        // Also for a commit that the client resumes: a schema change that waits for this commit sees that
        // an attempt works on it again. An attempt of the node does not count: it can take as long as the
        // other node stays out of reach, and the schema change must not wait for that.
        if (!byNode)
            tx.NoteFinalizeAttemptStarted();

        // Cache invalidation protocol — gate write path. The keys to invalidate come from the frozen
        // working set of the coordinator, which is the set that the commit below finalizes
        // (TryCloseServerWorkingSetAsync). Without it the written tables stand in for the keys. The
        // results that the write makes stale are held, so a concurrent probe does not serve one, and the
        // gate refuses the results of the statements that run now.
        Cache.CommitCacheFence? cacheFence = null;

        // Finalize outcome semantics (Kahuna coordinator contract):
        //   Committed  → terminal success.
        //   MustRetry  → NON-terminal: the outcome is not known yet (leadership flip mid-finalize, an
        //                in-progress drain, or a durable decision not yet Completed). Retry the SAME
        //                handle; never fabricate a rollback and never replay the business operation —
        //                the write may already have committed, so a replay could double-apply.
        //   Aborted    → terminal, definite non-commit (conflict/deadline). The write did NOT commit,
        //                so replaying from BeginAsync is safe → surfaced as CADB0502 (retryable).
        //   Errored    → the handle is unknown/expired and the outcome is unavailable. Do NOT
        //                reinterpret it as a conflict (no auto-replay) → surfaced as CADB0501.
        //
        // The result cache splits these on a different axis — "could this write be visible?" rather
        // than "did it commit?". Committed and Errored evict the results of the write, because the
        // coordinator can apply a commit and still fail to report it. MustRetry-exhausted keeps the fence
        // open on the transaction until an attempt or a rollback finds the outcome, because the write can
        // still land later. Only Aborted (and a failure raised before any commit request) gives the cached
        // entries back. Over-evicting costs a re-execution; under-evicting serves rows that predate a
        // committed write.
        KeyValueResponseType result = KeyValueResponseType.MustRetry;
        Kommander.Time.HLCTimestamp commitTimestamp = Kommander.Time.HLCTimestamp.Zero;

        // Cache-fencing discriminator: set the instant the first commit request leaves this node.
        // Before it, this attempt asked nothing to commit. After it, the outcome may be unknown — the
        // write can have landed while its response was lost — and the fence must stay. An earlier attempt
        // can have sent one too (KvTransaction.CommitRequestIssued). See CachePublishGate's write order.
        bool commitRequestIssued = false;

        int commitAttempts = 0;

        // The coordinator names the check that refused the last attempt (a conflict, the decision
        // deadline, an exhausted prepare, a lost lock, settlement lag, ...) beside the response type.
        // Kept for the messages below, so a refusal can be read from the exception instead of from
        // the coordinator's log or counters.
        CommitRefusalClass lastRefusal = CommitRefusalClass.None;
        string? lastReason = null;

        // Set right before the schema changes hear about the outcome. An exception that leaves this method
        // without that call (a cancellation, a domain error of the request, a failed close of the working
        // set) is handled for them in the finally block.
        bool schemaOutcomeReported = false;

        // One timer for the close and the commit. Together they have one retry budget, because the client
        // waits for one COMMIT and its timeout is set for one budget.
        ValueStopwatch finalizeTimer = ValueStopwatch.StartNew();
        long closeMs = 0;

        try
        {
            if (_cache is not null && !tx.IsReadOnly)
            {
                cacheFence = Cache.CommitCacheFence.Mark(
                    _cache, tx, await TryCloseServerWorkingSetAsync(tx, cancellationToken).ConfigureAwait(false));

                // An earlier attempt left the same write open. After the new fence, so the write always has one.
                tx.OpenCacheFence?.NotCommitted();
                tx.OpenCacheFence = null;

                closeMs = finalizeTimer.GetElapsedMilliseconds();
            }

            // Time the Kahuna 2PC commit itself — this is the span dominated by WAL fsync latency, so the
            // commit duration metric makes a slow commit (e.g. native fsync cost) directly observable.
            // Started after the close of the working set, which has a metric of its own.
            ValueStopwatch commitTimer = ValueStopwatch.StartNew();
            using System.Diagnostics.Activity? commitSpan =
                Diagnostics.ServerDiagnostics.StartSpan(Diagnostics.ServerDiagnostics.Spans.Commit);

            try
            {
                for (int attempt = 0; ; attempt++)
                {
                    // The coordinator owns the working set: every confirmed write and exclusive point lock
                    // was folded server-side as the operation completed, so commit supplies only the routing
                    // handle.
                    // A caller that is gone before the request is sent leaves a transaction that nothing
                    // was asked to commit: the cache keeps its entries, and the node rolls the
                    // transaction back when it follows it up. Passing the cancelled token to the call
                    // would end the same way for the caller, with the request counted as sent.
                    cancellationToken.ThrowIfCancellationRequested();

                    commitRequestIssued = true;
                    tx.NoteCommitRequestIssued();
                    commitAttempts++;

                    Diagnostics.QueryStageProfile.KahunaScope commitCall = Diagnostics.QueryStageProfile.MeasureKahuna(Diagnostics.KahunaCallKind.Commit);
                    TransactionCommitAnswer answer = await kahuna.LocateAndCommitTransaction(
                            tx.Handle,
                            cancellationToken
                        ).ConfigureAwait(false);
                    commitCall.Dispose();

                    result = answer.Type;
                    commitTimestamp = answer.CommitTimestamp;
                    string? anchor = answer.RecordAnchorKey;
                    lastRefusal = answer.Refusal;
                    lastReason = answer.Reason;

                    // Fold the coordinator's canonical record anchor onto the handle the moment it is known —
                    // including alongside a non-terminal MustRetry — so a finalize retried after the live
                    // coordinator session is lost still routes to the durable decision rather than returning
                    // an unknown Errored. No-op (stays null) on the best-effort path.
                    tx.CaptureRecordAnchor(anchor);

                    if (result != KeyValueResponseType.MustRetry)
                        break;

                    // The follow-up paces its own attempts, and each one holds the transaction's gate.
                    if (byNode)
                        break;

                    if (!await DelayBeforeFinalizeRetryAsync(attempt, finalizeTimer, cancellationToken).ConfigureAwait(false))
                        break;

                    // The lease ran out while the commit had no outcome: the schema leader may go on
                    // without this node from now on, so the request is not sent again from here. The
                    // outcome stays unresolved, as when the attempts are used up.
                    if (tx.SchemaLeasePin is { } leaseEpochNow && SchemaLease is { } leaseNow && !leaseNow.Holds(leaseEpochNow))
                        break;
                }
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (CamusDBException)
            {
                throw;
            }
            catch (Exception ex)
            {
                // A transport or unexpected fault thrown AFTER the commit request left this node (a
                // Kahuna internode RpcException when the coordinator's node dies mid-commit, a routing
                // failure, anything unmapped) says nothing about the transaction's outcome: the commit
                // may already be durable. Letting the raw exception escape surfaced it to clients as a
                // definite-looking generic error (CADB0000), and a commit that HAD landed was then
                // journalled as failed — observed as a leaked write in the fault-injection soaks. The
                // truthful contract is the same as the MustRetry-exhausted branch below: the outcome is
                // unresolved, the transaction stays Finalizing and tracked, and the caller must retry
                // the SAME commit on the SAME handle (never replay the operation). The finally block
                // leaves the cache fence open, as for any unresolved outcome.
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionFinalizeUnresolved,
                    $"Transaction {tx.UniqueId} commit outcome is unknown after {commitAttempts} attempt(s) " +
                    $"over {DescribeFinalizeTime(finalizeTimer, closeMs)} ({ex.GetType().Name}: {ex.Message}); " +
                    "retry COMMIT on the same transaction (do not re-run the operation)");
            }

            if (result == KeyValueResponseType.Committed)
            {
                tx.Status = KvTransactionStatus.Committed;

                // Kahuna answers zero for a commit that wrote no persistent key. Every committed
                // answer of one durable commit carries the same value, also one answered from the
                // transaction record on a retry after the coordinator lost the session.
                tx.CommitTimestamp = commitTimestamp;

                // The histogram takes the fractional duration. A whole-millisecond value truncates every
                // sample, which lowers the mean by about half a millisecond.
                double committedElapsedMs = commitTimer.GetElapsedTime().TotalMilliseconds;

                Diagnostics.ServerDiagnostics.RecordCommitDuration(
                    Diagnostics.ServerDiagnostics.Tags.Outcome.Ok,
                    committedElapsedMs
                );

                Diagnostics.ServerDiagnostics.RecordStagedMutations(tx.MutationCount);
                if (lifecycleLogger.IsEnabled(LogLevel.Debug))
                {
                    long elapsedMs = finalizeTimer.GetElapsedMilliseconds();
                    Log.LogTransactionCommitted(lifecycleLogger, tx.UniqueId, elapsedMs, closeMs);
                }

                // Removes the cached results of the write. A commit that names no time is fenced as one
                // that could have landed until now.
                cacheFence?.Committed(commitTimestamp.IsNull() ? FenceTimeOfUnknownCommit() : commitTimestamp);

                Untrack(tx);

                // Publishes the schema changes. After the KV commit, so the change becomes visible together
                // with the data and never before it.
                schemaOutcomeReported = true;
                if (tx.SchemaChanges is { } committedChanges)
                    await committedChanges.OnCommitOutcomeAsync(tx, SchemaChangesCommitOutcome.Committed).ConfigureAwait(false);

                return TokenOfCommit(tx);
            }

            if (result == KeyValueResponseType.MustRetry)
            {
                // Non-terminal: outcome unknown, coordinator session still live. Leave the transaction
                // Finalizing and TRACKED, and leave the coordinator-owned locks in place — the caller
                // must retry the SAME commit on the SAME handle.
                //
                // The cache fence stays open (see the finally block). The coordinator can apply a commit
                // and still lose the response, so the data may already be readable on this node, and it
                // can also apply the commit after this call returned.
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionFinalizeUnresolved,
                    $"Transaction {tx.UniqueId} commit outcome is not yet resolved after {commitAttempts} attempts " +
                    $"over {DescribeFinalizeTime(finalizeTimer, closeMs)} ({DescribeRefusal(lastRefusal, lastReason, "no refusal reported")}); " +
                    "retry COMMIT on the same transaction (do not re-run the operation)"
                );
            }

            // Terminal, non-committing outcome (Aborted / Errored / unexpected): the transaction is
            // now dead. Mark it rolled back, drop the cache mark, and untrack. The coordinator's
            // finalize already released the working set (point + range locks, read snapshots).
            tx.Status = KvTransactionStatus.RolledBack;

            // Aborted is a definite non-commit, so the cached results stay. Errored (and any unexpected
            // response) means the coordinator session is gone and the outcome is unavailable — the write
            // may have landed, so its results are evicted exactly as for a commit.
            if (result == KeyValueResponseType.Aborted)
                cacheFence?.NotCommitted();
            else
                cacheFence?.OutcomeUnknown(FenceTimeOfUnknownCommit());

            Untrack(tx);

            // Aborted is a definite non-commit, so the change set is aborted. Errored leaves the outcome
            // unknown, and the decision key settles it through the resolver.
            schemaOutcomeReported = true;
            if (tx.SchemaChanges is { } endedChanges)
                await endedChanges.OnCommitOutcomeAsync(
                    tx,
                    result == KeyValueResponseType.Aborted ? SchemaChangesCommitOutcome.Aborted : SchemaChangesCommitOutcome.Unknown
                ).ConfigureAwait(false);

            // Only Aborted is a definite non-commit. After Errored the rows can be committed, so the table
            // they belong to must stay.
            if (result == KeyValueResponseType.Aborted)
                await RunAbortCompensationAsync(tx).ConfigureAwait(false);

            // Aborted = definite non-commit (conflict/deadline). Nothing was committed, so replaying
            // the whole operation from a fresh BeginAsync is safe → CADB0502 (retried by
            // SerializableRetryHelper for autocommit statements). The message carries the refusal class
            // and reason the coordinator reported, beside what this side knows: the size of the staged
            // work and how long the finalize ran.
            if (result == KeyValueResponseType.Aborted)
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionConflict,
                    $"Transaction {tx.UniqueId} commit of {tx.MutationCount} staged mutation(s) was aborted by the coordinator " +
                    $"after {DescribeFinalizeTime(finalizeTimer, closeMs)} and {commitAttempts} attempt(s) " +
                    $"({DescribeRefusal(lastRefusal, lastReason, "conflict or deadline")}); " +
                    "retry the operation from BeginAsync"
                );

            // Errored / anything else: the coordinator session is gone and the outcome is unavailable.
            // Do NOT reinterpret it as a conflict (no auto-replay) — surface it as a non-retryable error.
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionAlreadyCompleted,
                $"Transaction {tx.UniqueId} commit returned {result} ({DescribeRefusal(lastRefusal, lastReason, "no refusal reported")}); " +
                "the coordinator session is gone and the outcome is unavailable"
            );
        }
        finally
        {
            // First, before the awaits below: when this attempt leaves the commit without an outcome,
            // the schema changes that wait for it must learn that nothing works on it any more.
            if (!byNode)
                tx.NoteFinalizeAttemptEnded();

            // Every exit without an outcome. When no commit request ever left this node, nothing can have
            // landed and the cached results stay. Otherwise the fence stays open on the transaction, and
            // the follow-up, a retried COMMIT or a ROLLBACK ends it (KvTransaction.OpenCacheFence).
            if (cacheFence is { IsOpen: true })
            {
                if (tx.CommitRequestIssued)
                    tx.OpenCacheFence = cacheFence;
                else
                    cacheFence.NotCommitted();
            }

            // Every exit without an outcome: the transaction stays Finalizing, and a COMMIT retried on the
            // same handle resumes it. Until then, and if the client never comes back, the schema changes
            // are the resolver's to decide, and the DDL lock must not wait for either. Without a commit
            // request the commit did not land, so a ROLLBACK that follows may still abort them itself.
            if (!schemaOutcomeReported && tx.SchemaChanges is { } undecidedChanges)
            {
                if (commitRequestIssued)
                    await undecidedChanges.OnCommitOutcomeAsync(tx, SchemaChangesCommitOutcome.Unknown).ConfigureAwait(false);
                else
                    await undecidedChanges.ReleaseAsync(tx).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// The commit time that the result cache assumes for a write whose commit time is not known: a new
    /// reading of the local clock, which is above every snapshot this node chose before. A result read
    /// at one of those snapshots can lack the write and is then not stored. Zero when no local clock is
    /// attached; every read of such a manager is of the latest committed values.
    /// </summary>
    private Kommander.Time.HLCTimestamp FenceTimeOfUnknownCommit() =>
        clock?.Now() ?? Kommander.Time.HLCTimestamp.Zero;

    /// <summary>
    /// The refusal the coordinator reported for a commit answer, as message text: the class and, when
    /// the coordinator gave one, its reason; <paramref name="whenNone"/> when the answer carried no
    /// class (an older node, or an answer that was not a refusal).
    /// </summary>
    private static string DescribeRefusal(CommitRefusalClass refusal, string? reason, string whenNone)
    {
        if (refusal == CommitRefusalClass.None)
            return whenNone;

        return string.IsNullOrEmpty(reason) ? refusal.ToString() : $"{refusal}: {reason}";
    }

    /// <summary>
    /// Ends a transaction whose commit was refused before any commit request left this node: the
    /// lifetime deadline, or the write-shape fence. Nothing was asked to commit, so the outcome is a
    /// definite non-commit and the caller can replay from <see cref="BeginAsync"/>.
    ///
    /// <para>The staged writes, the locks and the session are handed to a coordinator rollback and not
    /// left to the reaper: a replay of the same statement would otherwise wait on the locks of its own
    /// earlier attempt. The rollback is best effort; if it stays unresolved, the session's own timeout
    /// is the backstop. A cleanup failure never masks the refusal the caller must see.</para>
    /// </summary>
    private async Task AbandonRefusedCommitAsync(KvTransaction tx, CancellationToken cancellationToken)
    {
        tx.Status = KvTransactionStatus.Finalizing;

        try
        {
            // With schema changes the rollback is sent even when the caller cancelled: the session holds the
            // lock of the change set's decision key, which the abort below and the resolver need.
            await RollbackHandleWithRetryAsync(tx, tx.SchemaChanges is null ? cancellationToken : CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Never let cleanup mask the error the caller must see.
        }

        tx.Status = KvTransactionStatus.RolledBack;

        Untrack(tx);

        if (tx.SchemaChanges is { } refusedChanges)
            await refusedChanges.DiscardAsync(tx).ConfigureAwait(false);

        await RunAbortCompensationAsync(tx).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs the action that undoes the part of a statement that committed apart from
    /// <paramref name="tx"/> (<see cref="KvTransaction.SetAbortCompensation"/>), if one is set.
    ///
    /// <para>Call it only after a definite non-commit, and only after the transaction is terminal and
    /// untracked: the action is a schema change, and one that waits for commits in flight must not wait
    /// on this transaction. A failure is logged and never thrown, so it cannot mask the outcome the
    /// caller must see. The action reports what it left behind itself.</para>
    /// </summary>
    private async Task RunAbortCompensationAsync(KvTransaction tx)
    {
        if (tx.TakeAbortCompensation() is not { } compensation)
            return;

        try
        {
            await compensation().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Transaction {TransactionId} ended without committing, and undoing its statement's committed schema change failed", tx.UniqueId);
        }
    }

    /// <summary>
    /// The schema lease of the database this manager belongs to, set by its descriptor; null for a
    /// manager without one (tests that build a manager alone). See <see cref="Storage.Kv.NodeSchemaLease"/>.
    /// </summary>
    internal Storage.Kv.NodeSchemaLease? SchemaLease { get; set; }

    /// <summary>
    /// Finds the commits in flight on this node that wrote one of <paramref name="tables"/> under a
    /// write-shape epoch earlier than <paramref name="epoch"/>, and returns the wait for them
    /// (<see cref="CommitDrain"/>): <see cref="CommitDrain.Settled"/> completes when each of them has a
    /// terminal outcome. Returns null when there is none, which is the usual case, so the caller pays
    /// no task.
    ///
    /// <para><b>Call it after the tables were stamped with <paramref name="epoch"/>, never before.</b>
    /// The stamp refuses every commit that reaches its gate later
    /// (<see cref="KvTransaction.TryEnterCommit"/>). This method covers the other half: the commits
    /// that passed the gate before the stamp. Their rows are not visible yet and can still land, so a
    /// backfill or a validation pass that reads the table now would miss them.</para>
    ///
    /// <para><b>Only commits are waited for, not open transactions.</b> An open transaction that
    /// planned its writes before the stamp is refused when it commits, however late that is, so a
    /// schema change never waits on an idle client.</para>
    ///
    /// <para><b>The wait for one commit is bounded by the life of its session.</b> A commit that
    /// returned the non-terminal <c>MustRetry</c> stays in flight until the client resumes it, and a
    /// client can leave for good. Past the session ceiling plus the coordinator's reclaim grace
    /// (<see cref="Config.KahunaSessionLifetime"/>) nothing that the session started can still
    /// arrive, so the commit is counted as settled although it has no outcome here. Without the
    /// bound, one abandoned commit would hold back for good every schema change that reads a table it
    /// wrote. With the default settings the bound is over an hour
    /// (<see cref="CommitSettledAgeMs"/>), so the caller must not hold back anything else behind this
    /// task: the node reports it as a fence on <paramref name="tables"/> and reports its applied schema
    /// version at once. A caller that cannot wait that long bounds the wait itself. The task ends
    /// early, as cancelled, when this manager is disposed.</para>
    ///
    /// <para><b>A commit that its client left is reported.</b> <see cref="CommitDrain.Stalled"/>
    /// completes when every commit the wait still has returned to its client without an outcome and
    /// no attempt of it runs. The wait can then end only when a client asks again or a session ends,
    /// so a gate that needs it gives up at once and holds nothing for its whole timeout.</para>
    /// </summary>
    internal CommitDrain? WaitForCommitsPlannedBeforeAsync(IReadOnlyList<IWriteShapeSource> tables, long epoch)
    {
        List<KvTransaction>? pending = null;

        foreach (KvTransaction tx in activeTransactions.Values)
        {
            if (tx.IsCommitInFlightPlannedBefore(tables, epoch))
                (pending ??= []).Add(tx);
        }

        if (pending is null)
            return null;

        // No continuation runs on the thread that completes it: that thread is the wait loop below.
        TaskCompletionSource stalled = new(TaskCreationOptions.RunContinuationsAsynchronously);

        return new CommitDrain(WaitUntilFinalizedAsync(pending, stalled), stalled.Task);
    }

    /// <summary>
    /// How long a commit must have been without a running attempt before a schema change counts it as
    /// left without an outcome (<see cref="KvTransaction.IsCommitLeftWithoutOutcome"/>). A client that
    /// follows the retry contract sends <c>COMMIT</c> again well inside this time.
    /// </summary>
    internal const int CommitLeftWithoutOutcomeGraceMs = 1_000;

    /// <summary>
    /// The transaction age past which a commit in flight can no longer land anything: the session
    /// ceiling plus the coordinator's reclaim grace. The ceiling is the larger of the node's session
    /// clamp (300 s) and <see cref="CamusDBOptions.MaxSerializableTransactionLifetimeMs"/> (1 hour by
    /// default), so the age is 3,630 s with the default settings. The operator's
    /// <see cref="CamusDBOptions.AbandonedTransactionReleaseAfterMs"/> is used when it is positive,
    /// which is how a test compresses the timeline. When that setting disables the release of
    /// abandoned holdings, the derived age still applies here: the bound is a fact about sessions,
    /// not a part of that release. Read on every pass, so a runtime change of the options applies.
    /// </summary>
    private long CommitSettledAgeMs() =>
        Config.KahunaSessionLifetime.AbandonedReleaseAgeMs(options)
        ?? (long)Config.KahunaSessionLifetime.MaxSessionTimeoutMs(
               options.Kahuna.MaxTransactionTimeoutMs ?? Config.KahunaSessionLifetime.NodeDefaultMaxTransactionTimeoutMs,
               options.MaxSerializableTransactionLifetimeMs)
           + Config.KahunaSessionLifetime.CoordinatorReclaimGraceMs;

    private async Task WaitUntilFinalizedAsync(List<KvTransaction> pending, TaskCompletionSource stalled)
    {
        int delayMs = 1;

        while (true)
        {
            long settledAgeMs = CommitSettledAgeMs();
            bool everyOneLeft = true;

            for (int i = pending.Count - 1; i >= 0; i--)
            {
                KvTransaction tx = pending[i];

                // No session clock means no session, and a transaction without one staged nothing.
                if (!tx.IsCommitInFlight || tx.AgeMs is not { } ageMs || ageMs >= settledAgeMs)
                    pending.RemoveAt(i);
                else if (!tx.IsCommitLeftWithoutOutcome(CommitLeftWithoutOutcomeGraceMs))
                    everyOneLeft = false;
            }

            if (pending.Count == 0)
                return;

            // Every commit this wait still has was left by its client. Said once and never taken back:
            // a commit that resumes ends the wait with its outcome.
            if (everyOneLeft)
                stalled.TrySetResult();

            if (Volatile.Read(ref disposed) != 0)
                throw new OperationCanceledException("The transaction manager was disposed while a schema change waited for commits in flight");

            await Task.Delay(delayMs).ConfigureAwait(false);
            delayMs = Math.Min(delayMs * 2, 50);
        }
    }

    /// <summary>
    /// Closes the transaction's coordinator session to new registrations and returns the modified keys of
    /// the <b>frozen working set</b>, the exact set that the following commit finalizes. Null when the
    /// coordinator did not answer with a set. The keys serve the result cache only: with them a commit
    /// evicts no more results than it made stale (<see cref="Cache.CommitCacheFence"/>).
    ///
    /// <para><b>Sent once.</b> A <c>MustRetry</c> means that the session did not drain in time, or that the
    /// node that can hold it does not answer. The second case lasts as long as that node is out of reach. The
    /// commit gives an answer in both cases without the close, and the cache has the written tables to go by,
    /// so the client does not wait for a second try.</para>
    ///
    /// <para>The close shares the finalize slot with the commit and does <b>not</b> decide the transaction:
    /// it leaves the session <see cref="KvTransactionStatus.Finalizing"/>, and a later commit finalizes the
    /// same stored snapshot (repeated closes return it). The frozen record anchor is folded onto the handle
    /// here, so it is known before the first commit.</para>
    /// </summary>
    private async Task<List<(string key, KeyValueDurability durability)>?> TryCloseServerWorkingSetAsync(
        KvTransaction tx, CancellationToken cancellationToken)
    {
        ValueStopwatch closeTimer = ValueStopwatch.StartNew();

        (KeyValueResponseType result, TransactionWorkingSet? snapshot) = await kahuna.LocateAndCloseTransaction(
            tx.CoordinatorKey, tx.TransactionId, cancellationToken).ConfigureAwait(false);

        bool answered = result == KeyValueResponseType.Set && snapshot is not null;

        Diagnostics.ServerDiagnostics.RecordTransactionCloseDuration(
            answered ? Diagnostics.ServerDiagnostics.Tags.CloseResult.Answered : Diagnostics.ServerDiagnostics.Tags.CloseResult.Unanswered,
            closeTimer.GetElapsedTime().TotalMilliseconds);

        if (!answered)
            return null;

        tx.CaptureRecordAnchor(snapshot!.RecordAnchorKey);

        List<(string key, KeyValueDurability durability)> serverKeys = new(snapshot.ModifiedKeys.Count);

        foreach (KeyValueTransactionModifiedKey k in snapshot.ModifiedKeys)
            serverKeys.Add((k.Key ?? string.Empty, k.Durability));

        return serverKeys;
    }

    /// <summary>
    /// The time a COMMIT took so far, for its error messages. It names the part that the close of the
    /// session took, because a node that is out of reach shows there first.
    /// </summary>
    private static string DescribeFinalizeTime(ValueStopwatch finalizeTimer, long closeMs) =>
        $"{finalizeTimer.GetElapsedMilliseconds()} ms (session close: {closeMs} ms)";

    /// <summary>
    /// Rolls back the transaction via Kahuna, releasing all acquired locks.
    ///
    /// <para>A rollback that returns <c>CADB0509</c> has no outcome yet. The node then finishes it
    /// (<see cref="FollowUpFinalizeAsync"/>), and a ROLLBACK sent again after that returns at once.</para>
    /// </summary>
    public async Task RollbackAsync(KvTransaction tx, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(tx);

        if (tx.FinalizeResumeGate is not { } resumeGate)
        {
            await RollbackAndFollowUpAsync(tx, cancellationToken).ConfigureAwait(false);
            return;
        }

        await resumeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            // The node rolled the transaction back since the client last asked: that is the answer.
            if (tx.Status == KvTransactionStatus.RolledBack && tx.TryGetOutcomeFoundByNode(out _, out _))
                return;

            await RollbackAndFollowUpAsync(tx, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            resumeGate.Release();
        }
    }

    /// <summary>One attempt of the client to roll back; see <see cref="CommitAndFollowUpAsync"/>.</summary>
    private async Task RollbackAndFollowUpAsync(KvTransaction tx, CancellationToken cancellationToken)
    {
        try
        {
            await RollbackCoreAsync(tx, cancellationToken, byNode: false).ConfigureAwait(false);
        }
        finally
        {
            if (tx.Status == KvTransactionStatus.Finalizing)
                StartFinalizeFollowUp(tx);
        }
    }

    /// <summary>The rollback itself (see <see cref="RollbackAsync"/>); <paramref name="byNode"/> as for <see cref="CommitCoreAsync"/>.</summary>
    private async Task RollbackCoreAsync(KvTransaction tx, CancellationToken cancellationToken, bool byNode)
    {

        if (tx.TransactionId == Kommander.Time.HLCTimestamp.Zero)
        {
            // Zero-snapshot read-only fast path: no Kahuna transaction to roll back. Finalize once and
            // untrack so a tracked snapshot / never-started deferred transaction does not linger as
            // Active; Untrack is a no-op for the untracked pure snapshot, and the Active guard keeps a
            // repeat call idempotent without flipping status.
            if (tx.Status == KvTransactionStatus.Active)
            {
                tx.Status = KvTransactionStatus.RolledBack;
                Untrack(tx);
            }
            return;
        }

        // Terminal transactions cannot be rolled back again; a Finalizing transaction is the resume
        // path for a rollback that returned the non-terminal MustRetry and must fall through to retry.
        if (tx.Status is KvTransactionStatus.Committed or KvTransactionStatus.RolledBack)
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionAlreadyCompleted,
                $"Transaction {tx.UniqueId} is already {tx.Status}"
            );

        // Whether this rollback is the transaction's first finalize, read before the fence below
        // overwrites the status. It gates the release-by-mirror fallback: a transaction that never
        // began a commit cannot have a prepared intent anywhere, because only a commit prepares one.
        // Releasing a prepared intent would discard the only route to a value that may already be
        // committed, so the fallback must never run for a transaction that could own one.
        //
        // Deliberately conservative in one case: a rollback resumed after an unresolved earlier
        // rollback arrives here already Finalizing, and gets no fallback even though nothing ever
        // prepared for it. The status alone cannot tell that resume apart from a resumed commit, and
        // withholding a release costs a wedge that the storage node still expires, while releasing a
        // prepared intent would cost a committed write.
        bool firstFinalize = tx.Status == KvTransactionStatus.Active;

        // Install the finalize fence but do NOT mark terminal or untrack yet: the client-visible
        // outcome must reflect what the coordinator actually returns. Rollback only reports RolledBack
        // once every intent-bearing release is acknowledged; until then it returns MustRetry, and the
        // handle must stay valid so the SAME rollback can be retried (marking RolledBack early and
        // dropping the entry — the previous behaviour — reported success while intents could remain and
        // left the caller unable to retry the handle Kahuna still expects).
        tx.Status = KvTransactionStatus.Finalizing;
        tx.NoteRollbackRequested(byClient: !byNode);
        if (!byNode)
            tx.NoteFinalizeAttemptStarted();

        ValueStopwatch rollbackTimer = ValueStopwatch.StartNew();

        // The coordinator rolls back from its own working set (staged writes and folded point locks);
        // the client supplies only the routing handle.
        KeyValueResponseType result = KeyValueResponseType.MustRetry;
        int attempts;
        long retryElapsedMs;
        try
        {
            (result, attempts, retryElapsedMs) = await RollbackHandleWithRetryAsync(tx, cancellationToken, retry: !byNode).ConfigureAwait(false);
        }
        finally
        {
            if (!byNode)
                tx.NoteFinalizeAttemptEnded();

            // A rollback with no outcome, or one that was cut off, can be the client's last word. The DDL
            // lock does not wait for a retry; the schema changes of the transaction can never commit from
            // here, and a retried ROLLBACK, the resolver or the coordinator's resume removes them.
            if (result == KeyValueResponseType.MustRetry && tx.SchemaChanges is { } heldChanges)
                await heldChanges.ReleaseAsync(tx).ConfigureAwait(false);
        }

        if (result == KeyValueResponseType.MustRetry)
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionFinalizeUnresolved,
                $"Transaction {tx.UniqueId} rollback outcome is not yet resolved after {attempts} attempts " +
                $"over {retryElapsedMs} ms; retry ROLLBACK on the same transaction"
            );

        if (result == KeyValueResponseType.Committed && tx.CommitRequestIssued)
        {
            // A commit request was sent before this rollback and its outcome was not known. The
            // coordinator answers that the commit took effect, so the transaction is committed and the
            // rollback changes nothing. The commit is finished here as a COMMIT sent again would finish
            // it: the answer of the commit request carries the commit timestamp, which the publish of
            // the schema changes and the causal token need. An answer with no outcome leaves the
            // transaction as it was, and the next attempt meets the same answer.
            await CommitCoreAsync(tx, cancellationToken, byNode: true).ConfigureAwait(false);

            throw new CamusDBException(
                CamusDBErrorCodes.TransactionAlreadyCompleted,
                $"Transaction {tx.UniqueId} is committed: the COMMIT sent before this rollback took effect");
        }

        // Errored is the coordinator-unknown outcome: no session, no retained outcome, no durable
        // record to consult. It released nothing, because the working set it finalizes from died with
        // the session — so whatever this transaction planted is still at the participants unless the
        // client replays it from its own key mirror.
        if (result == KeyValueResponseType.Errored && firstFinalize)
            await ReleaseMirroredHoldingsAsync(tx, cancellationToken).ConfigureAwait(false);

        // A commit attempt before this rollback can have left the cache fence open. The answer of the
        // rollback is its outcome; Errored knows nothing about the write.
        if (tx.OpenCacheFence is { } openFence)
        {
            tx.OpenCacheFence = null;

            if (result == KeyValueResponseType.Errored)
                openFence.OutcomeUnknown(FenceTimeOfUnknownCommit());
            else
                openFence.NotCommitted();
        }

        // RolledBack, Aborted (a definite non-committing outcome — for a rollback request that is the
        // intended result), or Errored (the handle is unknown/expired, so the session is already gone
        // and there is nothing left to undo): all terminal and non-committing. Terminal in every case,
        // including after the release pass above — a coordinator that does not know the transaction
        // will never know it, so re-issuing the same rollback can only repeat the same answer.
        tx.Status = KvTransactionStatus.RolledBack;

        if (lifecycleLogger.IsEnabled(LogLevel.Debug))
        {
            long elapsedMs = rollbackTimer.GetElapsedMilliseconds();
            Log.LogTransactionFinalized(lifecycleLogger, "rolled back", tx.UniqueId, elapsedMs);
        }

        Untrack(tx);

        // Drops the private schema and frees the DDL lock. A change set already announced as pending is
        // aborted, unless an earlier commit attempt left the KV outcome unknown.
        if (tx.SchemaChanges is { } rolledBackChanges)
            await rolledBackChanges.DiscardAsync(tx).ConfigureAwait(false);

        // A first finalize means no commit request was ever sent, so nothing of this transaction can be
        // committed. A rollback that resumes a finalize cannot tell that, so it leaves the change alone.
        if (firstFinalize)
            await RunAbortCompensationAsync(tx).ConfigureAwait(false);
    }

    /// <summary>
    /// Issues <c>LocateAndRollbackTransaction</c> on the transaction's handle, retrying the
    /// coordinator's non-terminal <see cref="KeyValueResponseType.MustRetry"/> a bounded number of
    /// times with capped back-off. Returns the final coordinator outcome — the caller decides whether
    /// a persistent <c>MustRetry</c> is surfaced (explicit rollback) or swallowed (best-effort cleanup
    /// such as the lifetime-expiry abort). Retrying the same handle is exactly what the coordinator
    /// contract requires: rollback returns <c>MustRetry</c> until every intent-bearing release is
    /// acknowledged, and only then <c>RolledBack</c>. With <paramref name="retry"/> false it sends one
    /// request, for the node's follow-up, which paces its own attempts. The answer is <c>Committed</c>
    /// when a commit request that was sent before took effect.
    /// </summary>
    private async Task<(KeyValueResponseType Result, int Attempts, long ElapsedMs)> RollbackHandleWithRetryAsync(
        KvTransaction tx, 
        CancellationToken cancellationToken,
        bool retry = true
    )
    {
        KeyValueResponseType result = KeyValueResponseType.MustRetry;
        ValueStopwatch rollbackRetryTimer = ValueStopwatch.StartNew();
        int attempts = 0;

        for (int attempt = 0; ; attempt++)
        {
            attempts++;
            using (Diagnostics.QueryStageProfile.MeasureKahuna(Diagnostics.KahunaCallKind.Rollback))
                result = await kahuna.LocateAndRollbackTransaction(tx.Handle, cancellationToken).ConfigureAwait(false);

            if (result != KeyValueResponseType.MustRetry || !retry)
                break;

            if (!await DelayBeforeFinalizeRetryAsync(attempt, rollbackRetryTimer, cancellationToken).ConfigureAwait(false))
                break;
        }

        return (result, attempts, rollbackRetryTimer.GetElapsedMilliseconds());
    }

    /// <summary>
    /// Keys released per request in the release-by-mirror pass. A transaction that wrote a large batch
    /// mirrors hundreds of thousands of keys; one request per key would make a reaper sweep crawl,
    /// while one request for all of them would build a message no transport wants to carry. The
    /// storage layer groups a chunk by partition leader and releases the groups in parallel, so a
    /// chunk of this size is one round trip per leader rather than one per key.
    /// </summary>
    private const int MirroredReleaseChunkSize = 256;

    /// <summary>
    /// Attempts per chunk before its still-unreleased keys are abandoned to the storage node's own
    /// expiry. The retry covers the transient answer — a partition whose leader is mid-election —
    /// which clears in the time a couple of back-offs take. Anything that survives that is not
    /// transient, and this is a best-effort pass on an already-terminal transaction: spinning here
    /// would stall the reaper sweep that all the other abandoned transactions are queued behind.
    /// </summary>
    private const int MirroredReleaseMaxAttempts = 3;

    /// <summary>
    /// Releases the holdings of a transaction whose coordinator session is unknown, using the
    /// client-side modified-key mirror as the key list.
    ///
    /// <para><b>Why this exists.</b> A rollback that resolves to the coordinator-unknown outcome
    /// releases nothing: the coordinator finalizes from a working set that died with the session. The
    /// staged writes and point locks the transaction planted stay at the participants, where an
    /// undecided foreign intent blocks every snapshot scan of its key space for as long as it lives.
    /// The client still holds the one remaining record of which keys those are — the modified-key set
    /// it keeps for cache invalidation — so it replays that set as per-key releases.</para>
    ///
    /// <para><b>Why it is safe.</b> Each release is keyed by <c>(transaction id, key)</c> and only
    /// removes state that transaction still owns: a key another transaction now holds is refused, and
    /// a key whose transaction committed or aborted has nothing left to remove, so the pass is
    /// idempotent and cannot take anything from a live transaction. The age guard covers the one case
    /// the key check cannot: an unknown answer during a leadership change, where the session may still
    /// be alive on another node. Past
    /// <see cref="CamusDBOptions.AbandonedTransactionReleaseAfterMs"/> no session can be alive
    /// anywhere. The caller adds the third condition — the transaction never began a commit — so no
    /// prepared intent, whose fate belongs to the decision machinery, can be in the mirror.</para>
    ///
    /// <para>Best-effort and non-throwing by contract: it runs after the rollback's outcome is already
    /// decided, so nothing it does may change what the caller is told. Range locks are outside it —
    /// the coordinator owns them and the client cannot enumerate them.</para>
    /// </summary>
    private async Task ReleaseMirroredHoldingsAsync(KvTransaction tx, CancellationToken cancellationToken)
    {
        long? releaseAgeMs = KahunaSessionLifetime.AbandonedReleaseAgeMs(options);
        long? ageMs = tx.AgeMs;

        if (releaseAgeMs is null || ageMs is null)
        {
            // The release is disabled, or the transaction has no session clock to age (it never
            // started one, so it planted nothing). Either way there is nothing to do.
            Diagnostics.ServerDiagnostics.RecordCoordinatorUnknownFinalize(Diagnostics.ServerDiagnostics.Tags.CoordinatorUnknown.Disabled, 0);
            Log.LogCoordinatorUnknownTransaction(logger, tx.UniqueId, ageMs ?? -1);
            return;
        }

        List<(string key, KeyValueDurability durability)> mirrored = tx.GetModifiedKeyPairs();

        if (mirrored.Count == 0)
        {
            Diagnostics.ServerDiagnostics.RecordCoordinatorUnknownFinalize(Diagnostics.ServerDiagnostics.Tags.CoordinatorUnknown.NoKeys, 0);
            Log.LogCoordinatorUnknownTransaction(logger, tx.UniqueId, ageMs.Value);
            return;
        }

        // Too young to release: a session for this transaction may still be alive on a node the
        // finalize did not reach. The transaction is finished either way, but its key mirror is the
        // only remaining record of what it planted — dropping it here would strand those keys until
        // the storage node expires them. Hold the mirror instead and release it once the age is
        // reached; the reaper sweep drains what is due.
        if (ageMs <= releaseAgeMs)
        {
            EnqueueMirroredRelease(tx, mirrored, releaseAgeMs.Value - ageMs.Value);
            return;
        }

        await ReleaseMirroredKeysAsync(tx.TransactionId, tx.UniqueId, ageMs.Value, mirrored, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Runs the release pass over <paramref name="mirrored"/> and reports the outcome. Shared by the
    /// rollback that is already old enough and by the deferred pass the sweep drains later, so both
    /// count and log the same way.
    /// </summary>
    private async Task<int> ReleaseMirroredKeysAsync(
        Kommander.Time.HLCTimestamp transactionId,
        string uniqueId,
        long ageMs,
        List<(string key, KeyValueDurability durability)> mirrored,
        CancellationToken cancellationToken
    )
    {
        int released = 0;
        int unreleased = 0;

        for (int offset = 0; offset < mirrored.Count; offset += MirroredReleaseChunkSize)
        {
            int count = Math.Min(MirroredReleaseChunkSize, mirrored.Count - offset);
            List<(string key, KeyValueDurability durability)> chunk = mirrored.GetRange(offset, count);

            (int chunkReleased, int chunkUnreleased) =
                await ReleaseMirroredChunkAsync(transactionId, uniqueId, chunk, cancellationToken).ConfigureAwait(false);

            released += chunkReleased;
            unreleased += chunkUnreleased;

            if (cancellationToken.IsCancellationRequested)
            {
                // Shutdown mid-pass. The remaining keys keep the same fate they had before this pass
                // existed, so stop rather than fight the token — and report what was actually done.
                unreleased += mirrored.Count - (offset + count);
                break;
            }
        }

        Diagnostics.ServerDiagnostics.RecordCoordinatorUnknownFinalize(Diagnostics.ServerDiagnostics.Tags.CoordinatorUnknown.Released, released);
        Log.LogCoordinatorUnknownTransactionReleased(
            logger, uniqueId, ageMs, released, mirrored.Count, unreleased);

        return released;
    }

    /// <summary>
    /// Releases one chunk of mirrored keys, retrying only the keys the storage layer answered with its
    /// transient signal. Returns how many keys this chunk actually released and how many were left
    /// behind — a key another transaction now holds counts as neither, since nothing of this
    /// transaction's remained on it. Never throws: a transport failure ends the chunk and its keys are
    /// reported as left behind.
    /// </summary>
    private async Task<(int Released, int Unreleased)> ReleaseMirroredChunkAsync(
        Kommander.Time.HLCTimestamp transactionId,
        string uniqueId,
        List<(string key, KeyValueDurability durability)> chunk,
        CancellationToken cancellationToken
    )
    {
        int released = 0;
        int failed = 0;
        List<(string key, KeyValueDurability durability)> pending = chunk;

        for (int attempt = 0; attempt < MirroredReleaseMaxAttempts && pending.Count > 0; attempt++)
        {
            if (attempt > 0 && !await DelayBeforeMirroredReleaseRetryAsync(attempt, cancellationToken).ConfigureAwait(false))
                break;

            List<(KeyValueResponseType Type, string Key, KeyValueDurability Durability)> results;

            try
            {
                results = await kahuna
                    .LocateAndTryReleaseManyExclusiveLocks(transactionId, pending, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                Log.LogMirroredReleaseFailed(logger, ex, uniqueId, pending.Count);
                return (released, failed + pending.Count);
            }

            // An answer per key is the contract; an empty list means the request reached no partition
            // at all, and re-issuing the same routing would answer the same way.
            if (results.Count == 0)
                return (released, failed + pending.Count);

            List<(string key, KeyValueDurability durability)> retryable = [];

            foreach ((KeyValueResponseType type, string key, KeyValueDurability durability) in results)
            {
                switch (type)
                {
                    case KeyValueResponseType.Unlocked:
                        released++;
                        break;

                    // Nothing of this transaction's is on the key: it never landed, it was already
                    // settled, or another transaction owns the key now. All three are the pass doing
                    // its job — it removes only what this transaction still holds.
                    case KeyValueResponseType.DoesNotExist:
                    case KeyValueResponseType.AlreadyLocked:
                        break;

                    case KeyValueResponseType.MustRetry:
                        retryable.Add((key, durability));
                        break;

                    default:
                        // Not transient and not a release: left to the storage node's own expiry, and
                        // counted so the log reports what the pass actually left behind.
                        failed++;
                        break;
                }
            }

            pending = retryable;
        }

        return (released, failed + pending.Count);
    }

    /// <summary>
    /// The key mirror of a finished transaction whose coordinator session was unknown while the
    /// transaction was still too young to release, kept until the age is reached.
    /// </summary>
    /// <param name="TransactionId">The Kahuna identity every release is keyed by.</param>
    /// <param name="UniqueId">The transaction's own id, for the log line that reports the release.</param>
    /// <param name="Keys">The keys the transaction wrote — the only remaining record of what it planted.</param>
    /// <param name="DueAtTicks">Monotonic <see cref="Stopwatch.GetTimestamp"/> mark at which the release
    /// becomes safe. Monotonic rather than wall-clock so a clock step cannot bring it forward.</param>
    /// <param name="AgeAtDeferralMs">How old the transaction was when the rollback met the unknown
    /// outcome, so the eventual log line reports the transaction's real age rather than the wait.</param>
    private readonly record struct PendingMirroredRelease(
        Kommander.Time.HLCTimestamp TransactionId,
        string UniqueId,
        List<(string key, KeyValueDurability durability)> Keys,
        long DueAtTicks,
        long AgeAtDeferralMs);

    /// <summary>
    /// Deferred key mirrors, in the order they were parked. Guarded by <see cref="pendingReleaseSync"/>
    /// — the sweep that drains it and the rollbacks that add to it run on different threads.
    /// </summary>
    private readonly List<PendingMirroredRelease> pendingMirroredReleases = [];

    private readonly Lock pendingReleaseSync = new();

    /// <summary>Keys currently held across all deferred mirrors, kept under the cap below.</summary>
    private int pendingMirroredKeyCount;

    /// <summary>
    /// Ceiling on the keys held in deferred mirrors. A mirror is retained for as long as the session
    /// ceiling — up to an hour at the shipped defaults — so an unbounded queue would let a burst of
    /// abandoned bulk writes pin their key strings in memory for that whole window. Past the cap the
    /// newest mirror is dropped and logged: the storage node's own expiry is still the backstop, and
    /// refusing the newcomer keeps the mirrors already waiting, which are closest to being due.
    /// </summary>
    private const int MaxPendingMirroredKeys = 100_000;

    /// <summary>
    /// Holds a finished transaction's key mirror until <paramref name="waitMs"/> has passed, at which
    /// point no session can still own its holdings and the sweep may release them. Nothing about the
    /// transaction itself is retained — it is terminal and untracked; only the identity and the keys
    /// are, because they are what the release needs and what nothing else in the system still knows.
    /// </summary>
    private void EnqueueMirroredRelease(KvTransaction tx, List<(string key, KeyValueDurability durability)> mirrored, long waitMs)
    {
        long ageMs = tx.AgeMs ?? 0;
        bool accepted;

        lock (pendingReleaseSync)
        {
            accepted = pendingMirroredKeyCount + mirrored.Count <= MaxPendingMirroredKeys;

            if (accepted)
            {
                pendingMirroredReleases.Add(new PendingMirroredRelease(
                    tx.TransactionId,
                    tx.UniqueId,
                    mirrored,
                    Stopwatch.GetTimestamp() + (long)(waitMs * (Stopwatch.Frequency / 1000.0)),
                    ageMs));

                pendingMirroredKeyCount += mirrored.Count;
            }
        }

        Diagnostics.ServerDiagnostics.RecordCoordinatorUnknownFinalize(
            accepted
                ? Diagnostics.ServerDiagnostics.Tags.CoordinatorUnknown.Deferred
                : Diagnostics.ServerDiagnostics.Tags.CoordinatorUnknown.Dropped, 0);

        if (accepted)
            Log.LogCoordinatorUnknownTransactionDeferred(logger, tx.UniqueId, ageMs, mirrored.Count, waitMs);
        else
            Log.LogCoordinatorUnknownTransactionDropped(logger, tx.UniqueId, mirrored.Count);
    }

    /// <summary>
    /// Releases the deferred key mirrors that have reached their age, and reports how many keys were
    /// released. Called once per reaper sweep: a mirror is deferred precisely because it was not yet
    /// safe to release, and this is what makes that "not yet" mean "later" instead of "never".
    ///
    /// <para>Never throws — it is background cleanup, and the sweep that calls it must survive
    /// whatever one database's storage node is doing.</para>
    /// </summary>
    public async Task<int> ReleaseDueMirroredHoldingsAsync(CancellationToken cancellationToken = default)
    {
        long now = Stopwatch.GetTimestamp();
        List<PendingMirroredRelease> due = [];

        lock (pendingReleaseSync)
        {
            // Walk backwards so an entry can be taken out by index as it is claimed; the list is small
            // (it is capped by key count) and this keeps claim and removal in one pass under the lock.
            for (int i = pendingMirroredReleases.Count - 1; i >= 0; i--)
            {
                PendingMirroredRelease entry = pendingMirroredReleases[i];

                if (entry.DueAtTicks > now)
                    continue;

                due.Add(entry);
                pendingMirroredReleases.RemoveAt(i);
                pendingMirroredKeyCount -= entry.Keys.Count;
            }
        }

        if (due.Count == 0)
            return 0;

        int released = 0;

        foreach (PendingMirroredRelease entry in due)
        {
            if (cancellationToken.IsCancellationRequested)
                break;

            released += await ReleaseMirroredKeysAsync(
                entry.TransactionId, entry.UniqueId, entry.AgeAtDeferralMs, entry.Keys, cancellationToken)
                .ConfigureAwait(false);
        }

        return released;
    }

    /// <summary>
    /// Waits out the back-off before the next attempt at a chunk of mirrored releases. Returns
    /// <see langword="false"/> without waiting when the wait was cancelled, so the pass stops instead
    /// of surfacing a cancellation from an already-decided rollback.
    /// </summary>
    private static async Task<bool> DelayBeforeMirroredReleaseRetryAsync(int attempt, CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(FinalizeRetryDelayMs(attempt - 1), cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }

    // The pause before the node's first attempt is CommitLeftWithoutOutcomeGraceMs, which leaves a client
    // that follows the retry contract the time to ask again itself. The pauses after an attempt with no
    // outcome double from the first value below up to the second.
    private const int FinalizeFollowUpFirstRetryMs = 250;
    private const int FinalizeFollowUpMaxRetryMs = 5_000;

    // When an attempt of the follow-up that found no outcome is logged: this one, and then every so many.
    private const int FinalizeFollowUpFirstReportAttempt = 5;
    private const int FinalizeFollowUpReportEvery = 12;

    // Cancelled by Dispose, which ends every follow-up of this manager.
    private readonly CancellationTokenSource finalizeFollowUps = new();

    /// <summary>
    /// Starts the follow-up of a transaction whose finalize returned to its client with no outcome, unless
    /// one runs already. From here on every attempt to finalize the transaction takes its gate
    /// (<see cref="KvTransaction.FinalizeResumeGate"/>).
    /// </summary>
    private void StartFinalizeFollowUp(KvTransaction tx)
    {
        if (Volatile.Read(ref disposed) != 0 || !tx.TryClaimFinalizeFollowUp())
            return;

        _ = Task.Run(() => FollowUpFinalizeAsync(tx));
    }

    /// <summary>
    /// Asks for the outcome of a transaction that its client left <see cref="KvTransactionStatus.Finalizing"/>,
    /// until an attempt returns one, and keeps the outcome for a client that sends COMMIT or ROLLBACK
    /// again (<see cref="KvTransaction.RecordOutcomeFoundByNode"/>).
    ///
    /// <para><b>Why.</b> A commit with no outcome keeps the tables it wrote closed to schema changes that
    /// read them, until the transaction's session can no longer be alive: over an hour with the default
    /// settings (<see cref="CommitSettledAgeMs"/>). The session is usually alive on another node that
    /// could not be reached for a moment, and it finishes when it is asked again. The client of an
    /// autocommit statement has no COMMIT to send again, and another client may never do it, so the node
    /// that ran the transaction is the one party that always can.</para>
    ///
    /// <para><b>What it sends.</b> The request the client's last attempt stood for, with the same handle:
    /// a rollback when the client asked for one, and the commit otherwise. Two cases are rolled back
    /// although the client asked to commit. No commit request ever left the node (the attempt was cut
    /// off before it), so nothing can be committed. Or the node's schema lease ran out since the
    /// transaction planned its writes, so the node may not let them commit any more
    /// (<see cref="NodeSchemaLease"/>). A rollback cannot undo a commit that took effect: the coordinator
    /// then answers that the transaction is committed, and it is finished as committed.</para>
    ///
    /// <para><b>Order with the client.</b> The first attempt waits for
    /// <see cref="CommitLeftWithoutOutcomeGraceMs"/> after the client's last one, and no attempt runs
    /// while one of the client runs. Each attempt holds the transaction's gate, which a COMMIT or ROLLBACK
    /// of the client takes too, so one request at a time is under way. An attempt is one request, and it
    /// is not counted as an attempt of the client: a schema change that needs the commit's outcome is
    /// refused at once while there is none, as before, and does not wait behind a request to a node that
    /// cannot be reached.</para>
    ///
    /// <para>Ends when the transaction has an outcome or this manager is disposed.</para>
    /// </summary>
    private async Task FollowUpFinalizeAsync(KvTransaction tx)
    {
        CancellationToken stop = finalizeFollowUps.Token;
        ValueStopwatch followed = ValueStopwatch.StartNew();
        int attempts = 0;
        bool endedHere = false;
        int delayMs = CommitLeftWithoutOutcomeGraceMs;
        int retryMs = FinalizeFollowUpFirstRetryMs;

        try
        {
            while (tx.Status == KvTransactionStatus.Finalizing)
            {
                await Task.Delay(delayMs, stop).ConfigureAwait(false);

                // The client is at it, or was a moment ago: it gets its grace again.
                if (!tx.IsFinalizeLeftWithoutOutcome(CommitLeftWithoutOutcomeGraceMs))
                {
                    delayMs = FinalizeFollowUpFirstRetryMs;
                    continue;
                }

                SemaphoreSlim gate = tx.FinalizeResumeGate!;
                await gate.WaitAsync(stop).ConfigureAwait(false);
                try
                {
                    if (tx.Status != KvTransactionStatus.Finalizing)
                        break;

                    attempts++;
                    await FollowUpFinalizeOnceAsync(tx, stop).ConfigureAwait(false);
                    endedHere = true;
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    // No outcome yet, or a fault of this attempt. The next attempt asks again. Said at
                    // the fifth attempt and then about once a minute, so a transaction that no attempt
                    // can end shows in the log without a line per attempt.
                    if (attempts == FinalizeFollowUpFirstReportAttempt || (attempts > FinalizeFollowUpFirstReportAttempt && attempts % FinalizeFollowUpReportEvery == 0))
                        Log.LogFinalizeFollowUpStillOpen(logger, tx.UniqueId, attempts, followed.GetElapsedMilliseconds(), ex.Message);
                }
                finally
                {
                    gate.Release();
                }

                delayMs = retryMs;
                retryMs = Math.Min(retryMs * 2, FinalizeFollowUpMaxRetryMs);
            }

            // A transaction that its client ended meanwhile is the client's to report.
            if (endedHere)
                Log.LogFinalizeFollowUpEnded(logger, tx.UniqueId, tx.Status.ToString(), attempts, followed.GetElapsedMilliseconds());
        }
        catch (OperationCanceledException)
        {
            // The manager was disposed.
        }
        finally
        {
            tx.ReleaseFinalizeFollowUp();
        }
    }

    /// <summary>
    /// One attempt of <see cref="FollowUpFinalizeAsync"/>, under the transaction's gate. Records the
    /// outcome when the attempt ends the transaction, and throws when it does not.
    /// </summary>
    private async Task FollowUpFinalizeOnceAsync(KvTransaction tx, CancellationToken stop)
    {
        // Read before the attempt: a rollback of the node sets the first flag too.
        bool clientAskedToRollBack = tx.ClientRequestedRollback;
        bool neverSent = !tx.CommitRequestIssued;
        bool leaseRanOut = tx.SchemaLeasePin is { } leaseEpoch && SchemaLease is { } lease && !lease.Holds(leaseEpoch);
        bool rollBack = tx.RollbackRequested || neverSent || leaseRanOut;

        try
        {
            if (rollBack)
            {
                await RollbackCoreAsync(tx, stop, byNode: true).ConfigureAwait(false);

                // A client that asked to commit and sends COMMIT again is told why the node rolled back.
                tx.RecordOutcomeFoundByNode(
                    Kommander.Time.HLCTimestamp.Zero,
                    clientAskedToRollBack
                        ? null
                        : new CamusDBException(
                            CamusDBErrorCodes.TransactionConflict,
                            $"Transaction {tx.UniqueId} was rolled back by its node after its commit was left without an outcome: " +
                            (neverSent
                                ? "the commit request never left the node"
                                : "the node lost contact with the cluster after the transaction planned its writes and could not confirm that its schema was current") +
                            "; retry it from BeginAsync"));
            }
            else
            {
                Kommander.Time.HLCTimestamp token = await CommitCoreAsync(tx, stop, byNode: true).ConfigureAwait(false);
                tx.RecordOutcomeFoundByNode(token, commitRefusal: null);
            }
        }
        catch (CamusDBException) when (tx.Status == KvTransactionStatus.Committed)
        {
            // The rollback met a commit that took effect, and finished the transaction as committed.
            tx.RecordOutcomeFoundByNode(TokenOfCommit(tx), commitRefusal: null);
        }
        catch (CamusDBException refusal) when (tx.Status == KvTransactionStatus.RolledBack)
        {
            // The commit was refused for good. A client that sends COMMIT again gets this refusal.
            tx.RecordOutcomeFoundByNode(Kommander.Time.HLCTimestamp.Zero, refusal);
        }
    }

    /// <summary>
    /// Rolls back the transaction only if it has not already been committed or rolled back.
    /// Safe to call in a <c>finally</c> or <c>catch</c> block without knowing the outcome.
    /// </summary>
    public async Task RollbackIfNotCompletedAsync(KvTransaction tx, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(tx);

        if (tx.Status != KvTransactionStatus.Active)
            return;

        await RollbackAsync(tx, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Rolls back a transaction that its client abandoned, when it can still be rolled back. A transaction
    /// that the client left in the middle of its finalize cannot: its commit may have landed. Such a
    /// transaction only gives up what it holds for its schema changes
    /// (<see cref="ITransactionSchemaChanges.ReleaseAsync"/>); the resolver decides them. The caller makes
    /// sure that no commit or rollback of the transaction runs.
    /// </summary>
    public async Task AbandonAsync(KvTransaction tx, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(tx);

        if (tx.Status == KvTransactionStatus.Finalizing && tx.SchemaChanges is { } changes)
        {
            await changes.ReleaseAsync(tx).ConfigureAwait(false);
            return;
        }

        await RollbackIfNotCompletedAsync(tx, cancellationToken).ConfigureAwait(false);
    }

    // Set once by Dispose. Read by the write-shape drain, which must not keep polling transactions
    // that a disposed manager will never finalize.
    private int disposed;

    // ---- client lease renewal ----

    /// <summary>1 while <see cref="RenewClientLeasesLoopAsync"/> runs. Started by <see cref="Track"/>, ended by
    /// the loop itself when this manager tracks no transaction, and by <see cref="Dispose"/>.</summary>
    private int leaseRenewalRunning;

    /// <summary>The shortest pause between two renewal passes, whatever the lease.</summary>
    private const int MinLeaseRenewalIntervalMs = 250;

    /// <summary>The pause between two renewal passes: a quarter of the lease, so a session misses three
    /// renewals before its lease runs out.</summary>
    private static int LeaseRenewalIntervalMs(int leaseMs) => Math.Max(MinLeaseRenewalIntervalMs, leaseMs / 4);

    /// <summary>Starts the renewal loop when the lease is on and the loop does not run. Called for every tracked
    /// transaction; one compare-and-swap when the loop already runs.</summary>
    private void EnsureLeaseRenewal()
    {
        if (options.TransactionClientLeaseMs <= 0 || Volatile.Read(ref disposed) != 0)
            return;

        if (Interlocked.CompareExchange(ref leaseRenewalRunning, 1, 0) != 0)
            return;

        // The loop outlives the statement that tracked the transaction, so it takes none of its ambient state
        // (the statement's profile and origin, the principal, the trace).
        if (ExecutionContext.IsFlowSuppressed())
        {
            _ = Task.Run(RenewClientLeasesLoopAsync);
            return;
        }

        using (ExecutionContext.SuppressFlow())
            _ = Task.Run(RenewClientLeasesLoopAsync);
    }

    /// <summary>
    /// Renews the client lease (<see cref="CamusDBOptions.TransactionClientLeaseMs"/>) of every open transaction of
    /// this manager every quarter of the lease, in one batched call (<see cref="IKahuna.LocateAndRenewTransactionLeases"/>).
    /// The session of a transaction lives on the leader of the first table it touched, usually another node, and that
    /// node rolls the session back once the renewals stop: this is how the locks of a crashed node's transactions are
    /// freed, and why a node must renew the sessions of transactions that are only idle.
    ///
    /// <para>The loop runs only while this manager tracks a transaction. It ends when the map is empty, and the next
    /// <see cref="Track"/> starts it again; the exit re-checks the map after it clears the running flag, so a
    /// transaction tracked during the exit is never left without renewals. It never throws: a pass that fails is
    /// logged and the next pass runs. <see cref="Dispose"/> ends it through <see cref="finalizeFollowUps"/>.</para>
    /// </summary>
    private async Task RenewClientLeasesLoopAsync()
    {
        CancellationToken stop = finalizeFollowUps.Token;

        while (true)
        {
            int leaseMs = options.TransactionClientLeaseMs;

            if (leaseMs <= 0 || Volatile.Read(ref disposed) != 0)
            {
                Volatile.Write(ref leaseRenewalRunning, 0);
                return;
            }

            int intervalMs = LeaseRenewalIntervalMs(leaseMs);

            try
            {
                await Task.Delay(intervalMs, stop).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                Volatile.Write(ref leaseRenewalRunning, 0);
                return;
            }

            if (activeTransactions.IsEmpty)
            {
                Volatile.Write(ref leaseRenewalRunning, 0);

                // A Track between the check and the write saw the loop running and started none.
                if (activeTransactions.IsEmpty || Interlocked.CompareExchange(ref leaseRenewalRunning, 1, 0) != 0)
                    return;

                continue;
            }

            // A pass gets one interval: a node that does not answer must not hold up the renewals of the sessions
            // on the other nodes until their leases run out. Renewals that reached their node before the budget
            // ran out stand.
            using CancellationTokenSource pass = CancellationTokenSource.CreateLinkedTokenSource(stop);
            pass.CancelAfter(intervalMs);

            try
            {
                await RenewClientLeasesAsync(intervalMs / 2, pass.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                Volatile.Write(ref leaseRenewalRunning, 0);
                return;
            }
            catch (OperationCanceledException)
            {
                logger.LogWarning("A renewal pass of the storage session leases of open transactions did not end within {IntervalMs} ms; the next pass tries again", intervalMs);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Renewing the storage session leases of open transactions failed; the next pass tries again");
            }
        }
    }

    /// <summary>
    /// One renewal pass. Renews the sessions of the transactions that are open or finalizing (a commit that answered
    /// <c>MustRetry</c> keeps its session for the retry) and that started at least <paramref name="minAgeMs"/> ago: the
    /// start of a session counts as a renewal, so a short transaction costs nothing here. The loop passes half an
    /// interval, so a session waits at most one and a half intervals (3/8 of the lease) for its first renewal, below
    /// the half lease after which <c>SHOW TRANSACTIONS</c> lists it as having no client node.
    ///
    /// <para>A session that no node holds any more is marked on its transaction (<see cref="KvTransaction.SessionEnded"/>),
    /// so its next write or lock fails at once instead of on a session that is gone. The mark is set only when the
    /// transaction still has the id that was renewed: the id is read from another thread than the one that seats it,
    /// and a read that raced the seating must not mark a live session.</para>
    /// </summary>
    private async Task RenewClientLeasesAsync(int minAgeMs, CancellationToken cancellationToken)
    {
        List<KvTransaction>? renewing = null;
        List<TransactionHandle>? handles = null;

        foreach (KvTransaction tx in activeTransactions.Values)
        {
            if (tx.Status is not (KvTransactionStatus.Active or KvTransactionStatus.Finalizing) || tx.SessionEnded)
                continue;

            Kommander.Time.HLCTimestamp sessionId = tx.TransactionId;
            if (sessionId == Kommander.Time.HLCTimestamp.Zero || tx.AgeMs is not { } ageMs || ageMs < minAgeMs)
                continue;

            renewing ??= [];
            handles ??= [];
            renewing.Add(tx);
            handles.Add(new TransactionHandle(sessionId, tx.CoordinatorKey));
        }

        if (handles is null)
            return;

        IReadOnlyList<KeyValueResponseType> answers = await kahuna.LocateAndRenewTransactionLeases(handles, cancellationToken).ConfigureAwait(false);

        for (int i = 0; i < handles.Count && i < answers.Count; i++)
        {
            if (answers[i] != KeyValueResponseType.DoesNotExist)
                continue;

            KvTransaction tx = renewing![i];
            if (tx.TransactionId != handles[i].TransactionId || tx.Status is not (KvTransactionStatus.Active or KvTransactionStatus.Finalizing))
                continue;

            tx.MarkSessionEnded();

            logger.LogWarning(
                "Transaction {UniqueId} lost its storage session {SessionId}: no node holds it any more, so it was rolled back; its next statement fails",
                tx.UniqueId, handles[i].TransactionId);
        }
    }

    public void Dispose()
    {
        Volatile.Write(ref disposed, 1);

        // Ends the follow-ups of transactions that were left without an outcome. The source is not
        // disposed: a follow-up that is between two reads of its token would then throw.
        finalizeFollowUps.Cancel();

        // Drain through Untrack rather than clearing: a disposed manager has no active transactions,
        // and a gauge left standing at whatever was live when it died reads as a leak for the rest of
        // the process's life.
        foreach (KvTransaction tx in activeTransactions.Values)
            Untrack(tx);

        activeTransactions.Clear();

        // Parked key mirrors die with the manager. Their keys keep the storage node's own expiry as
        // their backstop, exactly as they would have if the process had exited instead.
        lock (pendingReleaseSync)
        {
            pendingMirroredReleases.Clear();
            pendingMirroredKeyCount = 0;
        }
    }
}
