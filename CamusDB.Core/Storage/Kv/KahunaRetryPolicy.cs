/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using Grpc.Core;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// The retry rules every Kahuna call made by one table's access paths goes through.
///
/// <para><c>MustRetry</c> and <c>WaitingForReplication</c> are transient: a key carries an
/// uncommitted 2PC write intent, or a partition is not yet serving. They are never an answer, so a
/// caller must retry rather than decode them — turning an unknown into a definitive "not there" is
/// the documented way a write gets silently dropped.</para>
///
/// <para>Two families live here. The <b>static</b> overloads retry on a fixed budget, bounded by
/// <see cref="TransientRetryWindowMs"/>, and are what the read paths use, where a transient response is
/// a 2PC signal rather than a lock conflict. The
/// <b>instance</b> members add a wall-clock deadline on every iteration and are what the write and
/// lock-acquisition paths use: they bound deadlock and persistent-lock-conflict latency to roughly
/// <see cref="CamusDBOptions.LockWaitDeadlineMs"/> per operation instead of spinning for the full
/// retry budget, and they raise the diagnostic messages built by
/// <see cref="KvConflictMessageBuilder"/>.</para>
///
/// <para><b>Registered</b> variants additionally fold the operation into the Kahuna coordinator's
/// server-owned working set. Folding is not optional for a transactional mutation or an exclusive
/// point lock: without it <c>LocateAndCommitTransaction(handle)</c> would finalize an empty set and
/// the write would never commit. It requires the transaction's coordinator key plus a per-operation
/// id, which these overloads mint ONCE and reuse across every lock-wait retry — so a retry after a
/// lost response replays the coordinator's cached effect instead of applying the mutation twice.
/// That is the idempotent-retry guarantee. Each logical operation gets its own id, because a
/// distinct key or digest under one id is rejected as a duplicate.</para>
///
/// <para><c>StorageCorrupt</c> is the opposite of transient: the answering node's store is damaged. It
/// is never retried here, and every overload raises it as <see cref="CamusDBErrorCodes.StorageCorrupted"/>
/// instead of returning it. Callers decode a response that is not <c>Get</c> as "the key is absent", so a
/// damaged key that reached them would read as a missing row. <c>SnapshotTooOld</c> follows the same
/// rule and is raised as <see cref="CamusDBErrorCodes.SnapshotTooOld"/>: the read timestamp is older than
/// the history the store keeps, so a retry at that timestamp gets the same answer. A point read that
/// does not go through these overloads calls <see cref="ThrowIfReadRefused"/> itself.</para>
/// </summary>
internal sealed class KahunaRetryPolicy
{
    /// <summary>Maximum attempts a transient response is retried before the operation is abandoned.</summary>
    internal const int MaxKahunaRetries = 32;

    private const int MaxRetryDelayMs = 50;

    /// <summary>
    /// How long, from its first attempt, a fixed-budget retry loop may start a new attempt after a
    /// transient answer. Past it the loop returns the transient answer, and the caller fails the
    /// statement with <see cref="CamusDBErrorCodes.TransactionMustRetry"/>.
    ///
    /// <para>The attempt cap alone does not bound the time. One Kahuna snapshot read can wait about
    /// 16.5 s on a foreign intent whose commit is in progress before it answers <c>MustRetry</c>, so 32
    /// attempts could hold a statement for about 9 minutes. A pessimistic UPDATE blocked by a foreign
    /// row lock waited until the holder's session ceiling (330 s) and then wrote over the formerly
    /// locked row. With this window, a read that meets such an intent fails after one Kahuna wait.</para>
    ///
    /// <para>The window is shorter than Kahuna's 16.5 s point-read wait on purpose. An answer that
    /// arrives after one full wait is then always past the window, also when the two clocks round
    /// differently, so no second wait starts. Fast transients, such as a partition that elects a
    /// leader, still get their full attempt budget: 32 attempts with the back-off take about 1.4 s.
    /// The documented limit of a point read (docs/transactions-locking-and-isolation.md) depends on
    /// this value.</para>
    /// </summary>
    internal const int TransientRetryWindowMs = 15_000;

    /// <summary>
    /// Raises the error for an answer that refuses a read for good: <c>StorageCorrupt</c> gives
    /// <see cref="CamusDBErrorCodes.StorageCorrupted"/>, and <c>SnapshotTooOld</c> gives
    /// <see cref="CamusDBErrorCodes.SnapshotTooOld"/>. Call it on every Kahuna response that does not pass
    /// through a retry overload of this class, before the response is decoded. Code that treats anything
    /// but <c>Get</c> as an absent key would otherwise report damaged data, or history the store no longer
    /// keeps, as a missing row. A source test holds every point read to this rule.
    /// </summary>
    internal static void ThrowIfReadRefused(KeyValueResponseType type)
    {
        if (type == KeyValueResponseType.StorageCorrupt)
            throw StorageCorrupted(null);

        if (type == KeyValueResponseType.SnapshotTooOld)
            throw SnapshotTooOld(null);
    }

    /// <summary>
    /// The failure for a read whose timestamp is older than the revision history the node still keeps.
    /// The engine does not retry it, because the same timestamp gets the same answer; only a new
    /// transaction, at a newer timestamp, can succeed.
    /// </summary>
    internal static CamusDBException SnapshotTooOld(string? what, string? detail = null)
    {
        string operation = what is null ? "A read" : $"The {what}";
        string suffix = detail is null ? "" : $" {detail}";

        return new CamusDBException(
            CamusDBErrorCodes.SnapshotTooOld,
            $"{operation} was refused because its snapshot is older than the revision history the store " +
            "still keeps (kahuna.persistent_revision_retention_age_seconds). A retry at the same timestamp " +
            $"fails again: start a new transaction, or read AS OF a newer time.{suffix}");
    }

    /// <summary>
    /// The failure for an operation that a node refused because its store is damaged. It is not
    /// retryable, because the same node gives the same answer. The node logs the damaged file, so the
    /// message names only the operation when the caller knows it.
    /// </summary>
    internal static CamusDBException StorageCorrupted(string? what, string? detail = null)
    {
        string operation = what is null ? "A read" : $"The {what}";
        string suffix = detail is null ? "" : $" {detail}";

        return new CamusDBException(
            CamusDBErrorCodes.StorageCorrupted,
            $"{operation} was refused because a node's key-value store is damaged. The result is unknown, " +
            $"and a retry on that node fails again. Read the node's log and /v1/cluster/health.{suffix}");
    }

    /// <summary>
    /// The <see cref="Stopwatch"/> timestamp past which a fixed-budget retry loop starts no new
    /// attempt. Read once, before the first attempt. See <see cref="TransientRetryWindowMs"/>.
    /// </summary>
    internal static long TransientRetryDeadlineTicks()
        => Stopwatch.GetTimestamp() + Stopwatch.Frequency * TransientRetryWindowMs / 1000;

    /// <summary>
    /// Whether a fixed-budget retry loop may start another attempt: the attempt budget is not spent
    /// and <paramref name="deadline"/>, from <see cref="TransientRetryDeadlineTicks"/>, is not reached.
    /// Counts the attempt.
    /// </summary>
    internal static bool MayRetryTransient(ref int retries, long deadline)
        => ++retries < MaxKahunaRetries && Stopwatch.GetTimestamp() < deadline;

    private readonly KvConflictMessageBuilder messages;

    /// <summary>Configuration snapshot; swapped atomically by <see cref="ApplyOptions"/>.</summary>
    private CamusDBOptions options;

    internal KahunaRetryPolicy(KvConflictMessageBuilder messages, CamusDBOptions options)
    {
        this.messages = messages;
        this.options = options;
    }

    /// <summary>Swaps in a newly published configuration snapshot. See <see cref="KvTableStore.ApplyOptions"/>.</summary>
    internal void ApplyOptions(CamusDBOptions next) => options = next;

    /// <summary>
    /// True when <paramref name="tx"/> is an optimistic read-write transaction with a Kahuna session and
    /// <see cref="CamusDBOptions.OptimisticIntentWaitMs"/> is above zero: the transactions whose row reads
    /// wait for a foreign write intent (<see cref="IntentWaitFor"/>) and whose sets carry
    /// <see cref="KeyValueFlags.AbortWhenDoomed"/>. The two go together. A set that aborts at once
    /// while the retried read still pins the value below the same intent would abort again.
    /// </summary>
    internal bool WaitsForIntents(KvTransaction tx)
        => options.OptimisticIntentWaitMs > 0
            && tx.Locking == KeyValueTransactionLocking.Optimistic
            && tx.TransactionMode == CamusTransactionMode.ReadWrite
            && !tx.IsReadOnly
            && tx.TransactionId != HLCTimestamp.Zero;

    /// <summary>
    /// The intent wait of a row read of <paramref name="tx"/> at <paramref name="view"/>.
    ///
    /// <para>An optimistic transaction reads the latest committed value and Kahuna pins it. When another
    /// transaction holds a live write intent on the row, the pinned value is the one that transaction
    /// is about to replace, so a later write of the row by this transaction can succeed only if the
    /// other one rolls back. With the wait, Kahuna holds the read until the intent settles, for at most
    /// <see cref="CamusDBOptions.OptimisticIntentWaitMs"/>, and the read then pins the value the other
    /// transaction committed. At the limit the read is answered as it is without the wait.</para>
    ///
    /// <para>No wait for a read at a timestamp (Kahuna ignores the option there) and for any transaction
    /// <see cref="WaitsForIntents"/> leaves out.</para>
    ///
    /// <para><b>HoldsLocks.</b> With it set, Kahuna does not let a transaction wait for an older one
    /// (wait-die), because two transactions that hold something could wait for each other. A Serializable
    /// read-write transaction takes a shared lock before each row read and always states it. A Read
    /// Committed transaction states false also after it wrote, on purpose. A transaction that writes a row
    /// and then reads a second one is the common read-modify-write of two rows, and under wait-die half
    /// of those second reads did not wait and their transactions were retried. A cycle is possible: each
    /// of two transactions wrote the row the other now reads. It is bounded: both reads are answered at
    /// the limit with the committed value, and the next set of either is refused at once, as it is
    /// without the wait. On a 256-worker two-row transfer load 0.4% of the waits ended at a 100 ms limit,
    /// and a 25 ms limit made transactions run out of client retries.</para>
    /// </summary>
    internal KeyValueIntentWait IntentWaitFor(KvTransaction tx, KvReadView view)
    {
        if (!view.Timestamp.IsNull() || !WaitsForIntents(tx))
            return KeyValueIntentWait.None;

        // A Serializable transaction locks each key before it reads it, so it holds a range lock by the
        // time it asks; one that proves its single-key reads at commit instead may hold none.
        bool holdsLocks = tx.IsolationLevel == CamusIsolationLevel.Serializable && tx.HoldsRangeLocks;
        return new KeyValueIntentWait(options.OptimisticIntentWaitMs, holdsLocks);
    }

    /// <summary>
    /// Lets Kahuna hold the next round of a batched set back for a key that another transaction holds, up to
    /// <paramref name="deadline"/>. Kahuna wakes the write when the key is free, so the caller does not sleep
    /// while nobody holds the key.
    ///
    /// <para>The writes that wait for one key go in arrival order, except a set that compares the revision of the
    /// row. When another transaction commits the row, Kahuna answers every waiting set of this kind that the row
    /// changed. Each statement then reads the row again and waits at the end of the line.</para>
    ///
    /// <para>Call it before every round. The time that is left shrinks, and a round that staged a write made
    /// the transaction a holder. Kahuna applies the wait-die rule of the retry loops to the holder state given
    /// here: a transaction that holds something and is younger than the holder is refused at once. A stale
    /// "holds nothing" would let two transactions wait for each other until the limit.</para>
    ///
    /// <para>The retry loop stays in charge of every answer. Kahuna refuses at once, or at its own limit, when
    /// too many writes wait for the key, when the key moves to another node, or when the refusal names no
    /// holder. The loop then sleeps and sends the round again. The operation id of a repeated round stays
    /// valid, because Kahuna does not count the wait as a part of the write.</para>
    /// </summary>
    internal void WaitForKeys(KvTransaction tx, List<KahunaSetKeyValueRequestItem> items, long deadline)
    {
        int waitMs = KeyWaitMs(deadline);
        bool holdsLocks = !tx.HoldsNoLocksOrWrites;

        foreach (KahunaSetKeyValueRequestItem item in items)
        {
            item.IntentWaitMs = waitMs;
            item.IntentWaitHoldsLocks = holdsLocks;
        }
    }

    /// <summary>The same for a batched delete. See the overload for sets.</summary>
    internal void WaitForKeys(KvTransaction tx, List<KahunaDeleteKeyValueRequestItem> items, long deadline)
    {
        int waitMs = KeyWaitMs(deadline);
        bool holdsLocks = !tx.HoldsNoLocksOrWrites;

        foreach (KahunaDeleteKeyValueRequestItem item in items)
        {
            item.IntentWaitMs = waitMs;
            item.IntentWaitHoldsLocks = holdsLocks;
        }
    }

    /// <summary>
    /// The milliseconds left until <paramref name="deadline"/>, a <see cref="Stopwatch"/> timestamp; zero, which
    /// is no wait, past it or with <see cref="CamusDBOptions.WriteKeyWaitEnabled"/> off.
    /// </summary>
    private int KeyWaitMs(long deadline)
    {
        if (!options.WriteKeyWaitEnabled)
            return 0;

        double leftMs = (deadline - Stopwatch.GetTimestamp()) * 1000.0 / Stopwatch.Frequency;
        return (int)Math.Clamp(leftMs, 0, int.MaxValue);
    }

    /// <summary>
    /// Exponential back-off: 1 ms, 2 ms, 4 ms, … capped at <see cref="MaxRetryDelayMs"/>.
    /// Guards against int overflow: <c>1 &lt;&lt; attempt</c> becomes negative for attempt >= 31.
    /// </summary>
    internal static int RetryDelayMs(int attempt) => attempt < 6 ? 1 << attempt : MaxRetryDelayMs;

    /// <summary>
    /// Whether a Kahuna call failed because the node it was forwarded to could not be reached, as
    /// opposed to answering. Kahuna forwards a key-value operation whose partition leader is
    /// another node over its inter-node gRPC streams, and when that node is gone the forwarding
    /// throws the raw transport <see cref="RpcException"/> into this process (its transaction
    /// start/commit/rollback forwarding returns <c>MustRetry</c> instead; the key-value paths do
    /// not). Left alone that exception reached the RPC boundary as a generic internal error: run
    /// recorded ~8,000 <c>Error connecting to subchannel … Connection refused</c>
    /// failures per surviving node in the two seconds between a leader's SIGKILL and the placement
    /// moving, every one returned to a client as <c>CADB0000</c> and retried at once. The truthful
    /// contract is the one <c>MustRetry</c> already has: the operation did not happen (a refused
    /// connection sends nothing; a registered operation replays idempotently), so it is retried on
    /// the same budget and, past it, surfaced as <c>TransactionMustRetry</c> like any other
    /// unconfirmed answer.
    /// </summary>
    /// <remarks>
    /// The status set mirrors Kahuna's own <c>InterNodeTransportFailure</c>: <c>Unavailable</c> and
    /// <c>DeadlineExceeded</c> outright, <c>Cancelled</c> and <c>Internal</c> only when they wrap a
    /// transport cause (a disposed inter-node stream, a socket error) rather than an application
    /// error. A cancelled caller is never retried: its token is the reason, not the transport.
    /// </remarks>
    internal static bool IsTransientTransportFailure(RpcException ex, CancellationToken ct)
    {
        if (ct.IsCancellationRequested)
            return false;

        return ex.StatusCode is StatusCode.Unavailable or StatusCode.DeadlineExceeded
            || (ex.StatusCode is StatusCode.Cancelled or StatusCode.Internal && HasTransportCause(ex));
    }

    private static bool HasTransportCause(RpcException ex)
        => IsTransportException(ex.Status.DebugException) || IsTransportException(ex.InnerException)
           || ex.Status.Detail.Contains("stream write failed", StringComparison.OrdinalIgnoreCase)
           || ex.Status.Detail.Contains("call disposed", StringComparison.OrdinalIgnoreCase);

    private static bool IsTransportException(Exception? ex)
    {
        for (Exception? current = ex; current is not null; current = current.InnerException)
        {
            if (current is System.Net.Http.HttpRequestException or IOException or System.Net.Sockets.SocketException
                or ObjectDisposedException)
                return true;
        }

        return false;
    }

    /// <summary>
    /// Runs one attempt of a Kahuna call, answering <paramref name="transient"/> — the caller's
    /// <c>MustRetry</c>-shaped tuple — when the call failed at the transport instead of answering.
    /// Every other exception propagates unchanged.
    /// </summary>
    internal static async Task<T> InvokeOrTransient<T>(Func<Task<T>> fn, T transient, CancellationToken ct)
    {
        try
        {
            using QueryStageProfile.KahunaScope kahunaCall = QueryStageProfile.MeasureKahuna(KahunaCallKind.KeyValue);
            return await fn().ConfigureAwait(false);
        }
        catch (RpcException ex) when (IsTransientTransportFailure(ex, ct))
        {
            ServerDiagnostics.AddKvRetryWait("transport_unreachable");
            return transient;
        }
    }

    /// <summary>
    /// Runs one attempt of a batched Kahuna call that answers a list, returning <c>null</c> when the
    /// call failed at the transport instead of answering: no item was answered, so the caller treats
    /// every pending item as <c>MustRetry</c> and resends the unchanged batch under the same operation
    /// id. Every other exception propagates unchanged.
    /// </summary>
    internal static async Task<T?> InvokeOrUnanswered<T>(Func<Task<T>> fn, CancellationToken ct) where T : class
    {
        try
        {
            using QueryStageProfile.KahunaScope kahunaCall = QueryStageProfile.MeasureKahuna(KahunaCallKind.KeyValue);
            return await fn().ConfigureAwait(false);
        }
        catch (RpcException ex) when (IsTransientTransportFailure(ex, ct))
        {
            ServerDiagnostics.AddKvRetryWait("transport_unreachable");
            return null;
        }
    }

    /// <summary>
    /// The retryable failure for a Kahuna call that could not reach its partition leader and has no
    /// in-place retry (a streaming scan page, a statement at the API boundary): the same
    /// <see cref="CamusDBErrorCodes.TransactionMustRetry"/> a spent retry budget surfaces, so the
    /// client replays from BeginAsync instead of receiving a generic internal error.
    /// </summary>
    internal static CamusDBException ToMustRetry(RpcException ex, string what)
        => new(
            CamusDBErrorCodes.TransactionMustRetry,
            $"The {what} could not reach its Kahuna partition leader ({ex.StatusCode}: {ex.Status.Detail}) — " +
            "retry the statement from BeginAsync.");

    /// <summary>
    /// The wall-clock instant, as a <see cref="Stopwatch"/> timestamp, past which a deadline-aware
    /// retry loop gives up. Read once at the top of a loop so the whole loop shares one deadline.
    /// </summary>
    internal long LockWaitDeadlineTicks()
        => Stopwatch.GetTimestamp() + (long)(Stopwatch.Frequency * (options.LockWaitDeadlineMs / 1000.0));

    /// <summary>
    /// The instant past which a loop stops waiting on a key that is still replicating or still settling
    /// a committed predecessor (<see cref="KeyValueResponseType.WaitingForReplication"/>). Longer than
    /// <see cref="LockWaitDeadlineTicks"/>: that wait is not a lock conflict and has no deadlock to
    /// resolve. See <see cref="CamusDBOptions.ReplicationWaitDeadlineMs"/>.
    /// </summary>
    internal long ReplicationWaitDeadlineTicks()
        => Stopwatch.GetTimestamp() + (long)(Stopwatch.Frequency * (options.ReplicationWaitDeadlineMs / 1000.0));

    /// <summary>
    /// Retries a Kahuna call that reports only a response type (no value), on the fixed budget.
    /// </summary>
    internal static async Task<KeyValueResponseType> RetryOnMustRetry(
        Func<Task<KeyValueResponseType>> fn,
        CancellationToken ct)
    {
        KeyValueResponseType type;
        int retries = 0;
        long deadline = TransientRetryDeadlineTicks();

        do
        {
            type = await InvokeOrTransient(fn, KeyValueResponseType.MustRetry, ct).ConfigureAwait(false);
            if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
            {
                ServerDiagnostics.AddKvRetryWait("mustretry_595");
                await Task.Delay(RetryDelayMs(retries), ct).ConfigureAwait(false);
            }
        }
        while (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication && MayRetryTransient(ref retries, deadline));

        ThrowIfReadRefused(type);

        return type;
    }

    /// <summary>
    /// Retries a Kahuna get call that returns <see cref="KeyValueResponseType.MustRetry"/> up to
    /// <see cref="MaxKahunaRetries"/> times with the <see cref="RetryDelayMs"/> back-off, and starts no
    /// new attempt after <see cref="TransientRetryWindowMs"/>. MustRetry is a transient condition that
    /// occurs when a key has an active write intent from a 2PC prepare phase that hasn't committed or
    /// rolled back yet. The transient answer is returned when the budget ends; the caller must not
    /// decode it as an absence.
    /// </summary>
    internal static async Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> RetryOnMustRetry(
        Func<Task<(KeyValueResponseType, ReadOnlyKeyValueEntry?)>> fn,
        CancellationToken ct)
    {
        KeyValueResponseType type;
        ReadOnlyKeyValueEntry? entry;
        int retries = 0;
        long deadline = TransientRetryDeadlineTicks();

        do
        {
            (type, entry) = await InvokeOrTransient(fn, (KeyValueResponseType.MustRetry, null), ct).ConfigureAwait(false);
            if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
            {
                ServerDiagnostics.AddKvRetryWait("mustretry_2560");
                await Task.Delay(RetryDelayMs(retries), ct).ConfigureAwait(false);
            }
        }
        while (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication && MayRetryTransient(ref retries, deadline));

        ThrowIfReadRefused(type);

        return (type, entry);
    }

    /// <summary>
    /// The get retry with the arguments of the call passed as <paramref name="state"/> to a static
    /// <paramref name="fn"/>: the per-read form of <see cref="RetryOnMustRetry(Func{Task{ValueTuple{KeyValueResponseType, ReadOnlyKeyValueEntry}}}, CancellationToken)"/>,
    /// with the same retry contract. A point read on a hot path then allocates no closure and no
    /// delegate per call, a read Kahuna answers synchronously (a published head record) completes
    /// without a task object on either side (<paramref name="fn"/> returns the
    /// <see cref="ValueTask{TResult}"/> of <see cref="IKahuna.LocateAndTryGetValue"/> as it is, awaited
    /// once here), and a read that suspends boxes one state machine here, not two: the transport guard
    /// of <see cref="InvokeOrTransient{T}"/> is inlined around each attempt.
    /// </summary>
    internal static async ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)> RetryOnMustRetry<TState>(
        Func<TState, ValueTask<(KeyValueResponseType, ReadOnlyKeyValueEntry?)>> fn,
        TState state,
        CancellationToken ct)
    {
        KeyValueResponseType type;
        ReadOnlyKeyValueEntry? entry;
        int retries = 0;
        long deadline = TransientRetryDeadlineTicks();

        do
        {
            try
            {
                using QueryStageProfile.KahunaScope kahunaCall = QueryStageProfile.MeasureKahuna(KahunaCallKind.KeyValue);
                (type, entry) = await fn(state).ConfigureAwait(false);
            }
            catch (RpcException ex) when (IsTransientTransportFailure(ex, ct))
            {
                ServerDiagnostics.AddKvRetryWait("transport_unreachable");
                (type, entry) = (KeyValueResponseType.MustRetry, null);
            }

            if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
            {
                ServerDiagnostics.AddKvRetryWait("mustretry_2560");
                await Task.Delay(RetryDelayMs(retries), ct).ConfigureAwait(false);
            }
        }
        while (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication && MayRetryTransient(ref retries, deadline));

        ThrowIfReadRefused(type);

        return (type, entry);
    }

    /// <summary>
    /// Retries a Kahuna set/delete call that returns <see cref="KeyValueResponseType.MustRetry"/>.
    /// </summary>
    internal static async Task<KeyValueWriteAnswer> RetryOnMustRetry(
        Func<Task<KeyValueWriteAnswer>> fn,
        CancellationToken ct)
    {
        KeyValueWriteAnswer answer;
        int retries = 0;
        long deadline = TransientRetryDeadlineTicks();

        do
        {
            answer = await InvokeOrTransient(fn, new KeyValueWriteAnswer(KeyValueResponseType.MustRetry, 0L, HLCTimestamp.Zero), ct).ConfigureAwait(false);
            if (answer.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
            {
                ServerDiagnostics.AddKvRetryWait("mustretry_2583");
                await Task.Delay(RetryDelayMs(retries), ct).ConfigureAwait(false);
            }
        }
        while (answer.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication && MayRetryTransient(ref retries, deadline));

        ThrowIfReadRefused(answer.Type);

        return answer;
    }

    /// <summary>
    /// Retries a Kahuna lock-acquire call that returns <see cref="KeyValueResponseType.MustRetry"/>.
    /// </summary>
    internal static async Task<(KeyValueResponseType, string, KeyValueDurability)> RetryOnMustRetry(
        Func<Task<(KeyValueResponseType, string, KeyValueDurability)>> fn,
        CancellationToken ct)
    {
        KeyValueResponseType type;
        string endpoint;
        KeyValueDurability durability;
        int retries = 0;
        long deadline = TransientRetryDeadlineTicks();

        do
        {
            (type, endpoint, durability) = await InvokeOrTransient(fn, (KeyValueResponseType.MustRetry, "", KeyValueDurability.Persistent), ct).ConfigureAwait(false);
            if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
            {
                ServerDiagnostics.AddKvRetryWait("mustretry_2606");
                await Task.Delay(RetryDelayMs(retries), ct).ConfigureAwait(false);
            }
        }
        while (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication && MayRetryTransient(ref retries, deadline));

        ThrowIfReadRefused(type);

        return (type, endpoint, durability);
    }

    /// <summary>
    /// Deadline-aware form of the set/delete retry: every transient iteration also checks the
    /// wall-clock deadline and throws <see cref="CamusDBErrorCodes.TransactionMustRetry"/> the moment
    /// it elapses, so a deadlocked pair both abort within roughly
    /// <see cref="CamusDBOptions.LockWaitDeadlineMs"/> instead of after the full retry budget.
    /// A <see cref="KeyValueResponseType.WaitingForReplication"/> answer is a wait on the store, not
    /// on another transaction, and runs on the replication-wait deadline instead, with no attempt cap.
    /// The record anchor of every answer, a <c>MustRetry</c> included, is folded onto
    /// <paramref name="tx"/> (<see cref="KvTransaction.CaptureRecordAnchor"/>), so a commit or a rollback
    /// sent after the node of the coordinator session is lost still reaches the transaction's record,
    /// even when that node died before the close answered.
    /// </summary>
    internal async Task<KeyValueWriteAnswer> RetryOnMustRetryLocked(
        KvTransaction? tx,
        string operation,
        string key,
        Func<Task<KeyValueWriteAnswer>> fn,
        CancellationToken ct)
    {
        long deadline = LockWaitDeadlineTicks();
        long replicationDeadline = ReplicationWaitDeadlineTicks();
        KeyValueWriteAnswer answer;
        int retries = 0;
        int rounds = 0;

        do
        {
            answer = await InvokeOrTransient(fn, new KeyValueWriteAnswer(KeyValueResponseType.MustRetry, 0L, HLCTimestamp.Zero), ct).ConfigureAwait(false);
            tx?.CaptureRecordAnchor(answer.RecordAnchorKey);
            if (answer.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
            {
                ThrowIfTransientDeadlinePassed(tx, operation, key, answer.Type, deadline, replicationDeadline);
                ServerDiagnostics.AddKvRetryWait("mustretry_locked_2831");
                await Task.Delay(RetryDelayMs(rounds++), ct).ConfigureAwait(false);
            }
        }
        // A lag answer spends no attempt of the budget: its loop is bounded by the replication-wait
        // deadline alone, and the backoff keeps growing on its own round counter up to the cap.
        while (answer.Type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication
               && (answer.Type == KeyValueResponseType.WaitingForReplication || ++retries < MaxKahunaRetries));

        ThrowIfReadRefused(answer.Type);

        return answer;
    }

    /// <summary>
    /// Ends a single-key retry loop whose budget ran out: the lock-wait deadline for a
    /// <see cref="KeyValueResponseType.MustRetry"/> answer (a conflict, or a proposal the store turned
    /// away), the replication-wait deadline for a <see cref="KeyValueResponseType.WaitingForReplication"/>
    /// answer. Each throws the message of its own budget.
    /// </summary>
    private void ThrowIfTransientDeadlinePassed(KvTransaction? tx, string operation, string key, KeyValueResponseType type, long lockDeadline, long replicationDeadline)
    {
        long now = Stopwatch.GetTimestamp();

        if (type == KeyValueResponseType.WaitingForReplication)
        {
            if (now >= replicationDeadline)
                throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, messages.ReplicationWaitDeadlineMessage(tx, operation, [key]));
            return;
        }

        if (now >= lockDeadline)
            throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, messages.LockWaitDeadlineMessage(tx, operation, [key]));
    }

    /// <summary>
    /// Deadline-aware form of the lock-acquire retry. See the sibling overload for the deadline rule.
    /// </summary>
    internal async Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp)> RetryOnMustRetryLocked(
        KvTransaction? tx,
        string operation,
        string key,
        Func<Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp)>> fn,
        CancellationToken ct)
    {
        long deadline = LockWaitDeadlineTicks();
        long replicationDeadline = ReplicationWaitDeadlineTicks();
        KeyValueResponseType type;
        string endpoint;
        KeyValueDurability durability;
        HLCTimestamp holder;
        int retries = 0;
        int rounds = 0;

        do
        {
            (type, endpoint, durability, holder) = await InvokeOrTransient(fn, (KeyValueResponseType.MustRetry, "", KeyValueDurability.Persistent, HLCTimestamp.Zero), ct).ConfigureAwait(false);
            if (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication)
            {
                ThrowIfTransientDeadlinePassed(tx, operation, key, type, deadline, replicationDeadline);
                ServerDiagnostics.AddKvRetryWait("mustretry_locked_2860");
                await Task.Delay(RetryDelayMs(rounds++), ct).ConfigureAwait(false);
            }
        }
        while (type is KeyValueResponseType.MustRetry or KeyValueResponseType.WaitingForReplication
               && (type == KeyValueResponseType.WaitingForReplication || ++retries < MaxKahunaRetries));

        ThrowIfReadRefused(type);

        return (type, endpoint, durability, holder);
    }

    /// <summary>
    /// Deadline-aware set/delete retry that also registers the operation with the transaction
    /// coordinator. See the class summary for why the operation id is minted once and reused.
    /// </summary>
    internal Task<KeyValueWriteAnswer> RetryOnMustRetryRegistered(
        KvTransaction tx,
        string operation,
        string key,
        Func<string, TransactionOperationId, Task<KeyValueWriteAnswer>> fn,
        CancellationToken ct)
    {
        TransactionOperationId operationId = TransactionOperationId.NewRandom();
        return RetryOnMustRetryLocked(tx, operation, key, () => fn(tx.CoordinatorKey, operationId), ct);
    }

    /// <summary>
    /// Deadline-aware lock-acquire retry that also registers the operation with the transaction
    /// coordinator. See the class summary for why the operation id is minted once and reused.
    /// </summary>
    internal Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp)> RetryOnMustRetryRegistered(
        KvTransaction tx,
        string operation,
        string key,
        Func<string, TransactionOperationId, Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp)>> fn,
        CancellationToken ct)
    {
        TransactionOperationId operationId = TransactionOperationId.NewRandom();
        return RetryOnMustRetryLocked(tx, operation, key, () => fn(tx.CoordinatorKey, operationId), ct);
    }
}
