
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using Kahuna;
using Kahuna.Server.Locks.Data;
using Kahuna.Shared.Locks;
using Kommander;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Catalogs.Transactional;

/// <summary>
/// The DDL lock of one database: a Kahuna distributed lock that one DDL transaction holds from its first
/// schema change until it ends, and that the schema statements outside a DDL transaction hold together
/// while any of them runs, when transactional DDL is on. One lock per database: two DDL transactions of the
/// same database never build change sets against the same base, so the second waits instead of failing at
/// its commit.
///
/// <para><b>Two kinds of holder.</b> A DDL transaction takes the lock alone (<see cref="AcquireAsync"/>):
/// its owner value is unique. The schema statements outside a DDL transaction take it with one owner value
/// that all of them use on every node (<see cref="AcquireForStatementsAsync"/>), so they do not exclude each
/// other; <see cref="SchemaDdlGate"/> serializes them as it does when transactional DDL is off, and a
/// <c>CREATE TABLE</c> runs beside an index build that takes an hour. Kahuna frees a lock for its whole
/// owner value, so an unlock by one node would free it under the statements of another node. Each node
/// therefore shows a statement mark while its statements run (<see cref="StatementMarkOf"/>), and the last
/// statement of a node unlocks only when no other node shows its mark. A node shows its mark before it
/// asks for the lock. When a mark could not be taken or read, the lock can still be freed under running
/// statements; their renewer takes it again within
/// <see cref="StatementRenewIntervalMs"/>, and a transaction that took it in between is refused at its next
/// statement or at its commit when the statements moved the schema.</para>
///
/// <para><b>A Kahuna lock, so a transaction on any node can hold it.</b> The in-memory
/// <see cref="SchemaDdlGate"/> serializes proposals on one node only, and an explicit transaction can
/// run its statements on any node.</para>
///
/// <para><b>Order rule: take this lock before the <see cref="SchemaDdlGate"/> semaphore, on every
/// path.</b> A DDL transaction takes the semaphore at its commit while it holds this lock. A path that
/// held the semaphore and then waited for this lock would wait for that commit, and the commit would
/// wait for the semaphore.</para>
///
/// <para><b>A lost lock costs serialization, never correctness.</b> The lease lapses when its holder's
/// process dies, and a leader change of the lock's partition can lose it. The change set's base-version
/// check and the pending-change-set rule of the schema log keep the schema correct without it; a
/// transaction whose base moved fails at its commit with the retryable
/// <see cref="CamusDBErrorCodes.TransactionConflict"/>.</para>
///
/// <para><b>What the next holder does for a transaction that lost it.</b> A constraint, an index or a column
/// that a DDL transaction staged on a shared table is in the shared schema before the transaction commits,
/// and the base-version check does not tell it from a committed one. So every holder removes the staged
/// elements of the transactions that no longer hold the lock, before it reads the schema
/// (<see cref="SchemaChangeCoordinator.SettleAbandonedOwnedJobsAsync"/>), and a transaction removes its own
/// staged elements at its rollback only while it holds the lock (<see cref="ConfirmHeldAsync"/>). For the
/// same reason a transaction stages a step on a shared table only after Kahuna confirmed the lock
/// (<see cref="TransactionSchemaOverlay.RequireDdlLockForStagedStepAsync"/>): the next holder looks for
/// leftovers once, when it takes the lock.</para>
///
/// <para><b>Order of the waiters.</b> Kahuna gives a freed lock to whoever asks first and keeps no list of
/// waiters, so the order is kept here: the waiters get the lock in the order in which they arrived, on
/// whichever node. The acquisitions of one node stand in a line (<see cref="DdlLockQueue"/>). The first of
/// each line takes the waiter slot of its node, a second Kahuna lock (<see cref="WaiterSlotOf"/>) whose
/// owner value holds the time at which the waiter arrived, from the hybrid logical clock. A waiter reads
/// the slots of the other nodes and asks for the DDL lock only while no slot holds an earlier arrival. An
/// acquisition asks without waiting only when no acquisition of its node waits and every slot is free. So
/// a transaction that begins while another one waits goes behind it, and a client that commits and begins
/// again does not take the lock back from the waiters.</para>
///
/// <para>The slots order the waiters and exclude nobody. A waiter whose node stops loses its slot after
/// <see cref="WaiterSlotLeaseMs"/>, a node reads only the slots of the nodes it knows, and two waiters can
/// read each other's slots a moment apart. In each case two waiters ask for the DDL lock at once, and they
/// lose the order between them and nothing else.</para>
///
/// <para>The schema statements outside a transaction keep sharing the lock: a statement joins the
/// statements of another node that hold it, whoever waits, also when it stood in line before they got
/// the lock. The first statement of a node waits in line like a transaction while a transaction holds the
/// lock.</para>
///
/// <para>The lease is short and a renewer extends it while the holder is alive, so a crashed holder
/// blocks DDL for at most one lease.</para>
/// </summary>
internal sealed class TransactionalDdlLock : IAsyncDisposable
{
    /// <summary>How long a holder keeps the lock without a renewal.</summary>
    internal const int LeaseMs = 30_000;

    /// <summary>How often the renewer extends the lease of a DDL transaction.</summary>
    private const int RenewIntervalMs = 10_000;

    /// <summary>
    /// How often the renewer of the statements of one node extends their lease, and takes the lock again
    /// when the last statement of another node freed it.
    /// </summary>
    private const int StatementRenewIntervalMs = 2_000;

    /// <summary>The owner value of every schema statement outside a DDL transaction, on every node.</summary>
    private static readonly byte[] StatementOwner = "ddl:statement"u8.ToArray();

    /// <summary>
    /// How long an acquisition waits for another holder before it gives up with the retryable
    /// <see cref="CamusDBErrorCodes.TransactionMustRetry"/>.
    /// </summary>
    internal static readonly TimeSpan DefaultWaitTimeout = TimeSpan.FromSeconds(30);

    private const int MaxTransientRetries = 10;

    /// <summary>How often the waiter that arrived first asks for the lock. It is the only one that asks.</summary>
    private const int LockPollMs = 10;

    /// <summary>How often a waiter that is not the first reads the slots of the other nodes.</summary>
    private const int WaiterPollMs = 20;

    /// <summary>
    /// How long a waiter keeps the slot of its node without a renewal. The other nodes wait behind a slot
    /// whose waiter arrived before theirs, also when its process died, so the lease is short.
    /// </summary>
    internal const int WaiterSlotLeaseMs = 3_000;

    /// <summary>How often a waiter extends the lease of its slot.</summary>
    private const int WaiterSlotExtendMs = 1_000;

    /// <summary>How many times a release reads a statement mark that is changing hands.</summary>
    private const int StatementMarkReadAttempts = 20;

    private const int StatementMarkReadPauseMs = 25;

    private readonly IKahuna kahuna;

    private readonly string resource;

    private readonly byte[] owner;

    private readonly ILogger? logger;

    private readonly CancellationTokenSource renewal = new();

    private Task renewer = Task.CompletedTask;

    /// <summary>The statement mark of this node, for the holder of the statements; see <see cref="MarkStatementsOfThisNodeAsync"/>.</summary>
    private string? statementMark;

    private byte[]? statementMarkOwner;

    private IRaft? statementNode;

    private string? databaseId;

    private int released;

    private int lost;

    private TransactionalDdlLock(IKahuna kahuna, string resource, byte[] owner, ILogger? logger)
    {
        this.kahuna = kahuna;
        this.resource = resource;
        this.owner = owner;
        this.logger = logger;
    }

    /// <summary>
    /// True while the lock is known to be lost: its lease lapsed, or another holder took it. Only the
    /// renewer of <see cref="AcquireForStatementsAsync"/> gets it back.
    /// </summary>
    internal bool IsLost => Volatile.Read(ref lost) != 0;

    /// <summary>
    /// True from the take of the lock until <see cref="ReleaseAsync"/> starts, unless the lock is known to be
    /// lost (<see cref="IsLost"/>). Reads local state only and asks Kahuna nothing, so a lease that lapsed
    /// while the node was stopped counts as held until the renewer or <see cref="ConfirmHeldAsync"/> sees
    /// it. For a report such as <c>SHOW TRANSACTIONS</c>; work that only the holder may do calls
    /// <see cref="ConfirmHeldAsync"/>.
    /// </summary>
    internal bool IsHeld => Volatile.Read(ref released) == 0 && !IsLost;

    private bool IsStatementHolder => ReferenceEquals(owner, StatementOwner);

    /// <summary>The Kahuna lock resource of a database's DDL lock.</summary>
    internal static string ResourceOf(string databaseId) => $"{databaseId}/meta/ddllock";

    /// <summary>
    /// The Kahuna lock resource of the waiter slot that the node at <paramref name="nodeEndpoint"/> has for
    /// a database's DDL lock. The first waiter of that node holds it, and its owner value says when the
    /// waiter arrived.
    /// </summary>
    internal static string WaiterSlotOf(string databaseId, string nodeEndpoint) => $"{databaseId}/meta/ddllock-waiter:{nodeEndpoint}";

    /// <summary>
    /// The Kahuna lock resource of the statement mark that the node at <paramref name="nodeEndpoint"/> has
    /// for a database's DDL lock. The node holds it while schema statements run on it outside a transaction.
    /// </summary>
    internal static string StatementMarkOf(string databaseId, string nodeEndpoint) => $"{databaseId}/meta/ddllock-statements:{nodeEndpoint}";

    /// <summary>
    /// Takes the DDL lock of <paramref name="database"/>, waiting up to <paramref name="waitTimeout"/> for
    /// another holder. The owner value is unique per acquisition, so Kahuna never treats a second
    /// acquisition as a re-entry of the first.
    /// </summary>
    internal static async Task<TransactionalDdlLock> AcquireAsync(
        DatabaseDescriptor database, TimeSpan waitTimeout, ILogger? logger, CancellationToken cancellationToken = default)
    {
        TransactionalDdlLock acquired = new(
            database.Kahuna.Kahuna, ResourceOf(database.Id), NewOwner(), logger);

        await acquired.TakeAsync(database, waitTimeout, cancellationToken).ConfigureAwait(false);
        acquired.StartRenewer();

        return acquired;
    }

    /// <summary>
    /// Takes the DDL lock of <paramref name="database"/> for the schema statements of this node that run
    /// outside a DDL transaction, waiting up to <paramref name="waitTimeout"/> for a DDL transaction. Only
    /// <see cref="StatementDdlLock"/> calls it: it counts the statements, so that one holder serves them all.
    /// </summary>
    internal static async Task<TransactionalDdlLock> AcquireForStatementsAsync(
        DatabaseDescriptor database, TimeSpan waitTimeout, ILogger? logger, CancellationToken cancellationToken = default)
    {
        TransactionalDdlLock acquired = new(
            database.Kahuna.Kahuna, ResourceOf(database.Id), StatementOwner, logger);

        // The mark shows before the lock is asked for, so that no other node frees the lock between the
        // moment this node has it and the moment its mark shows.
        await acquired.MarkStatementsOfThisNodeAsync(database).ConfigureAwait(false);

        try
        {
            await acquired.TakeAsync(database, waitTimeout, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await acquired.FreeStatementMarkAsync().ConfigureAwait(false);
            throw;
        }

        acquired.StartRenewer();

        return acquired;
    }

    /// <summary>
    /// Takes the statement mark of this node: a Kahuna lock that says that schema statements run here outside
    /// a transaction. The statements of every node hold the DDL lock with one owner value, so an unlock by
    /// one node frees it for all of them. A node therefore unlocks only when no other node shows its mark
    /// (<see cref="ReleaseAsync"/>); otherwise a waiting transaction would take the lock while the statements
    /// of the other node still run. The owner value of the mark is fixed for the node, so a node that
    /// restarts takes its own mark again. Best effort: without the mark, another node can free the lock
    /// under these statements; see "Two kinds of holder" in the class summary.
    /// </summary>
    private async Task MarkStatementsOfThisNodeAsync(DatabaseDescriptor database)
    {
        IRaft node = database.Kahuna.Raft;
        string local = node.GetLocalEndpoint();
        string mark = StatementMarkOf(database.Id, local);
        byte[] markOwner = System.Text.Encoding.UTF8.GetBytes($"ddl:statements:{local}");

        try
        {
            for (int transient = 1; ; transient++)
            {
                (LockResponseType type, _) = await kahuna.LocateAndTryLock(
                    mark, markOwner, LeaseMs, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);

                if (type == LockResponseType.Locked)
                {
                    statementNode = node;
                    databaseId = database.Id;
                    statementMark = mark;
                    statementMarkOwner = markOwner;
                    return;
                }

                if (type is LockResponseType.MustRetry or LockResponseType.WaitingForReplication && transient < MaxTransientRetries)
                {
                    await Task.Delay(transient * 10).ConfigureAwait(false);
                    continue;
                }

                logger?.LogWarning("The statement mark {Resource} of the DDL lock could not be taken ({Type})", mark, type);
                return;
            }
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex, "The statement mark {Resource} of the DDL lock could not be taken", mark);
        }
    }

    /// <summary>
    /// Extends the statement mark of this node, and takes it again when its lease lapsed. The second call is
    /// not cancellable for the reason given in <see cref="RenewLoopAsync"/>: a release waits for the renewer
    /// and then frees the mark, and a mark taken after that would stay for a whole lease.
    /// </summary>
    private async Task KeepStatementMarkAsync(CancellationToken cancellationToken)
    {
        if (statementMark is null || statementMarkOwner is null)
            return;

        (LockResponseType type, _) = await kahuna.LocateAndTryExtendLock(
            statementMark, statementMarkOwner, LeaseMs, LockDurability.Persistent, cancellationToken).ConfigureAwait(false);

        if (type is LockResponseType.InvalidOwner or LockResponseType.LockDoesNotExist)
            await kahuna.LocateAndTryLock(
                statementMark, statementMarkOwner, LeaseMs, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Frees the statement mark of this node and says whether another node shows its own, which means that
    /// its statements still run and need the DDL lock. A mark that is changing hands is read again for a
    /// short time. When no definite answer comes, the answer is false and the lock is freed, as it was before
    /// the marks existed.
    /// </summary>
    private async Task<bool> LeaveStatementMarkAsync()
    {
        if (statementMark is null || statementMarkOwner is null || statementNode is null || databaseId is null)
            return false;

        await FreeStatementMarkAsync().ConfigureAwait(false);

        try
        {
            string local = statementNode.GetLocalEndpoint();
            IList<RaftNode> peers = statementNode.GetNodes();

            for (int attempt = 0; attempt < StatementMarkReadAttempts; attempt++)
            {
                bool definite = true;

                for (int i = 0; i < peers.Count; i++)
                {
                    if (string.Equals(peers[i].Endpoint, local, StringComparison.Ordinal))
                        continue;

                    (LockResponseType type, _) = await kahuna.LocateAndGetLock(
                        StatementMarkOf(databaseId, peers[i].Endpoint), LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);

                    if (type == LockResponseType.Got)
                        return true;

                    if (type != LockResponseType.LockDoesNotExist)
                        definite = false;
                }

                if (definite)
                    return false;

                await Task.Delay(StatementMarkReadPauseMs).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex, "The statement marks of the DDL lock {Resource} could not be read; the lock is freed", resource);
        }

        return false;
    }

    /// <summary>Frees the statement mark of this node. Best effort: a failed unlock leaves its lease to lapse.</summary>
    private async Task FreeStatementMarkAsync()
    {
        if (statementMark is null || statementMarkOwner is null)
            return;

        try
        {
            await kahuna.LocateAndTryUnlock(statementMark, statementMarkOwner, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex, "Failed to free the statement mark {Resource} of the DDL lock; its lease lapses in {LeaseMs} ms", statementMark, LeaseMs);
        }
    }

    private static byte[] NewOwner() => System.Text.Encoding.UTF8.GetBytes($"ddl:{Guid.NewGuid():N}");

    /// <summary>
    /// Takes the lock for this holder, in the order described under "Order of the waiters" in the class
    /// summary, and throws <see cref="Busy"/> when <paramref name="waitTimeout"/> ends first.
    /// </summary>
    private async Task TakeAsync(DatabaseDescriptor database, TimeSpan waitTimeout, CancellationToken cancellationToken)
    {
        long deadline = Environment.TickCount64 + (long)waitTimeout.TotalMilliseconds;

        IRaft raft = database.Kahuna.Raft;
        HLCTimestamp arrived = raft.HybridLogicalClock.SendOrLocalEvent(raft.GetLocalNodeId());

        DdlLockQueue queue = database.DdlLockQueue;
        string[] slots = WaiterSlotsOf(database.Id, raft);

        if (await MayTryAtOnceAsync(queue, slots, cancellationToken).ConfigureAwait(false)
            && await TryAtOnceAsync(database, cancellationToken).ConfigureAwait(false))
            return;

        DdlLockQueue.Turn turn;

        try
        {
            turn = await queue.EnterAsync(Left(deadline), cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            throw Busy(database, waitTimeout);
        }

        using (turn)
        {
            // The slot of this node is free unless the waiter before this one is still leaving it, or a
            // waiter of this node's earlier process left its lease behind.
            string slot = slots[0];
            byte[] waiter = WaiterOwner(arrived);

            while (!await TryOnceAsync(database, slot, waiter, WaiterSlotLeaseMs, cancellationToken).ConfigureAwait(false))
            {
                if (Environment.TickCount64 >= deadline)
                    throw Busy(database, waitTimeout);

                await Task.Delay(WaiterPollMs, cancellationToken).ConfigureAwait(false);
            }

            try
            {
                long extendAt = Environment.TickCount64 + WaiterSlotExtendMs;

                while (true)
                {
                    bool first = await IsFirstWaiterAsync(slots, waiter, cancellationToken).ConfigureAwait(false);

                    // A statement joins the statements that hold the lock, whatever its place among the waiters.
                    bool mayAsk = first || (IsStatementHolder && await StatementsHoldLockAsync(cancellationToken).ConfigureAwait(false));

                    if (mayAsk && await TryOnceAsync(database, resource, owner, LeaseMs, cancellationToken).ConfigureAwait(false))
                        return;

                    long now = Environment.TickCount64;

                    if (now >= deadline)
                        throw Busy(database, waitTimeout);

                    if (now >= extendAt)
                    {
                        await KeepWaiterSlotAsync(slot, waiter, cancellationToken).ConfigureAwait(false);
                        extendAt = Environment.TickCount64 + WaiterSlotExtendMs;
                    }

                    await Task.Delay(first ? LockPollMs : WaiterPollMs, cancellationToken).ConfigureAwait(false);
                }
            }
            finally
            {
                await LeaveWaiterSlotAsync(slot, waiter).ConfigureAwait(false);
            }
        }
    }

    private static TimeSpan Left(long deadline) =>
        TimeSpan.FromMilliseconds(Math.Max(0, deadline - Environment.TickCount64));

    /// <summary>
    /// The waiter slots of a database, one per node that this node knows, with the slot of this node first.
    /// A node that is not known here yet has a slot that is not read, which costs the order with its waiter.
    /// </summary>
    private static string[] WaiterSlotsOf(string databaseId, IRaft raft)
    {
        string local = raft.GetLocalEndpoint();
        IList<RaftNode> peers = raft.GetNodes();

        List<string> slots = new(peers.Count + 1) { WaiterSlotOf(databaseId, local) };

        for (int i = 0; i < peers.Count; i++)
        {
            if (!string.Equals(peers[i].Endpoint, local, StringComparison.Ordinal))
                slots.Add(WaiterSlotOf(databaseId, peers[i].Endpoint));
        }

        return slots.ToArray();
    }

    /// <summary>
    /// The owner value that a waiter writes to the slot of its node: the time at which it arrived, in a form
    /// whose byte order is the time order, then a unique part. The other nodes read it to see who came first.
    /// </summary>
    private static byte[] WaiterOwner(HLCTimestamp arrived) => System.Text.Encoding.UTF8.GetBytes(
        string.Create(System.Globalization.CultureInfo.InvariantCulture, $"ddlwait:{arrived.L:D19}{arrived.C:D10}{arrived.N:D10}:{Guid.NewGuid():N}"));

    /// <summary>
    /// True when this acquisition may ask for the lock without standing in line: no acquisition of this node
    /// waits, and no slot of any node holds a waiter. An acquisition that asked at once while another one
    /// waits would take the lock in the moment between its release and the waiter's next attempt, which is
    /// how a waiter was passed by every transaction that arrived after it.
    /// <para>A schema statement outside a transaction also asks at once while the statements of another node
    /// hold the lock, whoever waits: the statements share the lock and never wait for each other.</para>
    /// </summary>
    private async Task<bool> MayTryAtOnceAsync(DdlLockQueue queue, string[] slots, CancellationToken cancellationToken)
    {
        if (queue.IsIdle && await NoWaiterAsync(slots, cancellationToken).ConfigureAwait(false))
            return true;

        return IsStatementHolder && await StatementsHoldLockAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>True when the schema statements outside a transaction hold the DDL lock now, on any node.</summary>
    private async Task<bool> StatementsHoldLockAsync(CancellationToken cancellationToken)
    {
        (LockResponseType answer, ReadOnlyLockEntry? holder) = await kahuna.LocateAndGetLock(
            resource, LockDurability.Persistent, cancellationToken).ConfigureAwait(false);

        return answer == LockResponseType.Got && holder?.Owner is { } current && current.AsSpan().SequenceEqual(StatementOwner);
    }

    /// <summary>
    /// Reads every slot. An answer that is neither "held" nor "free" (a slot that is changing hands, a
    /// partition without a leader) comes back as it is, and each caller decides what it means.
    /// </summary>
    private async Task<(LockResponseType Type, ReadOnlyLockEntry? Entry)[]> ReadWaiterSlotsAsync(
        string[] slots, int from, CancellationToken cancellationToken)
    {
        if (slots.Length - from <= 0)
            return [];

        Task<(LockResponseType, ReadOnlyLockEntry?)>[] reads = new Task<(LockResponseType, ReadOnlyLockEntry?)>[slots.Length - from];

        for (int i = from; i < slots.Length; i++)
            reads[i - from] = kahuna.LocateAndGetLock(slots[i], LockDurability.Persistent, cancellationToken);

        return await Task.WhenAll(reads).ConfigureAwait(false);
    }

    /// <summary>True when Kahuna says of every slot that no waiter holds it.</summary>
    private async Task<bool> NoWaiterAsync(string[] slots, CancellationToken cancellationToken)
    {
        foreach ((LockResponseType type, _) in await ReadWaiterSlotsAsync(slots, 0, cancellationToken).ConfigureAwait(false))
        {
            if (type != LockResponseType.LockDoesNotExist)
                return false;
        }

        return true;
    }

    /// <summary>
    /// True when no slot of another node holds a waiter that arrived before <paramref name="waiter"/>. A
    /// slot whose answer is not definite counts as an earlier waiter for this round, because a waiter that
    /// is taking its slot can be the earlier one; the caller reads again within
    /// <see cref="WaiterPollMs"/>.
    /// </summary>
    private async Task<bool> IsFirstWaiterAsync(string[] slots, byte[] waiter, CancellationToken cancellationToken)
    {
        foreach ((LockResponseType type, ReadOnlyLockEntry? entry) in await ReadWaiterSlotsAsync(slots, 1, cancellationToken).ConfigureAwait(false))
        {
            if (type == LockResponseType.LockDoesNotExist)
                continue;

            if (type != LockResponseType.Got || entry?.Owner is not { } other)
                return false;

            if (other.AsSpan().SequenceCompareTo(waiter) < 0)
                return false;
        }

        return true;
    }

    /// <summary>
    /// Asks for the lock without waiting for a holder. An answer that says the lock is between two states
    /// (a release that is still replicating, a leader that is not known yet) is asked again a few times.
    /// </summary>
    private async Task<bool> TryAtOnceAsync(DatabaseDescriptor database, CancellationToken cancellationToken)
    {
        for (int transient = 1; ; transient++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            (LockResponseType type, _) = await kahuna.LocateAndTryLock(
                resource, owner, LeaseMs, LockDurability.Persistent, cancellationToken).ConfigureAwait(false);

            if (type == LockResponseType.Locked)
                return true;

            if (type is LockResponseType.MustRetry or LockResponseType.WaitingForReplication && transient < MaxTransientRetries)
            {
                await Task.Delay(transient * 10, cancellationToken).ConfigureAwait(false);
                continue;
            }

            RequireWaitable(database, type);
            return false;
        }
    }

    /// <summary>One attempt at a lock of the database. False when another owner has it or the answer was transient.</summary>
    private async Task<bool> TryOnceAsync(
        DatabaseDescriptor database, string lockResource, byte[] lockOwner, int leaseMs, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        (LockResponseType type, _) = await kahuna.LocateAndTryLock(
            lockResource, lockOwner, leaseMs, LockDurability.Persistent, cancellationToken).ConfigureAwait(false);

        if (type == LockResponseType.Locked)
            return true;

        RequireWaitable(database, type);
        return false;
    }

    /// <summary>Throws the retryable refusal for an answer that a later attempt cannot change.</summary>
    private static void RequireWaitable(DatabaseDescriptor database, LockResponseType type)
    {
        if (type is not (LockResponseType.Busy or LockResponseType.MustRetry or LockResponseType.WaitingForReplication))
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionMustRetry,
                $"The DDL lock of database '{database.Name}' could not be taken ({type}); retry the statement");
    }

    /// <summary>
    /// Extends the lease of the waiter's slot. Best effort: a slot that lapses hides this waiter from the
    /// other nodes, which costs its place in the order and nothing else.
    /// </summary>
    private async Task KeepWaiterSlotAsync(string slot, byte[] waiter, CancellationToken cancellationToken)
    {
        try
        {
            await kahuna.LocateAndTryExtendLock(
                slot, waiter, WaiterSlotLeaseMs, LockDurability.Persistent, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "The waiter slot {Resource} of the DDL lock could not be extended", slot);
        }
    }

    /// <summary>Frees the slot for the next waiter of this node. Best effort: a failed unlock leaves its short lease to lapse.</summary>
    private async Task LeaveWaiterSlotAsync(string slot, byte[] waiter)
    {
        try
        {
            await kahuna.LocateAndTryUnlock(slot, waiter, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex,
                "Failed to leave the waiter slot {Resource} of the DDL lock; its lease lapses in {LeaseMs} ms", slot, WaiterSlotLeaseMs);
        }
    }

    /// <summary>The retryable refusal of a wait for the DDL lock that another holder did not free in time.</summary>
    internal static CamusDBException Busy(DatabaseDescriptor database, TimeSpan waitTimeout) => new(
        CamusDBErrorCodes.TransactionMustRetry,
        $"Another transaction or schema statement holds the DDL lock of database '{database.Name}' and did not end within " +
        $"{(long)waitTimeout.TotalMilliseconds} ms; commit or roll back that transaction, or let the statement end, then retry");

    /// <summary>
    /// Takes the DDL lock of <paramref name="database"/> when nobody holds it, without waiting for a
    /// holder, and returns null when another holder has it. A transient refusal is retried a few times.
    /// For a background check that must not stall behind an open DDL transaction: the resume of a staged
    /// job that a transaction owns, which needs to know that no DDL transaction is open.
    /// </summary>
    internal static Task<TransactionalDdlLock?> TryAcquireAsync(
        DatabaseDescriptor database, ILogger? logger, CancellationToken cancellationToken = default) =>
        TryAcquireAsync(database.Kahuna.Kahuna, ResourceOf(database.Id), logger, cancellationToken);

    /// <summary>
    /// <see cref="TryAcquireAsync(DatabaseDescriptor, ILogger?, CancellationToken)"/> for the lock named
    /// <paramref name="resource"/> on <paramref name="kahuna"/>.
    /// </summary>
    internal static async Task<TransactionalDdlLock?> TryAcquireAsync(
        IKahuna kahuna, string resource, ILogger? logger, CancellationToken cancellationToken = default)
    {
        byte[] owner = NewOwner();

        for (int transient = 1; ; transient++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            (LockResponseType type, _) = await kahuna.LocateAndTryLock(
                resource, owner, LeaseMs, LockDurability.Persistent, cancellationToken).ConfigureAwait(false);

            if (type == LockResponseType.Locked)
            {
                TransactionalDdlLock acquired = new(kahuna, resource, owner, logger);
                acquired.StartRenewer();
                return acquired;
            }

            if (type is LockResponseType.MustRetry or LockResponseType.WaitingForReplication && transient < MaxTransientRetries)
            {
                await Task.Delay(transient * 10, cancellationToken).ConfigureAwait(false);
                continue;
            }

            return null;
        }
    }

    /// <summary>
    /// How long <see cref="ConfirmHeldAsync"/> keeps asking while Kahuna gives no answer about the holder.
    /// Half of the lease: every step of a holder extends the lease, so the lock is still this holder's for
    /// all of this wait unless Kahuna says otherwise. It is longer than the 10 seconds for which Kahuna keeps
    /// a lock entry waiting on a proposal that got no completion, during which every extension of that lock
    /// is answered as waiting for replication.
    /// </summary>
    internal const int ConfirmWaitMs = LeaseMs / 2;

    /// <summary>The longest pause between two attempts of <see cref="ConfirmHeldAsync"/>.</summary>
    private const int ConfirmMaxPauseMs = 100;

    /// <summary>
    /// Asks Kahuna whether the lock still belongs to this holder, and extends its lease when it does. For a
    /// DDL transaction that is about to do work that only the holder may do, such as the removal of the
    /// elements it staged: the renewer notices a lost lock only at its next interval, so
    /// <see cref="IsLost"/> can still be false after the lease lapsed while the node was stopped.
    ///
    /// <para>Kahuna gives three kinds of answer. <c>Extended</c>: the lock is this holder's, true. Another
    /// owner, no lock, or busy: the lock is lost, false, and <see cref="IsLost"/> is set. Anything else says
    /// nothing about the holder: the extension waits for replication, the partition of the lock has no
    /// confirmed leader, the lock's actor gave no response, or the call threw. That is asked again for up to
    /// <paramref name="waitMs"/>, because every extension is a replicated write, and a store that is slow for
    /// half a second must not read as a lost lock: the statement would be refused although the transaction
    /// holds the lock. When the wait ends with no answer the result is false, <see cref="IsLost"/> stays
    /// clear, and a warning names the last answer; the caller then acts as a transaction without the lock.</para>
    ///
    /// <para>False at once when the lock was released or is known to be lost.</para>
    /// </summary>
    internal async Task<bool> ConfirmHeldAsync(int waitMs = ConfirmWaitMs)
    {
        if (Volatile.Read(ref released) != 0 || IsLost)
            return false;

        long started = Environment.TickCount64;
        LockResponseType last = LockResponseType.MustRetry;
        Exception? thrown = null;

        for (int attempt = 1; ; attempt++)
        {
            try
            {
                (last, _) = await kahuna.LocateAndTryExtendLock(
                    resource, owner, LeaseMs, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);

                thrown = null;
            }
            catch (Exception ex)
            {
                thrown = ex;
            }

            if (thrown is null)
            {
                if (last == LockResponseType.Extended)
                    return true;

                if (last is LockResponseType.InvalidOwner or LockResponseType.LockDoesNotExist or LockResponseType.Busy)
                {
                    if (Interlocked.Exchange(ref lost, 1) == 0)
                        logger?.LogWarning("The DDL lock {Resource} was lost before its holder ended; its commit checks the schema base instead", resource);

                    return false;
                }
            }

            long waited = Environment.TickCount64 - started;

            if (waited >= waitMs || Volatile.Read(ref released) != 0)
            {
                logger?.LogWarning(
                    thrown,
                    "The DDL lock {Resource} could not be confirmed: {Attempts} attempt(s) over {WaitedMs} ms got no answer about its holder, the last one {Answer}; its holder acts as one without the lock",
                    resource, attempt, waited, thrown is null ? last.ToString() : thrown.GetType().Name);

                return false;
            }

            await Task.Delay(Math.Min(attempt * 10, ConfirmMaxPauseMs)).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Frees the lock: stops the renewer and unlocks, so the next waiter starts at once instead of after
    /// the lease. Safe to call twice. Best effort: a failed unlock leaves the lease to lapse.
    /// </summary>
    internal async Task ReleaseAsync()
    {
        if (Interlocked.Exchange(ref released, 1) != 0)
            return;

        try
        {
            await renewal.CancelAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
        }

        // The renewer of the statements can be about to take the lock again, and a lock that it takes after the
        // unlock would stay until its lease lapses. It never throws.
        if (IsStatementHolder)
        {
            await renewer.ConfigureAwait(false);

            // The statements of another node hold the lock with the same owner value. They keep it and free it.
            if (await LeaveStatementMarkAsync().ConfigureAwait(false))
                return;
        }

        try
        {
            await kahuna.LocateAndTryUnlock(resource, owner, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex, "Failed to release the DDL lock {Resource}; its lease lapses in {LeaseMs} ms", resource, LeaseMs);
        }
    }

    /// <summary>Frees the lock; see <see cref="ReleaseAsync"/>. Lets a statement hold it with <c>await using</c>.</summary>
    public ValueTask DisposeAsync() => new(ReleaseAsync());

    private void StartRenewer() => renewer = RenewLoopAsync(renewal.Token);

    /// <summary>
    /// Extends the lease until <see cref="ReleaseAsync"/> cancels it, or until Kahuna says that a DDL
    /// transaction's lock is no longer its own. The lock of the statements is taken again instead: the last
    /// statement of another node frees it for all of them. A failed call is tried again at the next
    /// interval, which the lease outlives. Owned by this object and stopped by its release; it never throws.
    /// </summary>
    private async Task RenewLoopAsync(CancellationToken cancellationToken)
    {
        int intervalMs = IsStatementHolder ? StatementRenewIntervalMs : RenewIntervalMs;

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await Task.Delay(intervalMs, cancellationToken).ConfigureAwait(false);

                try
                {
                    await KeepStatementMarkAsync(cancellationToken).ConfigureAwait(false);

                    (LockResponseType type, _) = await kahuna.LocateAndTryExtendLock(
                        resource, owner, LeaseMs, LockDurability.Persistent, cancellationToken).ConfigureAwait(false);

                    // Not cancellable: a release waits for the answer, so it knows whether there is a lock to free.
                    if (IsStatementHolder && type is (LockResponseType.InvalidOwner or LockResponseType.LockDoesNotExist))
                        (type, _) = await kahuna.LocateAndTryLock(
                            resource, owner, LeaseMs, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);

                    // Extended is also the answer when a statement of another node took a lost lock again
                    // first: its owner value is the same.
                    if (type is LockResponseType.Extended or LockResponseType.Locked)
                    {
                        Volatile.Write(ref lost, 0);
                        continue;
                    }

                    if (type is not (LockResponseType.InvalidOwner or LockResponseType.LockDoesNotExist or LockResponseType.Busy))
                        continue;

                    if (Interlocked.Exchange(ref lost, 1) == 0)
                        logger?.LogWarning("The DDL lock {Resource} was lost before its holder ended; its commit checks the schema base instead", resource);

                    if (!IsStatementHolder)
                        return;
                }
                catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
                {
                    logger?.LogWarning(ex, "The DDL lock {Resource} could not be renewed; the next attempt is in {IntervalMs} ms", resource, intervalMs);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            renewal.Dispose();
        }
    }
}
