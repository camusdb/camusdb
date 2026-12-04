
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna;
using Kahuna.Server.Locks.Data;
using Kahuna.Shared.Locks;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// The lease under which this node plans and commits statements against one database: a Kahuna lock
/// that the node holds and renews, <c>{dbId}/meta/schemalease:{endpoint}</c>.
///
/// <para><b>What it is for.</b> The schema leader waits for every live node before it moves the schema
/// on, and it stops waiting for a node it cannot reach. A node that was cut off then misses schema
/// changes, and when it reaches the data partitions again nothing tells it so: it learns of a missed
/// entry only when one is delivered. A row it writes with its old schema lacks the entries of an index
/// the others built meanwhile. The lease closes that window with one rule for both sides:</para>
///
/// <list type="bullet">
/// <item>A node runs statements only while it holds its lease. When the lease ran out, the node takes
/// it again and reloads the schema from the checkpoint before it runs anything.</item>
/// <item>The schema leader skips an unreachable node only while the leader itself holds that node's
/// lease lock, which it can take only after the node's lease ran out
/// (<c>EmbeddedKahuna.WaitForSchemaGateAsync</c>).</item>
/// </list>
///
/// <para><b>Validity is a local time check.</b> The lock lasts half of
/// <c>schema_ack_live_node_lease_ms</c> (15 s by default) and expires on the clock of the partition that
/// holds it, counted from the grant or the last extension. The node counts from the moment before it
/// sent the request, and stops one third of the lock's length early (<see cref="MarginOf"/>, 5 s by
/// default). So the node always stops before the leader can take the lock, as long as the clocks of
/// the nodes differ by less than the margin and a commit attempt that started under a valid lease ends
/// within it. The statement path pays one read of a tick counter.</para>
///
/// <para><b>Renewal follows use.</b> A statement marks the lease as used. A loop extends it every third
/// of the lease while it was used since the last extension or a transaction is open, and ends
/// otherwise, so a database that nobody queries costs nothing and its next statement takes the lease
/// again.</para>
///
/// <para><b>Epoch.</b> <see cref="Epoch"/> moves each time the node takes the lease after it could have
/// been skipped: the lock had expired or another owner had held it. A writing transaction records the
/// epoch when it plans a write (<c>KvTransaction.PinSchemaLease</c>), and its commit is refused when the
/// lease is not valid or the epoch moved. An extension that Kahuna accepts proves that the lock was
/// this node's without a gap, so it moves nothing.</para>
///
/// <para><b>When there is no lease.</b> In standalone mode, and with the strict setting
/// (<c>schema_ack_live_node_lease_ms: -1</c>), under which the leader never skips a node, every check
/// passes at once and no lock is taken.</para>
/// </summary>
internal sealed class NodeSchemaLease
{
    /// <summary>How long a statement waits for the lease before it is refused with the retryable code.</summary>
    internal const int AcquireWaitMs = 5_000;

    private const int AcquirePollMs = 100;

    // Null in a test that builds a descriptor without a node; there is no lease then.
    private readonly EmbeddedKahuna? node;

    private readonly string databaseId;

    private readonly string databaseName;

    // Set by the first acquisition: the endpoint of the node is not known before the node started.
    private string resource = "";

    private byte[] owner = [];

    private readonly ILogger? logger;

    private readonly Lock sync = new();

    // Environment.TickCount64 until which the node may act on the lease; 0 when it holds none.
    private long validUntilTicks;

    private long epoch;

    // The single acquisition that runs now, shared by every statement that waits for it. Guarded by sync.
    private Task? acquiring;

    // The renewal loop, or null when none runs. Guarded by sync.
    private Task? keeper;

    // True until a reload of the schema followed the last take of the lock.
    private bool needsReconcile = true;

    private volatile bool usedSinceRenewal;

    /// <summary>
    /// Asked by the renewal loop when no statement used the lease since the last extension: true keeps
    /// the lease. The descriptor answers true while a transaction is open, so that a transaction that
    /// sits idle between two statements still finds its lease valid at COMMIT.
    /// </summary>
    internal Func<bool>? KeepWhile { get; set; }

    private int released;

    internal NodeSchemaLease(EmbeddedKahuna? node, string databaseId, string databaseName, ILogger? logger)
    {
        this.node = node;
        this.databaseId = databaseId;
        this.databaseName = databaseName;
        this.logger = logger;
    }

    /// <summary>The lock of the lease of the node <paramref name="endpoint"/> for one database.</summary>
    internal static string ResourceOf(string databaseId, string endpoint) => $"{databaseId}/meta/schemalease:{endpoint}";

    /// <summary>
    /// The owner under which a node holds its own lease. It names the node only, so a node that
    /// restarts takes over the lease of its earlier process.
    /// </summary>
    internal static byte[] OwnerOf(string endpoint) => System.Text.Encoding.UTF8.GetBytes("node:" + endpoint);

    /// <summary>The part of the lease that the node leaves unused, so that it stops before the lock can be taken.</summary>
    internal static long MarginOf(long leaseMs) => leaseMs / 3;

    /// <summary>False in standalone mode and under the strict setting, where no node is ever skipped.</summary>
    internal bool IsEnabled => node is { IsClusterMode: true } && node.SchemaAckLiveNodeLease != Timeout.InfiniteTimeSpan;

    /// <summary>See the class summary, "Epoch".</summary>
    internal long Epoch => Volatile.Read(ref epoch);

    /// <summary>True when the node may act on the lease now. Always true when there is no lease.</summary>
    internal bool IsValidNow => !IsEnabled || Environment.TickCount64 < Volatile.Read(ref validUntilTicks);

    /// <summary>
    /// True when a transaction that recorded <paramref name="pinnedEpoch"/> may commit: the lease is
    /// valid and the node was never skippable since.
    /// </summary>
    internal bool Holds(long pinnedEpoch) => !IsEnabled || (IsValidNow && pinnedEpoch == Epoch);

    /// <summary>
    /// The check of the statement path: true when the lease is valid now, or when there is none. It also
    /// marks the lease as used, which keeps its renewal going. On false the caller awaits
    /// <see cref="AcquireAsync(Func{CancellationToken, Task}, CancellationToken)"/> before it binds a table.
    /// </summary>
    internal bool TryUse()
    {
        if (!IsEnabled)
            return true;

        if (Environment.TickCount64 >= Volatile.Read(ref validUntilTicks))
            return false;

        // Written only when it changes: every statement reads this field.
        if (!usedSinceRenewal)
            usedSinceRenewal = true;

        return true;
    }

    /// <summary>
    /// Takes the lease, reloads the schema through <paramref name="reconcile"/> when the node could have
    /// been skipped, and then returns. Throws the retryable <see cref="CamusDBErrorCodes.SchemaCatchingUp"/>
    /// when the lease cannot be taken in <see cref="AcquireWaitMs"/>: the lock partition does not answer,
    /// or the schema leader holds the lock while it finishes a step without this node.
    ///
    /// <para>One acquisition runs at a time and every caller waits for that one.</para>
    /// </summary>
    internal Task AcquireAsync(Func<CancellationToken, Task> reconcile, CancellationToken cancellationToken)
    {
        if (!IsEnabled)
            return Task.CompletedTask;

        Task shared;

        lock (sync)
            shared = acquiring ??= AcquireOnceAsync(reconcile);

        return cancellationToken.CanBeCanceled ? shared.WaitAsync(cancellationToken) : shared;
    }

    private async Task AcquireOnceAsync(Func<CancellationToken, Task> reconcile)
    {
        // Never on the caller's stack: the caller holds sync when it starts this.
        await Task.Yield();

        try
        {
            IKahuna kahuna = node!.Kahuna;
            long deadline = Environment.TickCount64 + AcquireWaitMs;
            string blockedBy = "no answer";

            if (resource.Length == 0)
            {
                string endpoint = node.Raft.GetLocalEndpoint();
                owner = OwnerOf(endpoint);
                resource = ResourceOf(databaseId, endpoint);
            }

            while (Volatile.Read(ref released) == 0)
            {
                int leaseMs = LeaseMs();
                if (leaseMs <= 0)
                    return;

                try
                {
                    long sentAt = Environment.TickCount64;

                    (LockResponseType type, _) = await kahuna.LocateAndTryExtendLock(
                        resource, owner, leaseMs, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);

                    if (type != LockResponseType.Extended)
                    {
                        // The lock expired, or another owner held it: the leader may have gone on without
                        // this node. Take it, and extend it at once: Kahuna answers a lock request of the
                        // current owner without moving the expiry.
                        (type, _) = await kahuna.LocateAndTryLock(
                            resource, owner, leaseMs, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);

                        if (type == LockResponseType.Locked)
                        {
                            needsReconcile = true;

                            sentAt = Environment.TickCount64;

                            (type, _) = await kahuna.LocateAndTryExtendLock(
                                resource, owner, leaseMs, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
                        }
                    }

                    if (type == LockResponseType.Extended)
                    {
                        if (needsReconcile)
                        {
                            // Before the lease counts as valid. From the take of the lock on, the leader
                            // waits for this node again, so what it reloads now is at most one version
                            // behind anything that commits later.
                            await reconcile(CancellationToken.None).ConfigureAwait(false);

                            needsReconcile = false;
                            Interlocked.Increment(ref epoch);
                        }

                        Volatile.Write(ref validUntilTicks, sentAt + leaseMs - MarginOf(leaseMs));
                        usedSinceRenewal = true;
                        StartKeeper();
                        return;
                    }

                    blockedBy = type.ToString();
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    blockedBy = $"{ex.GetType().Name}: {ex.Message}";
                }

                if (Environment.TickCount64 >= deadline)
                    break;

                await Task.Delay(AcquirePollMs).ConfigureAwait(false);
            }

            throw new CamusDBException(
                CamusDBErrorCodes.SchemaCatchingUp,
                $"This node cannot confirm that its schema of database '{databaseName}' is current: it lost contact with the " +
                $"cluster and has not taken its schema lease again ({blockedBy}); retry the statement");
        }
        finally
        {
            lock (sync)
                acquiring = null;
        }
    }

    /// <summary>
    /// The length of the lease lock: half of <c>schema_ack_live_node_lease_ms</c>, 15 s by default. It is
    /// the longest time a gate waits for a node that died right after it extended its lease, and it stays
    /// below the gate's own timeout (30 s by default), so a schema change that starts when a node dies
    /// still completes in one attempt. Zero when there is no lease.
    /// </summary>
    private int LeaseMs()
    {
        TimeSpan lease = node!.SchemaAckLiveNodeLease;

        return lease == Timeout.InfiniteTimeSpan ? 0 : (int)Math.Clamp(lease.TotalMilliseconds / 2, 1, int.MaxValue);
    }

    private void StartKeeper()
    {
        lock (sync)
            keeper ??= KeepAsync();
    }

    /// <summary>
    /// Extends the lease every third of it while statements use it. Ends when no statement used it since
    /// the last extension, when Kahuna says that the lock is no longer this node's, or when the lease ran
    /// out while the lock partition did not answer. The next statement then takes the lease again.
    /// </summary>
    private async Task KeepAsync()
    {
        // Never on the caller's stack: the caller holds sync when it starts this.
        await Task.Yield();

        try
        {
            IKahuna kahuna = node!.Kahuna;

            while (Volatile.Read(ref released) == 0)
            {
                int leaseMs = LeaseMs();
                if (leaseMs <= 0)
                    return;

                await Task.Delay(Math.Max(1, leaseMs / 3)).ConfigureAwait(false);

                if (Volatile.Read(ref released) != 0 || !(usedSinceRenewal || KeepWhile?.Invoke() == true))
                    return;

                usedSinceRenewal = false;

                // A transient answer is asked again soon, for as long as the lease is still valid.
                while (true)
                {
                    LockResponseType type;
                    long sentAt = Environment.TickCount64;

                    try
                    {
                        (type, _) = await kahuna.LocateAndTryExtendLock(
                            resource, owner, leaseMs, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        if (logger?.IsEnabled(LogLevel.Debug) == true)
                            logger.LogDebug(ex, "The schema lease {Resource} could not be extended; trying again", resource);

                        type = LockResponseType.MustRetry;
                    }

                    if (type == LockResponseType.Extended)
                    {
                        Volatile.Write(ref validUntilTicks, sentAt + leaseMs - MarginOf(leaseMs));
                        break;
                    }

                    if (type is LockResponseType.InvalidOwner or LockResponseType.LockDoesNotExist or LockResponseType.Busy)
                    {
                        // Not this node's any more. Statements stop now, and the next one takes it again.
                        Volatile.Write(ref validUntilTicks, 0);
                        return;
                    }

                    if (Volatile.Read(ref released) != 0 || Environment.TickCount64 >= Volatile.Read(ref validUntilTicks))
                        return;

                    await Task.Delay(Math.Clamp(leaseMs / 12, 10, 1_000)).ConfigureAwait(false);
                }
            }
        }
        catch (Exception ex)
        {
            // Nothing observes this task. The lease runs out, and the next statement takes it again.
            logger?.LogWarning(ex, "The renewal of the schema lease {Resource} ended", resource);
        }
        finally
        {
            lock (sync)
                keeper = null;
        }
    }

    /// <summary>
    /// Gives the lease up when the database is closed on this node, so that the schema leader does not
    /// wait for it to run out. Best effort: a lock that is not freed runs out by itself.
    /// </summary>
    internal async Task ReleaseAsync()
    {
        if (Interlocked.Exchange(ref released, 1) != 0)
            return;

        bool held = Volatile.Read(ref validUntilTicks) != 0;
        Volatile.Write(ref validUntilTicks, 0);

        if (!held || !IsEnabled)
            return;

        try
        {
            await node!.Kahuna.LocateAndTryUnlock(resource, owner, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            if (logger?.IsEnabled(LogLevel.Debug) == true)
                logger.LogDebug(ex, "The schema lease {Resource} could not be freed; it runs out by itself", resource);
        }
    }
}
