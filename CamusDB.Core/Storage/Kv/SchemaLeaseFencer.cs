
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna;
using Kahuna.Shared.Locks;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// The schema leader's side of the schema lease (<see cref="NodeSchemaLease"/>), for one run of the ack
/// gate: it decides which nodes of the roster the gate may skip.
///
/// <para>A node that shows no Raft activity, or that the gate holds no acknowledgement of and that
/// answers no probe, may be down, or cut off and still running statements with the schema it has. The
/// second kind matters after a change of the schema leader: the new leader holds no acknowledgement of
/// anybody, and Raft activity can still show a node that was cut off seconds ago. The gate may skip
/// such a node only while this fencer holds the node's lease lock. Kahuna grants that lock only after the node's own lease ran out, and the node
/// stopped running statements before that. While the fencer holds the lock the node cannot take its
/// lease again; when the gate ends the lock is freed, and the node reloads the schema when it takes it.</para>
///
/// <para>A node whose lock cannot be taken is reported in <see cref="Unfenced"/>, and the gate waits
/// for it like for a live node: until it answers, or until its lease ran out and the lock is taken.
/// A node that never took a lease for the database (it ran no statement on it, or it is of a build
/// without leases) is fenced at once, so the gate skips it as it did before leases.</para>
///
/// <para>Not thread safe: one task runs the rounds, and <see cref="ReleaseAsync"/> is called after
/// that task ended. <see cref="Unfenced"/> may be read from any thread.</para>
/// </summary>
internal sealed class SchemaLeaseFencer
{
    /// <summary>The lease of a fence lock. A leader that dies with a fence leaves it for this long.</summary>
    internal const int FenceLeaseMs = 10_000;

    private const int ExtendAfterMs = 3_000;

    private readonly IKahuna kahuna;

    private readonly string databaseId;

    private readonly Func<IReadOnlyList<string>> rosterPeers;

    private readonly ILogger? logger;

    private readonly byte[] owner;

    // Peer endpoint to the tick at which its fence was last taken or extended.
    private readonly Dictionary<string, long> fenced = new(StringComparer.Ordinal);

    private volatile IReadOnlyCollection<string> unfenced = [];

    internal SchemaLeaseFencer(
        IKahuna kahuna, string databaseId, string localEndpoint, Func<IReadOnlyList<string>> rosterPeers, ILogger? logger)
    {
        this.kahuna = kahuna;
        this.databaseId = databaseId;
        this.rosterPeers = rosterPeers;
        this.logger = logger;

        // One owner per gate: two gates of one node must not free each other's fence.
        owner = System.Text.Encoding.UTF8.GetBytes($"fence:{localEndpoint}:{Guid.NewGuid():N}");
    }

    /// <summary>The roster nodes that are not live and whose lease lock this fencer does not hold. The gate waits for them.</summary>
    internal IReadOnlyCollection<string> Unfenced => unfenced;

    /// <summary>
    /// One pass over the roster: frees the fence of a node that is live and heard again, keeps the fences
    /// it holds, and tries to take the lock of every other node. <paramref name="live"/> is the gate's
    /// live set; <paramref name="isHeard"/> is true for a node that answered a probe of this gate or
    /// whose acknowledgement the gate holds.
    /// </summary>
    internal async Task RoundAsync(IReadOnlyCollection<string> live, Func<string, bool> isHeard, CancellationToken cancellationToken)
    {
        List<string>? blocking = null;

        foreach (string peer in rosterPeers())
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (live.Contains(peer) && isHeard(peer))
            {
                // Back: it takes its lease again and reloads the schema, and the gate waits for its answer.
                if (fenced.Remove(peer))
                    await UnlockAsync(peer).ConfigureAwait(false);

                continue;
            }

            long now = Environment.TickCount64;

            if (fenced.TryGetValue(peer, out long heldSince))
            {
                if (now - heldSince < ExtendAfterMs)
                    continue;

                if (await TryAsync(peer, extend: true, cancellationToken).ConfigureAwait(false))
                {
                    fenced[peer] = now;
                    continue;
                }

                fenced.Remove(peer);
            }

            if (await TryAsync(peer, extend: false, cancellationToken).ConfigureAwait(false))
                fenced[peer] = now;
            else
                (blocking ??= []).Add(peer);
        }

        unfenced = blocking is null ? [] : blocking;
    }

    /// <summary>Runs <see cref="RoundAsync"/> every <paramref name="interval"/> until cancelled. Never throws.</summary>
    internal async Task RunUntilCancelledAsync(
        Func<IReadOnlyCollection<string>> live, Func<Func<string, bool>> isHeard, TimeSpan interval, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(interval, cancellationToken).ConfigureAwait(false);
                await RoundAsync(live(), isHeard(), cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex, "A round of schema lease fencing for database {DatabaseId} failed; trying again", databaseId);
            }
        }
    }

    /// <summary>Frees every fence this fencer holds. Call it when the gate ended and the rounds stopped.</summary>
    internal async Task ReleaseAsync()
    {
        foreach (string peer in fenced.Keys)
            await UnlockAsync(peer).ConfigureAwait(false);

        fenced.Clear();
    }

    /// <summary>True when the fence of <paramref name="peer"/> was taken or extended. Any failure counts as not held.</summary>
    private async Task<bool> TryAsync(string peer, bool extend, CancellationToken cancellationToken)
    {
        string resource = NodeSchemaLease.ResourceOf(databaseId, peer);

        try
        {
            if (extend)
            {
                (LockResponseType extended, _) = await kahuna.LocateAndTryExtendLock(
                    resource, owner, FenceLeaseMs, LockDurability.Persistent, cancellationToken).ConfigureAwait(false);

                return extended == LockResponseType.Extended;
            }

            (LockResponseType locked, _) = await kahuna.LocateAndTryLock(
                resource, owner, FenceLeaseMs, LockDurability.Persistent, cancellationToken).ConfigureAwait(false);

            return locked == LockResponseType.Locked;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            if (logger?.IsEnabled(LogLevel.Debug) == true)
                logger.LogDebug(ex, "The schema lease lock {Resource} could not be asked for", resource);

            return false;
        }
    }

    private async Task UnlockAsync(string peer)
    {
        string resource = NodeSchemaLease.ResourceOf(databaseId, peer);

        try
        {
            await kahuna.LocateAndTryUnlock(resource, owner, LockDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            if (logger?.IsEnabled(LogLevel.Debug) == true)
                logger.LogDebug(ex, "The fence {Resource} could not be freed; it runs out by itself", resource);
        }
    }
}
