/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Nito.AsyncEx;
using Microsoft.Extensions.Logging;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Periodically probes every open database for schema staleness: a durable checkpoint version
/// ahead of the in-memory version means committed schema deltas were never delivered to this node,
/// and the in-memory schema is reloaded from the checkpoint.
///
/// <para><b>Why a sweep is needed on top of the open-time and miss-triggered probes.</b> Those two
/// probes fire only when a request misses a table. A missed DROP TABLE, ADD COLUMN or index delta
/// produces no miss — the node silently serves the old shape — and a missed CREATE TABLE whose
/// checkpoint persisted after the open-time probe stays invisible until a request happens to touch
/// it. The sweep bounds every such episode to one tick instead of forever.</para>
///
/// <para><b>Cost.</b> One KV read of the version key per open database per tick when nothing is
/// stale. The sweep runs only in cluster mode: a standalone node applies its own deltas in-process
/// and cannot fall behind its own checkpoint.</para>
///
/// <para><b>Two cadences.</b> The full sweep above runs every <c>intervalMs</c>. A second, much
/// shorter cadence (<c>unhostedIntervalMs</c>) probes only the databases whose schema-log partition
/// this node does not host. Under replica placement such a node is never a Raft member of that
/// partition, so the checkpoint is its <em>only</em> source of schema changes, not a repair of a
/// rare delivery gap; the fast probe bounds how far it lags every committed DDL, and the ack the
/// reconciler publishes on each install keeps the schema leader's ack gate waiting for it. The
/// probe is skipped for a hosted database, so a node that hosts every partition pays nothing.</para>
///
/// <para><b>Shutdown.</b> A sweep in progress receives the loop's token down to the transaction start
/// and the KV reads. Without a leader for the partition it reads, a transaction start retries for
/// minutes, and <see cref="DisposeAsync"/> awaits the loop: a node whose peers stopped first would
/// then never finish its graceful shutdown. The token ends such a sweep at once.</para>
/// </summary>
internal sealed class SchemaFreshnessSweeper : IAsyncDisposable
{
    private readonly DatabaseDescriptors databaseDescriptors;

    private readonly CatalogsManager catalogs;

    private readonly ILogger<ICamusDB> logger;

    private readonly int intervalMs;

    private readonly int unhostedIntervalMs;

    private readonly CancellationTokenSource cts = new();

    private Task? loop;

    public SchemaFreshnessSweeper(
        DatabaseDescriptors databaseDescriptors,
        CatalogsManager catalogs,
        ILogger<ICamusDB> logger,
        int intervalMs,
        int unhostedIntervalMs = 0)
    {
        this.databaseDescriptors = databaseDescriptors;
        this.catalogs = catalogs;
        this.logger = logger;
        this.intervalMs = intervalMs;
        this.unhostedIntervalMs = unhostedIntervalMs;
    }

    /// <summary>Number of stale schemas this sweeper has repaired, for diagnostics and tests.</summary>
    internal int ReconciledCount;

    /// <summary>
    /// Starts the periodic probe loop. A no-op when both intervals are non-positive, so a deployment
    /// can disable the sweep entirely.
    /// </summary>
    public void Start()
    {
        if (intervalMs <= 0 && unhostedIntervalMs <= 0)
            return;

        // Serialize concurrent Start calls: an unsynchronized `loop ??=` is check-then-act, and two
        // racing callers would each launch an independent loop for the process lifetime.
        lock (this)
        {
            loop ??= SweepLoopAsync(cts.Token);
        }
    }

    private async Task SweepLoopAsync(CancellationToken ct)
    {
        // try/catch INSIDE the loop: one failed sweep is logged and retried on the next tick, and
        // only cancellation ends the loop. The sweep is a repair mechanism — a sweep that throws
        // must never take the loop down and leave staleness permanent thereafter.
        // One timer serves both cadences: it ticks at the shorter one and runs the full sweep once
        // enough fast ticks add up to the full interval. A disabled cadence (<= 0) never fires.
        int tickMs = unhostedIntervalMs > 0 && (intervalMs <= 0 || unhostedIntervalMs < intervalMs)
            ? unhostedIntervalMs
            : intervalMs;
        long sinceFullSweepMs = 0;

        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(tickMs, ct).ConfigureAwait(false);
                sinceFullSweepMs += tickMs;

                bool fullSweep = intervalMs > 0 && sinceFullSweepMs >= intervalMs;
                if (fullSweep)
                    sinceFullSweepMs = 0;

                await SweepOnceAsync(unhostedOnly: !fullSweep, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break; // normal shutdown
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Schema freshness sweep failed; retrying next tick");
            }
        }
    }

    /// <summary>
    /// Probes every open, fully loaded descriptor once and returns how many were repaired.
    /// Public surface for tests, which drive ticks directly instead of waiting out the timer.
    /// </summary>
    internal Task<int> SweepOnceAsync() => SweepOnceAsync(unhostedOnly: false, CancellationToken.None);

    /// <summary>Number of sweeps that started, for diagnostics and tests.</summary>
    internal int SweepsStarted;

    /// <summary>Number of sweeps that ended, by any path, for diagnostics and tests.</summary>
    internal int SweepsEnded;

    /// <summary>
    /// One sweep. With <paramref name="unhostedOnly"/> set, only the databases whose schema-log
    /// partition this node does not host are probed (the fast cadence); otherwise every open database
    /// is (the full sweep). A cancelled <paramref name="ct"/> ends the sweep with
    /// <see cref="OperationCanceledException"/>; a failure of any other kind on one database is logged
    /// and the sweep moves to the next.
    /// </summary>
    private async Task<int> SweepOnceAsync(bool unhostedOnly, CancellationToken ct)
    {
        Interlocked.Increment(ref SweepsStarted);
        try
        {
            return await SweepDatabasesAsync(unhostedOnly, ct).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Increment(ref SweepsEnded);
        }
    }

    private async Task<int> SweepDatabasesAsync(bool unhostedOnly, CancellationToken ct)
    {
        int reconciled = 0;

        foreach (AsyncLazy<DatabaseDescriptor> lazy in databaseDescriptors.Descriptors.Values)
        {
            ct.ThrowIfCancellationRequested();

            // A descriptor still loading runs its own open-time probe; one that failed to load has
            // nothing to probe. Neither is this sweep's business.
            if (!lazy.IsStarted || !lazy.Task.IsCompletedSuccessfully)
                continue;

            DatabaseDescriptor descriptor = lazy.Task.Result;

            if (descriptor.IsDropped)
                continue;

            try
            {
                if (unhostedOnly && descriptor.Kahuna.HostsSchemaLog(descriptor.Id))
                    continue;

                if (await catalogs.ReconcileSchemaFreshnessAsync(descriptor, cancellationToken: ct).ConfigureAwait(false))
                {
                    reconciled++;
                    Interlocked.Increment(ref ReconciledCount);
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // The sweeper stops; the catch-all below must not turn that into a warning and a
                // probe of the next database.
                throw;
            }
            catch (ObjectDisposedException)
            {
                // Idle eviction or a drop released the descriptor between the snapshot of the value
                // collection and the probe. The next open reloads from the checkpoint anyway.
            }
            catch (Exception ex)
            {
                logger.LogWarning(
                    ex,
                    "Schema freshness probe failed for database '{Db}'; retrying next tick",
                    descriptor.Name);
            }
        }

        return reconciled;
    }

    /// <summary>1 once <see cref="DisposeAsync"/> ran; a second call returns at once.</summary>
    private int disposed;

    /// <summary>
    /// Cancels the loop and waits for it to end. A sweep in progress sees the cancellation through
    /// its token, so the wait is short even when the sweep is waiting for a partition leader.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref disposed, 1) == 1)
            return;

        await cts.CancelAsync().ConfigureAwait(false);

        if (loop is not null)
        {
            try { await loop.ConfigureAwait(false); }
            catch { /* the loop swallows its own errors */ }
        }

        cts.Dispose();
    }
}
