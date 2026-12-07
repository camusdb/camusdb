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
/// Periodically resumes, on every open database this node is the schema leader of, the staged
/// schema changes whose driver is gone: an index build, a column fill or a constraint validation
/// that recorded its job and was then cut by a crash, a kill or a leadership change.
///
/// <para><b>Why a sweep on top of the leader callback.</b> A job is resumed when this node wins the
/// schema leadership, through a callback the database registers when it opens. That reaches the job
/// only when the election happens after the open and the record is visible when the callback runs.
/// A node that restarts and wins the schema partition seconds later, before any request has opened
/// the database, registers the callback after the election it needed; a node still applying the
/// committed log can read no record at all; and a resume that fails on a transient, such as a peer
/// down during the ack wait, is not asked again. In each case the job sat until the next leadership
/// change, which may never come, and the element stayed half-built: an index "already exists" to
/// <c>CREATE</c> and missing to every query. The sweep bounds every such episode to one tick.</para>
///
/// <para><b>Cost.</b> One local leadership check per open database per tick, and on the databases
/// this node leads one small KV scan of the job records; nothing is driven when there is none. A job
/// a statement is driving on this node right now holds its table and is skipped; a job that failed
/// its last attempt here waits its backoff out (<see cref="SchemaChangeCoordinator"/>). Runs in both
/// modes: a standalone node is its own schema leader.</para>
///
/// <para>The same tick ends a transactional change set that its committing transaction left pending, and
/// removes the data of published change sets that their committing node did not finish
/// (<see cref="DeferredPurgeRunner"/>).</para>
///
/// <para><b>Lost checkpoints.</b> Before the leadership check, the tick repairs the checkpoint of every open
/// database whose schema subsystem is degraded on this node, leader or not: a degraded node gave up the
/// leadership and refuses its own schema changes until the repair succeeds
/// (<see cref="CatalogsManager.RepairLostSchemaCheckpointAsync"/>). A repair that fails is logged and tried
/// again on the next tick.</para>
///
/// <para><b>Checkpoint behind the leader.</b> On a database this node leads, the tick first compares the stored
/// schema checkpoint version with the version this node applied, and writes the full schema when the stored one
/// is below it (<see cref="CatalogsManager.CatchUpSchemaCheckpointAsync"/>). That is the checkpoint of an entry
/// whose proposer stopped after the commit. No other node writes it, and a node that missed the entry cannot
/// repair until it exists. One KV read per tick when the checkpoint is current.</para>
///
/// <para><b>Shutdown.</b> <see cref="DisposeAsync"/> awaits the loop, so a sweep in progress receives the
/// loop's token: the leadership check, the read of the job records and the purge scan all wait for a
/// partition leader, which a node whose peers stopped first never gets. The resolution of a pending change
/// set and a job that is already being driven take no token and run to their own end, as do the lock wait
/// (about five seconds) and the commit of a checkpoint repair once its transaction began.</para>
/// </summary>
internal sealed class CoordinatorJobSweeper : IAsyncDisposable
{
    private readonly DatabaseDescriptors databaseDescriptors;

    private readonly SchemaChangeCoordinator coordinator;

    private readonly ILogger<ICamusDB> logger;

    private readonly int intervalMs;

    /// <summary>
    /// Ends a change set that its committing transaction left pending; run before the job resume, which
    /// a pending change set would refuse. Null on an engine built without one.
    /// </summary>
    private readonly Catalogs.Transactional.PendingChangeSetResolver? changeSetResolver;

    /// <summary>
    /// Removes the data of published change sets whose committing node did not finish it; run after the
    /// job resume. Null on an engine built without one.
    /// </summary>
    private readonly DeferredPurgeRunner? deferredPurges;

    /// <summary>
    /// Repairs the checkpoint of a degraded database before anything else of the tick. Null on an engine built
    /// without one.
    /// </summary>
    private readonly CatalogsManager? catalogs;

    private readonly CancellationTokenSource cts = new();

    private Task? loop;

    public CoordinatorJobSweeper(
        DatabaseDescriptors databaseDescriptors,
        SchemaChangeCoordinator coordinator,
        ILogger<ICamusDB> logger,
        int intervalMs,
        Catalogs.Transactional.PendingChangeSetResolver? changeSetResolver = null,
        DeferredPurgeRunner? deferredPurges = null,
        CatalogsManager? catalogs = null)
    {
        this.databaseDescriptors = databaseDescriptors;
        this.coordinator = coordinator;
        this.logger = logger;
        this.intervalMs = intervalMs;
        this.changeSetResolver = changeSetResolver;
        this.deferredPurges = deferredPurges;
        this.catalogs = catalogs;
    }

    /// <summary>Number of sweeps that ran to the end, for diagnostics and tests.</summary>
    internal int SweepCount;

    /// <summary>
    /// Starts the periodic loop. A no-op when the interval is non-positive, so a deployment or a test
    /// can disable the sweep and drive it by hand.
    /// </summary>
    public void Start()
    {
        if (intervalMs <= 0)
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
        // only cancellation ends the loop. The sweep is a repair mechanism; a sweep that throws must
        // never take the loop down and leave a half-built element permanent thereafter.
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(intervalMs, ct).ConfigureAwait(false);
                await SweepOnceAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break; // normal shutdown
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Coordinator job sweep failed; retrying next tick");
            }
        }
    }

    /// <summary>
    /// One sweep over every open, fully loaded descriptor. Returns how many databases this node leads
    /// and therefore resumed the jobs of. Public surface for tests, which drive ticks directly instead
    /// of waiting out the timer. A cancelled <paramref name="ct"/> ends the sweep with
    /// <see cref="OperationCanceledException"/>.
    /// </summary>
    internal async Task<int> SweepOnceAsync(CancellationToken ct = default)
    {
        int swept = 0;

        foreach (AsyncLazy<DatabaseDescriptor> lazy in databaseDescriptors.Descriptors.Values)
        {
            ct.ThrowIfCancellationRequested();

            // A descriptor still loading runs its own open-time resume; one that failed to load has
            // nothing to resume. Neither is this sweep's business.
            if (!lazy.IsStarted || !lazy.Task.IsCompletedSuccessfully)
                continue;

            DatabaseDescriptor descriptor = lazy.Task.Result;

            if (descriptor.IsDropped)
                continue;

            if (catalogs is not null && descriptor.SchemaSubsystemDegraded)
                await RepairLostCheckpointAsync(descriptor, ct).ConfigureAwait(false);

            try
            {
                if (!await descriptor.Kahuna.AmISchemaLeaderAsync(descriptor.Id, ct).ConfigureAwait(false))
                    continue;

                if (catalogs is not null)
                    await CatchUpCheckpointAsync(descriptor, ct).ConfigureAwait(false);

                if (changeSetResolver is not null)
                    await changeSetResolver.ResolveAsync(descriptor).ConfigureAwait(false);

                await coordinator.ResumeJobsAsync(descriptor, CoordinatorResumeTrigger.Sweep, ct).ConfigureAwait(false);

                if (deferredPurges is not null)
                    await deferredPurges.RunDueAsync(descriptor, ct).ConfigureAwait(false);

                swept++;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // The sweeper stops; the catch-all below must not log it and move to the next database.
                throw;
            }
            catch (ObjectDisposedException)
            {
                // Idle eviction or a drop released the descriptor between the snapshot of the value
                // collection and the resume. The next open resumes what is left anyway.
            }
            catch (Exception ex)
            {
                Log.LogCoordinatorJobSweepFailed(logger, ex, descriptor.Name);
            }
        }

        Interlocked.Increment(ref SweepCount);
        return swept;
    }

    /// <summary>
    /// One attempt to repair the lost checkpoint of <paramref name="descriptor"/>. A failure is logged and
    /// leaves the database degraded for the next tick; it does not stop the rest of the tick.
    /// </summary>
    private async Task RepairLostCheckpointAsync(DatabaseDescriptor descriptor, CancellationToken ct)
    {
        try
        {
            await catalogs!.RepairLostSchemaCheckpointAsync(descriptor, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (ObjectDisposedException)
        {
            // Idle eviction or a drop released the descriptor; the next open replays the log and writes the
            // full checkpoint.
        }
        catch (Exception ex)
        {
            Log.LogLostSchemaCheckpointRepairFailed(logger, ex, descriptor.Name, descriptor.LostCheckpointVersion);
        }
    }

    /// <summary>
    /// One attempt to bring the checkpoint of <paramref name="descriptor"/>, which this node leads, up to the
    /// version this node applied. A failure is logged and tried again on the next tick; it does not stop the
    /// rest of the tick.
    /// </summary>
    private async Task CatchUpCheckpointAsync(DatabaseDescriptor descriptor, CancellationToken ct)
    {
        try
        {
            await catalogs!.CatchUpSchemaCheckpointAsync(descriptor, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (ObjectDisposedException)
        {
            throw;
        }
        catch (Exception ex)
        {
            Log.LogSchemaCheckpointCatchUpFailed(logger, ex, descriptor.Name);
        }
    }

    /// <summary>1 once <see cref="DisposeAsync"/> ran; a second call returns at once.</summary>
    private int disposed;

    /// <summary>Cancels the loop and waits for it to end; see the class summary for what the token reaches.</summary>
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
