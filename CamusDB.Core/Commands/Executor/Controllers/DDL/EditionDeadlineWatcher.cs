/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.CommandsExecutor.Models;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// Closes the previous edition of a migration to requests when the deadline of the new edition passes. One loop
/// runs on each node, over the databases that the node has open. For each database whose active edition has a
/// deadline in the past, it asks <see cref="EditionLifecycleService.RefusePreviousIfDueAsync"/>, which proposes the
/// delta only on the schema leader of that database.
///
/// <para><b>One clock decides.</b> Only the schema leader compares the deadline with its own clock, and the result
/// reaches every node as a delta. A node never refuses a request from its own clock, so two nodes disagree for no
/// longer than the apply lag. A clock of the leader that jumps forward closes the previous edition early: clients
/// get an error and no data is wrong, and one <c>ALTER EDITION … SET (DEADLINE = …)</c> opens it again.</para>
///
/// <para><b>It never completes or rolls back.</b> The physical state of the migration stays; the operator decides
/// what comes next.</para>
///
/// <para><b>Limits.</b> The leader must have the database open: a node opens a database at its first request or at
/// a schema change that another node forwards to it. A pass checks every open database, so a database that a
/// restore or a branch brings with a deadline in the past is closed at the first pass after its open. A pass that
/// fails for one database logs the error and goes on; the next pass tries again.</para>
/// </summary>
internal sealed class EditionDeadlineWatcher : IAsyncDisposable
{
    /// <summary>How long the loop sleeps between checks of the setting while the check interval is not above zero.</summary>
    private const int DisabledProbeMs = 5_000;

    /// <summary>
    /// The longest time that a pass gives one database. A database whose locks stay taken longer is logged as
    /// overdue and left to the next pass, so it does not hold back the deadlines of the other databases.
    /// </summary>
    private const int DatabaseBoundMs = 30_000;

    private readonly EditionLifecycleService lifecycle;

    private readonly Func<IEnumerable<DatabaseDescriptor>> openDatabases;

    private readonly ILogger<ICamusDB> logger;

    private readonly CancellationTokenSource cts = new();

    /// <summary>The options of the engine. The loop reads the field once per pass, so a published change applies at the next pass.</summary>
    private CamusDBOptions options;

    private Task? loop;

    internal EditionDeadlineWatcher(
        EditionLifecycleService lifecycle,
        Func<IEnumerable<DatabaseDescriptor>> openDatabases,
        ILogger<ICamusDB> logger,
        CamusDBOptions options)
    {
        this.lifecycle = lifecycle;
        this.openDatabases = openDatabases;
        this.logger = logger;
        this.options = options;
    }

    internal void ApplyOptions(CamusDBOptions next) => options = next;

    /// <summary>Starts the loop once. A second call does nothing.</summary>
    internal void Start()
    {
        lock (cts)
        {
            loop ??= RunAsync(cts.Token);
        }
    }

    private async Task RunAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                int intervalMs = options.EditionDeadlineCheckIntervalMs;

                if (intervalMs <= 0)
                {
                    await Task.Delay(DisabledProbeMs, ct).ConfigureAwait(false);
                    continue;
                }

                await RunPassAsync(now: null, ct).ConfigureAwait(false);
                await Task.Delay(intervalMs, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "The check of edition deadlines failed; it runs again at the next pass");
            }
        }
    }

    /// <summary>
    /// Runs one pass over the open databases and returns the number of previous editions that it closed.
    /// <paramref name="now"/> replaces the clock of each database; tests pass it to move past a deadline without a
    /// wait. A database whose check fails is logged and skipped.
    /// </summary>
    internal async Task<int> RunPassAsync(HLCTimestamp? now, CancellationToken ct)
    {
        int refused = 0;

        // One check of the peer builds for the pass, started by the first database that is due on this leader.
        Task? peers = null;
        Func<Task> requirePeers = () => peers ??= lifecycle.RequirePeersKnowRefusalAsync();

        foreach (DatabaseDescriptor database in openDatabases())
        {
            ct.ThrowIfCancellationRequested();

            // The common case: no live migration, or one with no deadline. No clock read, no lock.
            if (database.SharedSchema.Editions?.Migrating is not { State: EditionState.Active } migrating || migrating.Deadline.IsNull()
                || !migrating.PreviousRefusedAt.IsNull())
                continue;

            using CancellationTokenSource bound = CancellationTokenSource.CreateLinkedTokenSource(ct);
            bound.CancelAfter(DatabaseBoundMs);

            try
            {
                HLCTimestamp at = now ?? database.Kahuna.Raft.HybridLogicalClock.SendOrLocalEvent(database.Kahuna.Raft.GetLocalNodeId());

                if (await lifecycle.RefusePreviousIfDueAsync(database, at, requirePeers, bound.Token).ConfigureAwait(false) is not { } record)
                    continue;

                refused++;

                if (logger.IsEnabled(LogLevel.Information))
                    logger.LogInformation(
                    "The deadline of edition {Edition} of database {Database} passed; edition {Previous} and requests with no edition now get CADB0858",
                    record.Name, database.Name, database.SharedSchema.Editions?.Previous?.Name);

                await lifecycle.WarnIfClosedInUseAsync(database, record, at, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                logger.LogWarning(
                    "The deadline of the live edition of database {Database} passed, and its previous edition is still open: the pass waited {BoundMs} ms for its locks. The next pass tries again",
                    database.Name, DatabaseBoundMs);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogWarning(ex, "Closing the previous edition of database {Database} after its deadline failed; the next pass tries again", database.Name);
            }
        }

        return refused;
    }

    public async ValueTask DisposeAsync()
    {
        await cts.CancelAsync().ConfigureAwait(false);

        if (loop is not null)
        {
            try { await loop.ConfigureAwait(false); }
            catch { /* the loop logs its own errors */ }
        }

        cts.Dispose();
    }
}
