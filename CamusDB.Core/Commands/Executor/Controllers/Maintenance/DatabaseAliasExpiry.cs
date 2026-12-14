/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers.Maintenance;

/// <summary>
/// Removes the database aliases whose deadline passed (<c>RENAME DATABASE … WITH (ALIAS = true, DEADLINE = …)</c>).
/// The loop runs on every node, and a pass acts only while the node leads the registry partition
/// (<see cref="EmbeddedKahuna.AmILeaderForKeyAsync"/>), the election that <see cref="OrphanReclaimer"/> uses.
///
/// <para><b>One clock decides.</b> An alias resolves while its key exists. Only the leader compares the deadline
/// with its own clock, and it removes the key in a KV transaction (<see cref="DatabaseRegistry.RemoveExpiredAliasesAsync"/>).
/// No node stops to resolve an alias from its own clock, so all nodes agree on the alias, up to the generation
/// lease of the registry cache. A leader clock that jumps forward removes an alias early: a client that still
/// sends the old name gets the error of a name that does not exist, and no data is wrong.</para>
///
/// <para><b>Polling cadence.</b> The loop waits one interval after the end of each pass, so a due alias can stay
/// for more than one interval: the length of a pass, a change of leader, and a removal that failed and waits for
/// the next pass all add to the delay. A removal that fails is logged and the pass continues with the next
/// alias.</para>
/// </summary>
internal sealed class DatabaseAliasExpiry : IAsyncDisposable
{
    /// <summary>How long the loop sleeps between checks of the setting while the check interval is not above zero.</summary>
    private const int DisabledProbeMs = 5_000;

    private readonly EmbeddedKahuna sharedNode;

    private readonly DatabaseRegistry registry;

    private readonly ILogger<ICamusDB> logger;

    private readonly CancellationTokenSource cts = new();

    /// <summary>The options of the engine. The loop reads the field once per pass, so a published change applies at the next pass.</summary>
    private CamusDBOptions options;

    private Task? loop;

    internal DatabaseAliasExpiry(EmbeddedKahuna sharedNode, DatabaseRegistry registry, ILogger<ICamusDB> logger, CamusDBOptions options)
    {
        this.sharedNode = sharedNode;
        this.registry = registry;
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
                int intervalMs = options.DatabaseAliasCheckIntervalMs;

                if (intervalMs <= 0)
                {
                    await Task.Delay(DisabledProbeMs, ct).ConfigureAwait(false);
                    continue;
                }

                await Task.Delay(intervalMs, ct).ConfigureAwait(false);
                await RunPassAsync(now: null, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "The removal of expired database aliases failed; it runs again at the next pass");
            }
        }
    }

    /// <summary>
    /// Runs one pass and returns the number of aliases removed. Does nothing on a node that does not lead the
    /// registry partition. <paramref name="now"/> replaces the clock; tests pass it to move past a deadline without
    /// a wait.
    /// </summary>
    internal async Task<int> RunPassAsync(HLCTimestamp? now, CancellationToken ct)
    {
        if (!await IsLeaderAsync(ct).ConfigureAwait(false))
            return 0;

        HLCTimestamp at = now ?? sharedNode.Raft.HybridLogicalClock.SendOrLocalEvent(sharedNode.Raft.GetLocalNodeId());

        int removed = await registry.RemoveExpiredAliasesAsync(at, IsLeaderAsync, ct, LogFailedRemoval).ConfigureAwait(false);

        if (removed > 0 && logger.IsEnabled(LogLevel.Information))
            logger.LogInformation("Removed {Count} database alias(es) whose deadline passed", removed);

        return removed;
    }

    private Task<bool> IsLeaderAsync(CancellationToken ct) => sharedNode.AmILeaderForKeyAsync(registry.RegistryBucket, ct).AsTask();

    private void LogFailedRemoval(DatabaseAliasRecord alias, Exception ex) =>
        logger.LogWarning(ex, "The removal of expired database alias '{Alias}' failed; it runs again at the next pass", alias.Alias);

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
