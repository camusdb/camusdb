
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// A no-op <see cref="IQueryResultCache"/> used when <c>query_result_cache_enabled</c> is
/// <c>false</c> (the default) or when a test or component does not need caching.
///
/// All probes miss, all publishes silently succeed with a <see cref="QueryCacheStatus.Bypass"/>
/// status, and invalidation is a no-op. The <see cref="PublishGate"/> is a real
/// <see cref="CachePublishGate"/> instance so write paths can always call into it safely
/// without a null check, but since nothing ever publishes, what the gate keeps has no effect.
/// </summary>
public sealed class NullQueryResultCache : IQueryResultCache
{
    public static readonly NullQueryResultCache Instance = new();

    public CachePublishGate PublishGate { get; } = new();

    public ValueTask WatchTablesAsync(string databaseId, IReadOnlyList<string> rowKeySpaces, CancellationToken cancellationToken)
        => ValueTask.CompletedTask;

    public void RequestTableWatches(string databaseId, IReadOnlyList<string> rowKeySpaces) { }

    public CacheProbe Probe(string fingerprint) => CacheProbe.Nothing;

    public void RememberRefusal(string fingerprint, QueryCacheBypassReason reason) { }

    public void InvalidateEntry(CachedQueryResult observed) { }

    public Task<(QueryCacheStatus Status, QueryCacheBypassReason Reason)> TryPublishAsync(
        CachedQueryResult result,
        CacheGenerationToken generationToken,
        QueryDependencySet? deps = null,
        CancellationToken cancellationToken = default)
        => Task.FromResult((QueryCacheStatus.Bypass, QueryCacheBypassReason.None));

    public IReadOnlyCollection<CachedQueryResult> HoldByModifiedKeys(
        IReadOnlyCollection<string> keyspaces, IReadOnlyCollection<(string key, KeyValueDurability durability)> modifiedKeys) => [];

    public IReadOnlyCollection<CachedQueryResult> HoldByTables(IReadOnlyCollection<string> rowKeySpaces) => [];

    public void RemoveHeld(IReadOnlyCollection<CachedQueryResult> held) { }

    public void ReleaseHeld(IReadOnlyCollection<CachedQueryResult> held) { }

    public void InvalidateByTables(IReadOnlyCollection<string> rowKeySpaces) { }

    public void InvalidateByTableId(string databaseId, string tableId) { }

    public void InvalidateDatabase(string databaseId) { }

    public void InvalidateCacheName(string databaseId, string cacheName) { }

    /// <summary>
    /// Always returns an owner slot — no single-flight tracking occurs when the cache is
    /// disabled. Every caller executes the plan independently, which is the correct no-op
    /// behavior for the null object.
    /// </summary>
    public SingleFlightSlot EnterSingleFlight(string fingerprint)
        => new(fingerprint, isOwner: true, new TaskCompletionSource<bool>());

    /// <summary>No-op: the null cache has no waiters.</summary>
    public SingleFlightSlot TakeOverSingleFlight(SingleFlightSlot waiter) => waiter;

    /// <summary>No-op: the null cache never registers an in-flight slot.</summary>
    public void ExitSingleFlight(SingleFlightSlot slot, bool published) { }

    /// <summary>No-op: the null cache holds no entries and reads no settings.</summary>
    public void ApplyOptions(CamusDBOptions next) { }
}
