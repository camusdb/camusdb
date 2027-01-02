
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using CamusDB.Core.Catalogs.Meta;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Cache.Cluster;

/// <summary>
/// Evicts the entries of one result cache when another node commits a write. It keeps one watch for each table that a
/// cached statement read and one for the <c>EVICT CACHE</c> markers of each database that has an entry. A node that
/// caches nothing watches nothing, and the node that commits does no work for the caches of the others. In cluster
/// mode only: a standalone node commits every write itself.
///
/// <para><b>Ownership.</b> The engine creates it, because the cache is older than the node it serves, and stops it
/// before the node stops. The cache asks it for the watches of a statement and drives the idle close from its own
/// sweep.</para>
///
/// <para>See <see cref="CacheWatch"/> for the rules that make an entry correct.</para>
/// </summary>
internal sealed class WatchEvictionSubscriber : IAsyncDisposable
{
    private readonly QueryResultCache cache;

    private readonly ICacheWatchSource source;

    private readonly ILogger logger;

    /// <summary>The configuration snapshot. Read at each opening and at each sweep, so a change needs no restart.</summary>
    private CamusDBOptions options;

    /// <summary>The watches by the keyspace that they fence. A watch leaves when it is idle.</summary>
    private readonly ConcurrentDictionary<string, CacheWatch> watches = new(StringComparer.Ordinal);

    private volatile bool stopped;

    internal WatchEvictionSubscriber(QueryResultCache cache, ICacheWatchSource source, CamusDBOptions options, ILogger logger)
    {
        this.cache = cache;
        this.source = source;
        this.options = options;
        this.logger = logger;
    }

    internal void ApplyOptions(CamusDBOptions next) => Volatile.Write(ref options, next);

    /// <summary>The number of watches that are open now.</summary>
    internal int OpenWatchCount => watches.Values.Count(watch => watch.IsOpen);

    /// <summary>
    /// Opens the watch of each table in <paramref name="rowKeySpaces"/> and the one of the eviction markers of the
    /// database, where they are not open, and waits until each one is open or refused. Call it before the statement
    /// takes its snapshot. A refusal is no error: the publish gate knows which keyspaces have a watch.
    /// </summary>
    internal async ValueTask EnsureOpenAsync(string databaseId, IReadOnlyList<string> rowKeySpaces, CancellationToken cancellationToken)
    {
        List<Task>? pending = null;

        Collect(EnsureMarkers(databaseId));

        for (int i = 0; i < rowKeySpaces.Count; i++)
            Collect(EnsureTable(databaseId, rowKeySpaces[i]));

        if (pending is not null)
            await Task.WhenAll(pending).WaitAsync(cancellationToken).ConfigureAwait(false);

        void Collect(Task opening)
        {
            if (!opening.IsCompleted)
                (pending ??= []).Add(opening);
        }
    }

    /// <summary>
    /// Asks for the same watches as <see cref="EnsureOpenAsync"/> and returns at once. An opening runs on its own and
    /// does not fail, and a watch that was refused has its pause.
    /// </summary>
    internal void RequestOpen(string databaseId, IReadOnlyList<string> rowKeySpaces)
    {
        _ = EnsureMarkers(databaseId);

        for (int i = 0; i < rowKeySpaces.Count; i++)
            _ = EnsureTable(databaseId, rowKeySpaces[i]);
    }

    private Task EnsureMarkers(string databaseId) =>
        Ensure(MetaKeys.CacheEvictionKeyPrefix(databaseId), databaseId, static (database, _, self) =>
            new EvictionMarkerWatch(database, self.cache, self.source, self.logger));

    private Task EnsureTable(string databaseId, string rowKeySpace) =>
        Ensure(rowKeySpace, databaseId, static (_, keyspace, self) =>
            new TableWatch(keyspace, self.cache, self.source, self.logger));

    private Task Ensure(string keyspace, string databaseId, Func<string, string, WatchEvictionSubscriber, CacheWatch> create)
    {
        while (!stopped)
        {
            CacheWatch watch = watches.TryGetValue(keyspace, out CacheWatch? existing)
                ? existing
                : watches.GetOrAdd(keyspace, create(databaseId, keyspace, this));

            if (!watch.TryEnsureOpen(Volatile.Read(ref options).QueryResultCacheWatchOpenTimeoutMs, out Task opening))
            {
                // The watch was idle and is closed. The sweep that closed it may not have removed it yet.
                watches.TryRemove(new(keyspace, watch));
                continue;
            }

            // The stop reads the watches after it sets the flag, and it may have missed this one.
            return stopped ? watch.RetireAsync() : opening;
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Closes each watch that no entry depends on and that no statement asked for in the time of
    /// <see cref="CamusDBOptions.QueryResultCacheWatchIdleCloseMs"/>. This is also how the watch of a dropped table
    /// or database ends. The sweep of the cache calls it.
    /// </summary>
    internal void CloseIdle()
    {
        if (watches.IsEmpty)
            return;

        int idleMs = Volatile.Read(ref options).QueryResultCacheWatchIdleCloseMs;
        long now = Environment.TickCount64;
        HashSet<string> inUse = cache.WatchedKeyspacesInUse();

        foreach ((string keyspace, CacheWatch watch) in watches)
        {
            if (watch.TryRetire(now, idleMs, inUse.Contains(keyspace)))
                watches.TryRemove(new(keyspace, watch));
        }
    }

    /// <summary>
    /// Closes every watch and waits for the readers. A statement that runs later stores its result with no watch.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        stopped = true;

        foreach ((string keyspace, CacheWatch watch) in watches)
        {
            watches.TryRemove(new(keyspace, watch));
            await watch.RetireAsync().ConfigureAwait(false);
        }
    }
}
