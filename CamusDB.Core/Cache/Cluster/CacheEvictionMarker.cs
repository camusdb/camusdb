
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;
using CamusDB.Core.Transactions.Models;
using Kommander.Time;

namespace CamusDB.Core.Cache.Cluster;

/// <summary>
/// Runs <c>EVICT CACHE</c>: on this node at once, and on the other nodes of a cluster through a marker key that each
/// of them watches (<see cref="EvictionMarkerWatch"/>). The write of the key is the message. Its value has no meaning.
///
/// <para>The marker is written in a transaction of its own, so <c>EVICT CACHE</c> takes effect when it returns, also
/// inside a transaction that rolls back later.</para>
/// </summary>
internal static class CacheEvictionMarker
{
    /// <summary>The marker of <c>EVICT CACHE ALL</c>. An encoded name never holds this character.</summary>
    private const string AllFamilies = "*";

    /// <summary>
    /// How long a marker stays in the store. A watch reports it when it is written, and a node with no watch has no
    /// entry to evict, so nothing reads it later.
    /// </summary>
    private const int MarkerLifetimeMs = 300_000;

    private static readonly byte[] MarkerValue = [1];

    /// <param name="cacheName">The cache name in lower case, or null for every entry of the database.</param>
    /// <param name="isClusterMode">
    /// True when other nodes can hold entries of the database. The setting of this node does not say whether they do,
    /// so the marker is written also when this node caches nothing.
    /// </param>
    internal static async Task EvictAsync(DatabaseDescriptor database, string? cacheName, bool isClusterMode)
    {
        if (database.Cache is { } cache)
        {
            // The fence refuses the result of a statement that runs now. It read before this eviction, and it would
            // store its result after it.
            cache.PublishGate.FenceAndInvalidate([MetaKeys.CacheEvictionKeyPrefix(database.Id)], HLCTimestamp.Zero, _ =>
            {
                if (cacheName is null)
                    cache.InvalidateDatabase(database.Id);
                else
                    cache.InvalidateCacheName(database.Id, cacheName);
            });
        }

        if (!isClusterMode)
            return;

        try
        {
            await WriteAsync(database, KeyOf(database.Id, cacheName)).ConfigureAwait(false);
        }
        catch (CamusDBException ex)
        {
            throw new CamusDBException(
                ex.Code, $"The cached results are evicted on this node, and the message to the other nodes failed. Run EVICT CACHE again. {ex.Message}");
        }
    }

    private static async Task WriteAsync(DatabaseDescriptor database, string key)
    {
        KvTransaction tx = await database.Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite).ConfigureAwait(false);

        try
        {
            await MetaKeyWriter.WriteMetaKey(database.Kahuna.Kahuna, tx, key, MarkerValue, expiresMs: MarkerLifetimeMs).ConfigureAwait(false);
            await database.Transactions.CommitAsync(tx).ConfigureAwait(false);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The marker key of a cache name. A name is any string, and a <c>/</c> in it would move the key out of the meta
    /// bucket, so the name is percent-encoded.
    /// </summary>
    internal static string KeyOf(string databaseId, string? cacheName) =>
        MetaKeys.CacheEvictionKeyPrefix(databaseId) + (cacheName is null ? AllFamilies : Uri.EscapeDataString(cacheName));

    /// <summary>The cache name of a marker key, or null for the marker of <c>EVICT CACHE ALL</c>.</summary>
    internal static string? CacheNameOf(string databaseId, string key)
    {
        string encoded = key[MetaKeys.CacheEvictionKeyPrefix(databaseId).Length..];
        return encoded == AllFamilies ? null : Uri.UnescapeDataString(encoded);
    }
}
