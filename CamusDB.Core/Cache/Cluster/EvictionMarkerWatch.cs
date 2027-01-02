
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Meta;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Cache.Cluster;

/// <summary>
/// The watch on the <c>EVICT CACHE</c> markers of one database (<see cref="CacheEvictionMarker"/>). Every cached
/// statement of the database takes the fence of the marker keyspace, so a statement that read before an eviction on
/// another node does not store its result after it. The end of the watch evicts the whole database, because an
/// eviction can be lost.
///
/// <para><b>No comparison of times.</b> A marker evicts every entry of its name and refuses every running statement.
/// No statement reads the marker key, so nothing puts the commit time of the marker above the snapshots of a node whose
/// clock is ahead, and an entry from before the eviction can have the later time.</para>
///
/// <para>The scope is a range of the meta bucket. A prefix with no group separator is not bound to one partition, so
/// such a watch would cover every partition of the node.</para>
/// </summary>
internal sealed class EvictionMarkerWatch(string databaseId, QueryResultCache cache, ICacheWatchSource source, ILogger logger)
    : CacheWatch(MetaKeys.CacheEvictionKeyPrefix(databaseId), ScopeOf(databaseId), cache, source, logger)
{
    protected override string Kind => "evict-marker";

    protected override void EvictAll() => Cache.InvalidateDatabase(databaseId);

    protected override int Evict(List<WatchedWrite> writes)
    {
        int evicted = 0;

        foreach (WatchedWrite marker in writes)
            evicted += Cache.EvictFamily(databaseId, CacheEvictionMarker.CacheNameOf(databaseId, marker.Key));

        return evicted;
    }

    protected override void Fence(List<WatchedWrite> writes, HLCTimestamp highestCommit, Action evict) =>
        Cache.PublishGate.Fence(Keyspace, highestCommit, evict);

    /// <summary>The removal of a marker, for example by the drop of the database, is no request to evict.</summary>
    protected override bool Concerns(KeyValueWatchEventKind kind) => kind == KeyValueWatchEventKind.Set;

    private static KeyValueWatchScope ScopeOf(string databaseId)
    {
        string prefix = MetaKeys.CacheEvictionKeyPrefix(databaseId);
        return KeyValueWatchScope.ForRange(MetaKeys.MetaBucketPrefix(databaseId), prefix, MetaKeys.PrefixUpperBound(prefix));
    }
}
