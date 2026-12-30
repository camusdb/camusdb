
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Storage.Kv;
using Kahuna.Shared.KeyValue;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Cache.Cluster;

/// <summary>
/// The watch on one table: its rows, its large values and all of its indexes. Every event fences the row keyspace of
/// the table, because a statement takes the fence of that keyspace alone
/// (<see cref="QueryDependencyCollector.TouchTable(KvTableStore)"/>). The key of the event finds the entries, so a
/// write to a column that no index holds leaves an entry of a covering scan in place, as a write of this node does.
///
/// <para>The scope is the placement group of the table. Such a prefix is held by one hash partition, or by the ranges
/// of the table when the keys are range-routed. A prefix with no group separator would watch every partition.</para>
/// </summary>
internal sealed class TableWatch(string rowKeySpace, QueryResultCache cache, ICacheWatchSource source, ILogger logger)
    : CacheWatch(rowKeySpace, KeyValueWatchScope.ForPrefix(KvKeyBuilder.TableGroupPrefixOf(rowKeySpace)), cache, source, logger)
{
    private readonly string[] table = [rowKeySpace];

    protected override string Kind => "table";

    protected override void EvictAll() => Cache.InvalidateByTables(table);

    protected override int Evict(List<WatchedWrite> writes) => Cache.InvalidateOlderThan(writes);
}
