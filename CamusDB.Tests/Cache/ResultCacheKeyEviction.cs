/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using CamusDB.Core.Cache;
using Kahuna.Shared.KeyValue;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Evicts by the keys of a write alone. A commit derives the keyspaces from the keys before it takes the lock of the
/// gate and passes both. A test names only the keys, so this does the same derivation for it.
/// </summary>
internal static class ResultCacheKeyEviction
{
    internal static void InvalidateByModifiedKeys(
        this IQueryResultCache cache, List<(string key, KeyValueDurability durability)> modifiedKeys) =>
        cache.InvalidateByModifiedKeys(CommitCacheFence.UniqueKeyspacesOf(modifiedKeys), modifiedKeys);
}
