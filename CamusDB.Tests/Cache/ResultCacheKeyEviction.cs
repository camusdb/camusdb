
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using CamusDB.Core.Cache;
using CamusDB.Core.Storage.Kv;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Tests;

/// <summary>
/// Short forms of the cache calls for a test that needs one step of a write or of a read. A commit of the engine goes
/// through <see cref="CommitCacheFence"/>, which registers the write and holds the entries before the commit request.
/// </summary>
internal static class ResultCacheKeyEviction
{
    /// <summary>Evicts by the keys of a write alone, with no gate.</summary>
    internal static void InvalidateByModifiedKeys(
        this IQueryResultCache cache, List<(string key, KeyValueDurability durability)> modifiedKeys) =>
        cache.RemoveHeld(cache.HoldByModifiedKeys(CacheWrite.OfKeys(modifiedKeys).Buckets, modifiedKeys));

    internal static Task<CachedQueryResult?> TryGetAsync(
        this IQueryResultCache cache, string databaseId, string cacheName, string fingerprint) =>
        Task.FromResult(cache.Probe(fingerprint).Result);

    internal static Task<(CachedQueryResult Result, QueryDependencySet Deps)?> TryGetWithDepsAsync(
        this IQueryResultCache cache, string databaseId, string cacheName, string fingerprint) =>
        Task.FromResult<(CachedQueryResult, QueryDependencySet)?>(
            cache.Probe(fingerprint) is { Result: { } result } probe ? (result, probe.Deps) : null);
}

/// <summary>
/// The publish gate for a test that names keyspaces and no keys. Each write is then one to the whole table.
/// </summary>
internal static class PublishGateByKeyspace
{
    private static readonly ConditionalWeakTable<CachePublishGate, List<(string Name, CacheWrite Write)>> openWrites = [];

    internal static void MarkWriteInFlight(this CachePublishGate gate, IReadOnlyCollection<string> keyspaces)
    {
        CacheWrite write = CacheWrite.OfTables(TablesOf(keyspaces));
        gate.BeginWrite(write);
        openWrites.GetOrCreateValue(gate).Add((NameOf(keyspaces), write));
    }

    /// <summary>Ends the write that <see cref="MarkWriteInFlight"/> began, or a new one when there is none.</summary>
    internal static void CommitWrite(
        this CachePublishGate gate, IReadOnlyCollection<string> keyspaces, HLCTimestamp commitTimestamp,
        Action<IReadOnlyCollection<string>>? invalidate = null)
    {
        if (Take(gate, keyspaces) is not { } write)
        {
            write = CacheWrite.OfTables(TablesOf(keyspaces));
            gate.BeginWrite(write);
        }

        gate.EndWrite(write, commitTimestamp);
        invalidate?.Invoke(keyspaces);
    }

    internal static void AbortWrite(this CachePublishGate gate, IReadOnlyCollection<string> keyspaces)
    {
        if (Take(gate, keyspaces) is { } write)
            gate.AbortWrite(write);
    }

    internal static bool HasInFlightWrite(this CachePublishGate gate, IReadOnlyCollection<string> keyspaces)
    {
        CacheGenerationToken token = new(HLCTimestamp.Zero);

        try
        {
            return TablesOf(keyspaces).Any(table => gate.BeginRead(token, table).WriteInProgress);
        }
        finally
        {
            gate.EndRead(token);
        }
    }

    /// <summary>The fence of every keyspace at once. A statement takes the fence of a table at its first read.</summary>
    internal static CacheGenerationToken SnapshotGenerations(
        this CachePublishGate gate, IReadOnlyCollection<string> keyspaces, HLCTimestamp readTimestamp = default)
    {
        CacheGenerationToken token = new(readTimestamp);

        foreach (string table in TablesOf(keyspaces))
            gate.BeginRead(token, table);

        return token;
    }

    internal static bool TryPublishUnderGeneration(this CachePublishGate gate, CacheGenerationToken token, Action store) =>
        gate.TryPublish(token, store);

    internal static bool CanPublish(this CachePublishGate gate, CacheGenerationToken token) => gate.TryPublish(token, () => { });

    private static List<string> TablesOf(IReadOnlyCollection<string> keyspaces) =>
        [.. keyspaces.Select(keyspace => keyspace.Contains(KvKeyBuilder.GroupSeparator) ? KvKeyBuilder.RowSpaceOfBucket(keyspace) : keyspace).Distinct()];

    private static string NameOf(IReadOnlyCollection<string> keyspaces) => string.Join(' ', keyspaces);

    private static CacheWrite? Take(CachePublishGate gate, IReadOnlyCollection<string> keyspaces)
    {
        List<(string Name, CacheWrite Write)> open = openWrites.GetOrCreateValue(gate);
        int index = open.FindIndex(write => write.Name == NameOf(keyspaces));

        if (index < 0)
            return null;

        CacheWrite write = open[index].Write;
        open.RemoveAt(index);
        return write;
    }
}
