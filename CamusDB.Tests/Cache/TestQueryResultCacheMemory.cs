/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Kommander.Time;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The limits on the memory of the result cache. Every array of a value and every dependency of an entry counts, a
/// change of the limits holds at once, and the names of old entries take no memory.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCacheMemory
{
    private const string Database = "db1";

    private static readonly HLCTimestamp Snapshot = new(1, 1_000, 0);

    private static CachedQueryResult Result(string fingerprint, string cacheName = "c", params ColumnValue[] values) => new(
        cacheName, Database,
        [.. values.Select(value => new QueryResultRow(default, new Dictionary<string, ColumnValue> { ["x"] = value }))],
        fingerprint, Snapshot, QueryCacheStatus.Miss);

    private static async Task<(QueryCacheStatus Status, QueryCacheBypassReason Reason)> PublishAsync(
        QueryResultCache cache, CachedQueryResult result, QueryDependencySet? deps = null) =>
        await cache.TryPublishAsync(result, cache.PublishGate.SnapshotGenerations([], Snapshot), deps);

    private static readonly TestCaseData[] LargeArrays = new (string Name, ColumnValue Value)[]
    {
        ("strings", ColumnValue.FromArray(ColumnType.String, [new(ColumnType.String, new string('x', 10_000))])),
        ("bytes", ColumnValue.FromArray(ColumnType.Bytes, [new(new byte[10_000])])),
    }.Select(value => new TestCaseData(value.Value).SetArgDisplayNames(value.Name)).ToArray();

    [TestCaseSource(nameof(LargeArrays))]
    public async Task TheContentsOfAnArray_CountForTheLimitOfAnEntry(ColumnValue value)
    {
        using QueryResultCache cache = new(CamusDBOptions.Default with { QueryResultCacheMaxEntryBytes = 2_048 }, sweepIntervalMs: -1);

        Assert.That(await PublishAsync(cache, Result("fp", values: value)), Is.EqualTo((QueryCacheStatus.EvictedBeforePublish, QueryCacheBypassReason.OversizedResult)));
        Assert.That(cache.EntryCount, Is.Zero);
    }

    [Test]
    public async Task TheRowKeysOfAnEntry_CountForTheLimitOfTheCache()
    {
        using QueryResultCache cache = new(CamusDBOptions.Default with { QueryResultCacheMaxBytes = 1_000_000 }, sweepIntervalMs: -1);

        for (int entry = 0; entry < 100; entry++)
        {
            string[] rows = [.. Enumerable.Range(0, 1_000).Select(row => $"{Database}:1|r/{entry:x12}{row:x12}")];
            Assert.That((await PublishAsync(cache, Result($"fp{entry}"), new QueryDependencySet([], rows, []))).Status, Is.EqualTo(QueryCacheStatus.Miss));
        }

        // A key of 30 characters takes more than 60 bytes, so 1,000 of them take more than 60 KB.
        Assert.That(cache.EntryCount, Is.InRange(1, 16));
    }

    /// <summary>
    /// Two runs of one statement at the same time. The entry of the newer snapshot stays, whichever run ends first, so a
    /// later write of another node has less to remove and a strict check more to accept.
    /// </summary>
    [Test]
    public async Task OfTwoRunsOfOneStatement_TheNewerSnapshotStays([Values] bool newerFirst)
    {
        using QueryResultCache cache = new(CamusDBOptions.Default, sweepIntervalMs: -1);
        CachedQueryResult older = Result("fp"), newer = older with { CachedAt = new(1, 2_000, 0) };

        foreach (CachedQueryResult result in newerFirst ? new[] { newer, older } : [older, newer])
            Assert.That((await PublishAsync(cache, result)).Status, Is.EqualTo(QueryCacheStatus.Miss));

        Assert.That(cache.EntryCount, Is.EqualTo(1));
        Assert.That(cache.Probe("fp").Result!.CachedAt, Is.EqualTo(newer.CachedAt));
    }

    /// <summary>
    /// The publisher read its configuration and waits for the lock of the gate. The limit goes down in that time.
    /// </summary>
    [Test]
    public async Task ALimitThatGoesDownDuringAPublish_HoldsForThatPublish([Values] bool bytes)
    {
        using QueryResultCache cache = new(CamusDBOptions.Default, sweepIntervalMs: -1);
        await PublishAsync(cache, Result("first", values: new ColumnValue(ColumnType.Integer64, 1)));

        using ManualResetEventSlim held = new(), release = new();
        Task holder = Task.Run(() => cache.PublishGate.Fence("other|r", Snapshot, () =>
        {
            held.Set();
            release.Wait();
        }));
        held.Wait();

        Thread publisher = new(() => PublishAsync(cache, Result("second", values: new ColumnValue(ColumnType.Integer64, 1))).GetAwaiter().GetResult());
        publisher.Start();
        Assert.That(() => publisher.ThreadState.HasFlag(ThreadState.WaitSleepJoin), Is.True.After(10_000, 5), "the publisher must wait for the gate");

        cache.ApplyOptions(bytes
            ? CamusDBOptions.Default with { QueryResultCacheMaxBytes = 0 }
            : CamusDBOptions.Default with { QueryResultCacheMaxEntries = 1 });
        release.Set();
        await holder;
        publisher.Join();

        Assert.That(cache.EntryCount, Is.EqualTo(bytes ? 0 : 1));
    }

    /// <summary>A client that puts a number in the name of the cache makes a new family for each statement.</summary>
    [Test]
    public async Task TheFamiliesOfOldEntries_AreRemoved()
    {
        using QueryResultCache cache = new(CamusDBOptions.Default with { QueryResultCacheMaxEntries = 4 }, sweepIntervalMs: -1);

        for (int name = 0; name < 100; name++)
            await PublishAsync(cache, Result($"fp{name}", cacheName: $"c{name}"));

        // One family for each name, and one for the database.
        Assert.That((cache.EntryCount, cache.FamilyCount), Is.EqualTo((4, 5)));

        cache.InvalidateCacheName(Database, "c99");
        Assert.That((cache.EntryCount, cache.FamilyCount), Is.EqualTo((3, 4)));

        await PublishAsync(cache, Result("fp98b", cacheName: "c98"));
        cache.InvalidateEntry((await cache.TryGetAsync(Database, "c98", "fp98"))!);
        Assert.That((cache.EntryCount, cache.FamilyCount), Is.EqualTo((3, 4)), "the family has another entry");

        cache.InvalidateDatabase(Database);
        Assert.That((cache.EntryCount, cache.FamilyCount), Is.EqualTo((0, 0)));
    }

    [Test]
    public async Task AnEntryThatNeverFits_EvictsNoOther()
    {
        using QueryResultCache cache = new(CamusDBOptions.Default with { QueryResultCacheMaxBytes = 4_096 }, sweepIntervalMs: -1);
        await PublishAsync(cache, Result("small", values: new ColumnValue(ColumnType.Integer64, 1)));

        Assert.That((await PublishAsync(cache, Result("large", values: new ColumnValue(ColumnType.String, new string('x', 10_000))))).Reason,
            Is.EqualTo(QueryCacheBypassReason.OversizedResult));
        Assert.That(await cache.TryGetAsync(Database, "c", "small"), Is.Not.Null);
    }
}
