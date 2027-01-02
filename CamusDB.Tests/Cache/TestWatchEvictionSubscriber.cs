/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;

using NUnit.Framework;

using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Cache.Cluster;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The rules for the watches that report the writes of other nodes to the result cache. The test controls the frames
/// and the clock, because a real store gives these orders only by chance.
/// </summary>
[TestFixture]
// Serial: the metrics belong to the process, and one test here compares their values.
[NonParallelizable]
public sealed class TestWatchEvictionSubscriber
{
    private const string Database = "db1";

    private static readonly string Orders = KvKeyBuilder.RowSpaceOf(Database, "1");

    private static readonly string Customers = KvKeyBuilder.RowSpaceOf(Database, "11");

    private static readonly string Markers = MetaKeys.CacheEvictionKeyPrefix(Database);

    private FakeWatchSource source = null!;

    private QueryResultCache cache = null!;

    private WatchEvictionSubscriber subscriber = null!;

    [SetUp]
    public void Create() => Build(CamusDBOptions.Default);

    [TearDown]
    public async Task Stop()
    {
        await subscriber.DisposeAsync();
        cache.Dispose();
    }

    private void Build(CamusDBOptions options)
    {
        source = new();
        cache = new(options, sweepIntervalMs: -1);
        subscriber = new(cache, source, options, NullLogger.Instance);
        cache.JoinCluster(subscriber);
    }

    // ── Events ────────────────────────────────────────────────────────────────

    [Test]
    public async Task AWriteOfAnotherNode_EvictsTheEntriesThatAreOlder()
    {
        await PublishAsync("old", Orders);
        HLCTimestamp commit = source.ReadClock();
        await PublishAsync("new", Orders);

        source.Of(Orders).Write(Orders + "/a", commit);
        await source.Of(Orders).ReadAsync();

        Assert.That(await CachedAsync("old", "new"), Is.EqualTo(new[] { "new" }), "the entry read after the commit holds the write");

        source.Of(Orders).Write(Orders + "/a", commit);
        await source.Of(Orders).ReadAsync();

        Assert.That(await CachedAsync("old", "new"), Is.EqualTo(new[] { "new" }), "a repeated event changes nothing");
    }

    [Test]
    public async Task AWrite_EvictsOnlyTheEntriesOfItsTable()
    {
        await PublishAsync("orders", Orders);
        await PublishAsync("customers", Customers);
        await PublishAsync("both", Orders, Customers);

        source.Of(Orders).Write(Orders + "/a", source.ReadClock());
        await source.Of(Orders).ReadAsync();

        Assert.That(await CachedAsync("orders", "customers", "both"), Is.EqualTo(new[] { "customers" }));
    }

    [Test]
    public async Task ABatchOfWrites_KeepsTheTimeOfEachKeySpace()
    {
        string index = KvKeyBuilder.IndexSpaceOf(Database, "1", "7");
        HLCTimestamp before = source.ReadClock();
        await PublishAsync("rows", [Orders], Orders);
        await PublishAsync("index", [Orders], index);

        // The late write is in the index only. The rows were read after the write to them.
        source.Of(Orders).Hold();
        source.Of(Orders).Write(Orders + "/a", before);
        source.Of(Orders).Write(index + "/k", source.ReadClock());
        source.Of(Orders).Write(Orders + "/b", before);
        source.Of(Orders).Release();
        await source.Of(Orders).ReadAsync();

        Assert.That(await CachedAsync("rows", "index"), Is.EqualTo(new[] { "rows" }));
    }

    /// <summary>
    /// The keys of two buckets alternate, and each key has an early and a late write. The entries read between the two
    /// writes, or after both.
    /// </summary>
    [Test]
    public async Task ABatchInAnyOrder_EvictsByTheLatestWriteOfEachKey([Values] bool latestFirst)
    {
        string index = KvKeyBuilder.IndexSpaceOf(Database, "1", "7");
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);

        HLCTimestamp early = source.ReadClock();
        await PublishAsync("rows between", [Orders], Orders);
        await PublishAsync("index between", [Orders], index);
        HLCTimestamp late = source.ReadClock();
        await PublishAsync("rows after", [Orders], Orders);
        await PublishAsync("index after", [Orders], index);

        source.Of(Orders).Hold();

        for (int key = 0; key < 50; key++)
        {
            foreach (HLCTimestamp commit in latestFirst ? new[] { late, early } : [early, late])
            {
                source.Of(Orders).Write($"{Orders}/{key}", commit);
                source.Of(Orders).Write($"{index}/{key}", commit);
            }
        }

        source.Of(Orders).Release();
        await source.Of(Orders).ReadAsync();

        Assert.That(await CachedAsync("rows between", "index between", "rows after", "index after"), Is.EqualTo(new[] { "rows after", "index after" }));
    }

    [Test]
    public async Task ADelete_Evicts()
    {
        await PublishAsync("entry", Orders);

        source.Of(Orders).Write(Orders + "/a", source.ReadClock(), KeyValueWatchEventKind.Deleted);
        await source.Of(Orders).ReadAsync();

        Assert.That(await CachedAsync("entry"), Is.Empty);
    }

    [Test]
    public async Task AWriteWithNoCommitTime_Evicts()
    {
        await PublishAsync("entry", Orders);
        HLCTimestamp snapshot = source.ReadClock();

        source.Of(Orders).Write(Orders + "/a", HLCTimestamp.Zero);
        await source.Of(Orders).ReadAsync();

        Assert.That(await CachedAsync("entry"), Is.Empty);
        Assert.That(await PublishAtAsync("entry", snapshot, Orders), Is.EqualTo(QueryCacheStatus.Bypass), "a snapshot from before the event may miss the write");
    }

    [Test]
    public async Task ALargeValue_IsFoundThroughItsRow_AndAnUnknownKeyEvictsTheTable()
    {
        await PublishAsync("entry", Orders);

        source.Of(Orders).Write(KvKeyBuilder.LargeValueSpaceOf(Database, "1") + "/a0001", source.ReadClock());
        await source.Of(Orders).ReadAsync();
        Assert.That(await CachedAsync("entry"), Is.EqualTo(new[] { "entry" }));

        source.Of(Orders).Write($"{Database}:1|z/a", source.ReadClock());
        await source.Of(Orders).ReadAsync();
        Assert.That(await CachedAsync("entry"), Is.Empty);
    }

    [Test]
    public async Task AStatementThatReadBeforeAReportedWrite_DoesNotPublishAfterIt()
    {
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);
        HLCTimestamp snapshot = source.ReadClock();
        QueryDependencyCollector running = Collect(snapshot, [Orders], Orders);

        source.Of(Orders).Write(Orders + "/a", source.ReadClock());
        await source.Of(Orders).ReadAsync();

        Assert.That(await PublishAsync("entry", snapshot, running), Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));
    }

    [Test]
    public async Task AStatementThatReadAReportedWrite_Publishes()
    {
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);
        HLCTimestamp commit = source.ReadClock();
        HLCTimestamp snapshot = source.ReadClock();
        QueryDependencyCollector running = Collect(snapshot, [Orders], Orders);

        source.Of(Orders).Write(Orders + "/a", commit);
        await source.Of(Orders).ReadAsync();

        Assert.That(await PublishAsync("entry", snapshot, running), Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That(await CachedAsync("entry"), Is.EqualTo(new[] { "entry" }));
    }

    // ── Opening ───────────────────────────────────────────────────────────────

    /// <summary>
    /// The write is applied on this node before the watch exists, so no event reports it, and the snapshot is older
    /// than the write. Only the time of the registration can refuse the result.
    /// </summary>
    [Test]
    public async Task ASnapshotFromBeforeTheRegistration_DoesNotPublish()
    {
        HLCTimestamp snapshot = source.ReadClock();
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);

        Assert.That(await PublishAtAsync("early", snapshot, Orders), Is.EqualTo(QueryCacheStatus.Bypass));
        Assert.That(await PublishAtAsync("moved", source.ReadClock(), Orders), Is.EqualTo(QueryCacheStatus.Miss));
    }

    /// <summary>
    /// The commit time of a write can be ahead of the clock of a node that applied it. A snapshot that the node takes
    /// after the registration is then still older than the write, and no event reports it.
    /// </summary>
    [Test]
    public async Task ASnapshotBelowAWriteThatIsAheadOfTheClock_DoesNotPublish()
    {
        source.OpenedAhead = 500;
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);

        Assert.That(await PublishAtAsync("below", source.ReadClock(), Orders), Is.EqualTo(QueryCacheStatus.Bypass));

        source.Advance(500);
        Assert.That(await PublishAtAsync("above", source.ReadClock(), Orders), Is.EqualTo(QueryCacheStatus.Miss));
    }

    [Test]
    public async Task ARunningStatementWithAnOlderSnapshot_DoesNotPublishAfterTheRegistration()
    {
        HLCTimestamp snapshot = source.ReadClock();
        QueryDependencyCollector running = Collect(snapshot, [Orders], Orders);
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);

        Assert.That(await PublishAsync("entry", snapshot, running), Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));
    }

    [Test]
    public async Task AReadOfTheLatestValues_PublishesOnlyWithNoWatch()
    {
        Assert.That(await PublishAtAsync("entry", HLCTimestamp.Zero, Orders), Is.EqualTo(QueryCacheStatus.Miss));

        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);
        Assert.That(await CachedAsync("entry"), Is.Empty, "the entry was stored with no watch");
        Assert.That(await PublishAtAsync("entry", HLCTimestamp.Zero, Orders), Is.EqualTo(QueryCacheStatus.Bypass));
    }

    [Test]
    public async Task CallersThatAskAtTheSameTime_ShareOneOpening()
    {
        source.Gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Task[] callers = [.. Enumerable.Range(0, 20).Select(_ => cache.WatchTablesAsync(Database, [Orders], CancellationToken.None).AsTask())];

        await source.WaitForRequestsAsync(2);
        source.Gate.SetResult();
        await Task.WhenAll(callers);

        Assert.That(source.Requests, Is.EquivalentTo(new[] { Markers, Orders }));
        Assert.That(subscriber.OpenWatchCount, Is.EqualTo(2));
    }

    [Test]
    public async Task TheScopes_AreBoundToTheTableAndToTheMarkers()
    {
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);

        KeyValueWatchScope table = source.Of(Orders).Scope;
        Assert.That(table.Kind, Is.EqualTo(KeyValueWatchScopeKind.Prefix));
        Assert.That(table.Matches(Orders + "/a"), Is.True);
        Assert.That(table.Matches(KvKeyBuilder.IndexSpaceOf(Database, "1", "7") + "/k"), Is.True);
        Assert.That(table.Matches(Customers + "/a"), Is.False, "the id of the other table starts with the id of this one");

        KeyValueWatchScope markers = source.Of(Markers).Scope;
        Assert.That(markers.Kind, Is.EqualTo(KeyValueWatchScopeKind.Range), "a prefix with no group separator covers every partition");
        Assert.That(markers.Matches(CacheEvictionMarker.KeyOf(Database, "a/b")), Is.True);
        Assert.That(markers.Matches(MetaKeys.VersionKey(Database)), Is.False);
    }

    [TestCase(KeyValueResponseType.DoesNotExist)]
    [TestCase(KeyValueResponseType.WatchLimitReached)]
    [TestCase(KeyValueResponseType.InvalidInput)]
    public async Task ARefusedWatch_LeavesTheEntryToItsTtl_AndIsAskedForAgainAfterAPause(KeyValueResponseType answer)
    {
        source.Answer = _ => answer;

        Assert.That(await PublishAsync("entry", Orders), Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That((await ReadAsync("entry"))!.SeesEveryWrite, Is.False);
        Assert.That(source.Requests, Has.Count.EqualTo(2));

        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);
        Assert.That(source.Requests, Has.Count.EqualTo(2), "the pause is not over");

        source.Answer = _ => KeyValueResponseType.Get;
        await WaitUntilAsync(async () =>
        {
            await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);
            return subscriber.OpenWatchCount == 2;
        });

        Assert.That(await CachedAsync("entry"), Is.Empty, "a write between the entry and the watch is not known");
        await PublishAsync("entry", Orders);
        Assert.That((await ReadAsync("entry"))!.SeesEveryWrite, Is.True);
    }

    /// <summary>A hit asks for the watch too. It does not wait for the answer, because the entry has its TTL.</summary>
    [Test]
    public async Task ARequestWithNoWait_OpensTheWatchThatWasRefused()
    {
        source.Answer = _ => KeyValueResponseType.DoesNotExist;
        await PublishAsync("entry", Orders);

        source.Answer = _ => KeyValueResponseType.Get;
        source.Gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await WaitUntilAsync(() =>
        {
            cache.RequestTableWatches(Database, [Orders]);
            return Task.FromResult(source.Requests.Count == 4);
        });
        Assert.That(await CachedAsync("entry"), Is.EqualTo(new[] { "entry" }), "the watch is not open yet");

        source.Gate.SetResult();
        await WaitUntilAsync(() => Task.FromResult(subscriber.OpenWatchCount == 2));
        Assert.That(await CachedAsync("entry"), Is.Empty, "a write between the entry and the watch is not known");
    }

    [Test]
    public async Task ARetryAnswer_IsAskedAgainInsideTheLimit()
    {
        int answers = 0;
        source.Answer = scope => scope.Kind == KeyValueWatchScopeKind.Prefix && ++answers < 4 ? KeyValueResponseType.MustRetry : KeyValueResponseType.Get;

        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);

        Assert.That(answers, Is.EqualTo(4));
        Assert.That(subscriber.OpenWatchCount, Is.EqualTo(2));
    }

    [Test]
    public async Task ARetryAnswerPastTheLimit_IsARefusal()
    {
        Build(CamusDBOptions.Default with { QueryResultCacheWatchOpenTimeoutMs = 50 });
        source.Answer = _ => KeyValueResponseType.MustRetry;

        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.That(subscriber.OpenWatchCount, Is.Zero);
    }

    [Test]
    public async Task AnOpeningThatFails_IsARefusal()
    {
        source.Answer = _ => throw new InvalidOperationException("no node");

        Assert.That(await PublishAsync("entry", Orders), Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That((await ReadAsync("entry"))!.SeesEveryWrite, Is.False);
    }

    [Test]
    public async Task ALiveChangeOfTheTimeout_ReachesTheNextOpening()
    {
        source.Answer = _ => KeyValueResponseType.MustRetry;
        cache.ApplyOptions(CamusDBOptions.Default with { QueryResultCacheWatchOpenTimeoutMs = 20 });

        long start = Environment.TickCount64;
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(10));

        Assert.That(Environment.TickCount64 - start, Is.LessThan(CamusDBOptions.Default.QueryResultCacheWatchOpenTimeoutMs));
    }

    // ── Loss of continuity ────────────────────────────────────────────────────

    [Test]
    public async Task TheEndOfAWatch_EvictsTheTable_AndTheNextMissOpensANewOne(
        [Values("lagged", "closed", "failed")] string end)
    {
        await PublishAsync("orders", Orders);
        await PublishAsync("customers", Customers);

        FakeStream lost = source.Of(Orders);
        HLCTimestamp snapshot = source.ReadClock();
        QueryDependencyCollector running = Collect(snapshot, [Orders], Orders);

        lost.End(
            end == "lagged" ? KeyValueWatchFrame.ForLagged(1, KeyValueWatchLagReason.PartitionStateReplaced, HLCTimestamp.Zero) : null,
            end == "failed" ? new InvalidOperationException("broken stream") : null);
        await WaitUntilAsync(() => Task.FromResult(subscriber.OpenWatchCount == 2 && lost.Disposed));

        Assert.That(await CachedAsync("orders", "customers"), Is.EqualTo(new[] { "customers" }));
        Assert.That(await PublishAsync("orders", snapshot, running), Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));

        Assert.That(await PublishAsync("orders", Orders), Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That(source.Of(Orders), Is.Not.SameAs(lost));
        Assert.That((await ReadAsync("orders"))!.SeesEveryWrite, Is.True);
    }

    // ── EVICT CACHE markers ───────────────────────────────────────────────────

    [Test]
    public async Task AMarker_EvictsItsCacheNameOnly()
    {
        await PublishAsync("a", Orders);
        await PublishAsync("b", Orders);

        source.Of(Markers).Write(CacheEvictionMarker.KeyOf(Database, "family-of-a"), source.ReadClock());
        await source.Of(Markers).ReadAsync();
        Assert.That(await CachedAsync("a", "b"), Is.EqualTo(new[] { "b" }));

        source.Of(Markers).Write(CacheEvictionMarker.KeyOf(Database, null), source.ReadClock());
        await source.Of(Markers).ReadAsync();
        Assert.That(await CachedAsync("a", "b"), Is.Empty);
    }

    [Test]
    public async Task TheRemovalOfAMarker_EvictsNothing()
    {
        await PublishAsync("a", Orders);

        source.Of(Markers).Write(CacheEvictionMarker.KeyOf(Database, null), source.ReadClock(), KeyValueWatchEventKind.Deleted);
        await source.Of(Markers).ReadAsync();

        Assert.That(await CachedAsync("a"), Is.EqualTo(new[] { "a" }));
    }

    /// <summary>
    /// The node that caches has the faster clock, so its snapshots are above the commit time of a marker that was
    /// written after them. The time says nothing, and the marker still evicts and refuses.
    /// </summary>
    [Test]
    public async Task AMarkerWithACommitTimeBelowTheSnapshots_EvictsAndRefuses()
    {
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);
        HLCTimestamp slowClock = source.ReadClock();
        await PublishAsync("a", Orders);
        HLCTimestamp snapshot = source.ReadClock();
        QueryDependencyCollector running = Collect(snapshot, [Orders, Markers], Orders);

        source.Of(Markers).Write(CacheEvictionMarker.KeyOf(Database, "family-of-a"), slowClock);
        await source.Of(Markers).ReadAsync();

        Assert.That(await CachedAsync("a"), Is.Empty);
        Assert.That(await PublishAsync("a", snapshot, running), Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));
    }

    [Test]
    public async Task AMarker_RefusesAStatementThatReadBeforeIt()
    {
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);
        HLCTimestamp snapshot = source.ReadClock();
        QueryDependencyCollector running = Collect(snapshot, [Orders, Markers], Orders);

        source.Of(Markers).Write(CacheEvictionMarker.KeyOf(Database, "family-of-a"), source.ReadClock());
        await source.Of(Markers).ReadAsync();

        Assert.That(await PublishAsync("a", snapshot, running), Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));
    }

    [TestCase("orders")]
    [TestCase("a/b|c:d*~;")]
    [TestCase("*")]
    [TestCase("ñandú 100%")]
    public void AMarkerKey_KeepsAnyName_InTheMetaBucket(string name)
    {
        string key = CacheEvictionMarker.KeyOf(Database, name);

        Assert.That(key[..key.LastIndexOf('/')], Is.EqualTo(MetaKeys.MetaBucketPrefix(Database)));
        Assert.That(CacheEvictionMarker.CacheNameOf(Database, key), Is.EqualTo(name));
        Assert.That(key, Is.Not.EqualTo(CacheEvictionMarker.KeyOf(Database, null)));
        Assert.That(CacheEvictionMarker.CacheNameOf(Database, CacheEvictionMarker.KeyOf(Database, null)), Is.Null);
    }

    // ── Idle close and stop ───────────────────────────────────────────────────

    [Test]
    public async Task AnIdleWatch_Closes_WhenNoEntryNeedsIt()
    {
        Build(CamusDBOptions.Default with { QueryResultCacheWatchIdleCloseMs = 30 });
        await PublishAsync("orders", Orders);
        await cache.WatchTablesAsync(Database, [Customers], CancellationToken.None);
        Assert.That(subscriber.OpenWatchCount, Is.EqualTo(3));

        await Task.Delay(60);
        cache.Sweep();
        Assert.That(subscriber.OpenWatchCount, Is.EqualTo(2), "the watch of the table with no entry");
        await WaitUntilAsync(() => Task.FromResult(source.Of(Customers).Disposed));

        cache.InvalidateDatabase(Database);
        await Task.Delay(60);
        cache.Sweep();
        Assert.That(subscriber.OpenWatchCount, Is.Zero, "the entry is gone, so its table and the markers have no use");
    }

    [Test]
    public async Task ALiveChangeOfTheIdleTime_ReachesTheNextSweep()
    {
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);
        await Task.Delay(30);
        cache.Sweep();
        Assert.That(subscriber.OpenWatchCount, Is.EqualTo(2));

        cache.ApplyOptions(CamusDBOptions.Default with { QueryResultCacheWatchIdleCloseMs = 10 });
        cache.Sweep();
        Assert.That(subscriber.OpenWatchCount, Is.Zero);
    }

    [Test]
    public async Task AStatementThatRunsDuringTheIdleClose_DoesNotPublish()
    {
        Build(CamusDBOptions.Default with { QueryResultCacheWatchIdleCloseMs = 0 });
        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);
        HLCTimestamp snapshot = source.ReadClock();
        QueryDependencyCollector running = Collect(snapshot, [Orders], Orders);

        cache.Sweep();

        Assert.That(await PublishAsync("entry", snapshot, running), Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));
    }

    /// <summary>
    /// Statements, writes, losses and idle closes at the same time. A statement reads a counter at its snapshot, as a
    /// snapshot read does, and the entry must never be older than the last write that was reported.
    /// </summary>
    [Test]
    public async Task ManyStatementsBesideWritesLossesAndIdleCloses_LeaveNoStaleEntry()
    {
        Build(CamusDBOptions.Default with { QueryResultCacheWatchIdleCloseMs = 0 });
        using CancellationTokenSource done = new(TimeSpan.FromSeconds(2));
        int published = 0;

        Task[] statements = [.. Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                if (await PublishAsync("entry", Orders) == QueryCacheStatus.Miss)
                    Interlocked.Increment(ref published);
            }
        }))];

        Task closes = Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                cache.Sweep();
                await Task.Delay(1);
            }
        });

        Task losses = Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                source.TryOf(Orders)?.End(KeyValueWatchFrame.ForLagged(1, KeyValueWatchLagReason.Overflow, HLCTimestamp.Zero), null);
                await Task.Delay(3);
            }
        });

        try
        {
            while (!done.IsCancellationRequested)
            {
                // The node applies the write: the clock is past the commit time, and each open watch gets the event.
                HLCTimestamp commit = source.ReadClock();
                FakeStream? stream = source.TryOf(Orders);
                stream?.Write(Orders + "/a", commit);

                if (stream is null || !await stream.TryReadAsync())
                    continue;

                if (await ReadAsync("entry") is { } entry)
                    Assert.That(entry.CachedAt, Is.GreaterThanOrEqualTo(commit));
            }
        }
        finally
        {
            done.Cancel();
            await Task.WhenAll([.. statements, closes, losses]);
        }

        Assert.That(published, Is.Positive);
    }

    [Test]
    public async Task TheStop_ClosesEveryWatch_AndALaterStatementStoresWithNone()
    {
        await PublishAsync("entry", Orders, Customers);
        FakeStream[] open = [source.Of(Orders), source.Of(Customers), source.Of(Markers)];

        await subscriber.DisposeAsync();

        Assert.That(open.All(stream => stream.Disposed), Is.True);
        Assert.That(subscriber.OpenWatchCount, Is.Zero);
        Assert.That(await CachedAsync("entry"), Is.Empty);

        Assert.That(await PublishAsync("entry", Orders), Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That((await ReadAsync("entry"))!.SeesEveryWrite, Is.False);
        Assert.That(subscriber.OpenWatchCount, Is.Zero);
    }

    [Test]
    public async Task WithNoSubscriber_AnEntrySaysWhichWritesEvictIt([Values] bool cluster)
    {
        using QueryResultCache alone = new(CamusDBOptions.Default, sweepIntervalMs: -1);

        if (cluster)
            alone.JoinCluster(watches: null);

        cache = alone;
        await PublishAsync("entry", Orders);

        Assert.That((await ReadAsync("entry"))!.SeesEveryWrite, Is.EqualTo(!cluster));
    }

    // ── TTL ───────────────────────────────────────────────────────────────────

    /// <summary>
    /// The events of a watch come after the commits, and a node that is cut off gets none. When other nodes write, the
    /// TTL is then the only limit on the age of the rows, with a watch and with none, so a slow statement uses a part of
    /// it. The writes of a single node evict its entries themselves, and a strict entry is checked at each hit.
    /// </summary>
    [Test]
    public async Task TheTtl_CountsFromTheRead_WhenOtherNodesWrite([Values("watched", "no watch", "one node")] string writers, [Values] bool strict)
    {
        using QueryResultCache alone = new(CamusDBOptions.Default, sweepIntervalMs: -1);

        if (writers == "one node")
            cache = alone;
        else if (writers == "no watch")
            source.Answer = _ => KeyValueResponseType.DoesNotExist;

        await cache.WatchTablesAsync(Database, [Orders], CancellationToken.None);

        async Task<(QueryCacheStatus, QueryCacheBypassReason)> StoreAsync(string fingerprint, int readMsAgo)
        {
            HLCTimestamp snapshot = source.ReadClock();
            Assert.That(Collect(snapshot, [Orders, Markers], Orders).Seal(out CacheGenerationToken? token, out QueryDependencySet deps), Is.EqualTo(QueryCacheBypassReason.None));

            return await cache.TryPublishAsync(
                new("family-of-" + fingerprint, Database, [], fingerprint, snapshot, QueryCacheStatus.Miss,
                    HintTtlMs: 2_000, HintIsStrict: strict, ReadAtMs: Environment.TickCount64 - readMsAgo),
                token!, deps);
        }

        bool limitsTheAge = writers != "one node" && !strict;

        Assert.That(
            await StoreAsync("old", readMsAgo: 3_000),
            Is.EqualTo(limitsTheAge ? (QueryCacheStatus.EvictedBeforePublish, QueryCacheBypassReason.TtlElapsed) : (QueryCacheStatus.Miss, QueryCacheBypassReason.None)));

        Assert.That(await StoreAsync("used", readMsAgo: 1_500), Is.EqualTo((QueryCacheStatus.Miss, QueryCacheBypassReason.None)));
        Assert.That((await ReadAsync("used"))!.SeesEveryWrite, Is.EqualTo(writers != "no watch"));

        await Task.Delay(600);
        Assert.That(await CachedAsync("used"), limitsTheAge ? Is.Empty : Is.EqualTo(new[] { "used" }));
    }

    // ── Metrics ───────────────────────────────────────────────────────────────

    [Test]
    public async Task TheMetrics_ReportTheWatchesAndWhatTheyEvict()
    {
        using RecordedMetrics metrics = new();
        await PublishAsync("entry", Orders);
        Assert.That(metrics["watches", "table"], Is.EqualTo(1));
        Assert.That(metrics["watches", "evict-marker"], Is.EqualTo(1));

        source.Of(Orders).Hold();
        source.Of(Orders).Write(Orders + "/a", source.ReadClock());
        source.Of(Orders).Write(Orders + "/b", source.ReadClock());
        source.Of(Orders).Write($"{Database}:1|z/a", source.ReadClock());
        source.Of(Orders).Release();
        await source.Of(Orders).ReadAsync();
        await WaitUntilAsync(() => Task.FromResult(metrics["watch.delay", "table"] == 1));

        Assert.That(metrics["watch.events", "table"], Is.EqualTo(3));
        Assert.That(metrics["watch.evictions", "table"], Is.EqualTo(1));
        Assert.That(metrics["watch.unknown_keys"], Is.EqualTo(1));

        source.Of(Orders).End(KeyValueWatchFrame.ForLagged(1, KeyValueWatchLagReason.Overflow, HLCTimestamp.Zero), null);
        await WaitUntilAsync(() => Task.FromResult(metrics["watch.closes", "table", nameof(KeyValueWatchLagReason.Overflow)] == 1));
        Assert.That(metrics["watches", "table"], Is.Zero);

        source.Answer = _ => KeyValueResponseType.DoesNotExist;
        await cache.WatchTablesAsync(Database, [Customers], CancellationToken.None);
        Assert.That(metrics["watch.refusals", "table", nameof(KeyValueResponseType.DoesNotExist)], Is.EqualTo(1));

        await subscriber.DisposeAsync();
        Assert.That(metrics["watches", "evict-marker"], Is.Zero);
        Assert.That(metrics["watch.closes", "evict-marker", "Stopped"], Is.EqualTo(1));
    }

    /// <summary>
    /// A hit can return the row from before the first write of the batch until the eviction ends, so that write gives
    /// the delay. The last write of the batch waited for the least time.
    /// </summary>
    [Test]
    public async Task TheDelay_IsTheOneOfTheOldestWriteOfTheBatch()
    {
        using RecordedMetrics metrics = new();
        await PublishAsync("entry", Orders);
        HLCTimestamp oldest = source.ReadClock();
        source.Advance(500);

        source.Of(Orders).Hold();
        source.Of(Orders).Write(Orders + "/a", source.ReadClock());
        source.Of(Orders).Write(Orders + "/b", oldest);
        source.Of(Orders).Write(Orders + "/c", source.ReadClock());
        source.Of(Orders).Release();
        await source.Of(Orders).ReadAsync();
        await WaitUntilAsync(() => Task.FromResult(metrics["watch.delay", "table"] == 1));

        Assert.That(metrics.LastDelayMs, Is.InRange(500, 600));
    }

    /// <summary>The metrics can be turned on after a watch opened, and its close must not leave the count below zero.</summary>
    [Test]
    public async Task TheCountOfOpenWatches_IsKeptWhileTheMetricsAreOff()
    {
        using RecordedMetrics metrics = new(enabled: false);
        await PublishAsync("entry", Orders);
        Assert.That(metrics["watches", "table"], Is.EqualTo(1));

        await subscriber.DisposeAsync();
        Assert.That(metrics["watches", "table"], Is.Zero);
        Assert.That(metrics["watch.closes", "table", "Stopped"], Is.Zero);
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /// <summary>
    /// The sums of the cache metrics from the start of the object, by metric and the values of its tags. A histogram
    /// counts its values.
    /// </summary>
    private sealed class RecordedMetrics : IDisposable
    {
        private const string Prefix = "camus.query_cache.";

        private readonly bool enabled = ServerDiagnostics.Enabled;

        private readonly ConcurrentDictionary<string, long> sums = new();

        private readonly MeterListener listener = new();

        internal RecordedMetrics(bool enabled = true)
        {
            ServerDiagnostics.Enabled = enabled;

            listener.InstrumentPublished = (instrument, self) =>
            {
                if (instrument.Name.StartsWith(Prefix, StringComparison.Ordinal))
                    self.EnableMeasurementEvents(instrument);
            };
            listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Add(instrument, value, tags));
            listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) =>
            {
                LastDelayMs = value;
                Add(instrument, 1, tags);
            });
            listener.Start();
        }

        /// <summary>The last value of the only histogram of the watches.</summary>
        internal double LastDelayMs { get; private set; }

        internal long this[string metric, params string[] tags] => sums.GetValueOrDefault(string.Join('|', [metric, .. tags]));

        private void Add(Instrument instrument, long value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            string key = instrument.Name[Prefix.Length..];

            foreach (KeyValuePair<string, object?> tag in tags)
                key += "|" + tag.Value;

            sums.AddOrUpdate(key, value, (_, sum) => sum + value);
        }

        public void Dispose()
        {
            listener.Dispose();
            ServerDiagnostics.Enabled = enabled;
        }
    }

    /// <summary>Runs a statement that reads the rows of the tables, in the order that the statement runner uses.</summary>
    private async Task<QueryCacheStatus> PublishAsync(string fingerprint, params string[] tables) =>
        await PublishAsync(fingerprint, tables, tables);

    private async Task<QueryCacheStatus> PublishAsync(string fingerprint, string[] tables, params string[] ranges)
    {
        await cache.WatchTablesAsync(Database, tables, CancellationToken.None);
        HLCTimestamp snapshot = source.ReadClock();
        return await PublishAsync(fingerprint, snapshot, Collect(snapshot, [.. tables, Markers], ranges));
    }

    private Task<QueryCacheStatus> PublishAtAsync(string fingerprint, HLCTimestamp snapshot, params string[] tables) =>
        PublishAsync(fingerprint, snapshot, Collect(snapshot, tables, tables));

    private QueryDependencyCollector Collect(HLCTimestamp snapshot, string[] fences, params string[] ranges)
    {
        QueryDependencyCollector collector = new(cache.PublishGate, snapshot, CamusDBOptions.Default);

        foreach (string fence in fences)
            collector.TouchTable(fence);

        foreach (string range in ranges)
            collector.RecordRange(range[..(range.IndexOf('|') + 1)] + "r", range);

        return collector;
    }

    private async Task<QueryCacheStatus> PublishAsync(string fingerprint, HLCTimestamp snapshot, QueryDependencyCollector collector)
    {
        if (collector.Seal(out CacheGenerationToken? token, out QueryDependencySet deps) != QueryCacheBypassReason.None)
            return QueryCacheStatus.Bypass;

        CachedQueryResult result = new("family-of-" + fingerprint, Database, [], fingerprint, snapshot, QueryCacheStatus.Miss);
        return (await cache.TryPublishAsync(result, token!, deps)).Status;
    }

    private async Task<CachedQueryResult?> ReadAsync(string fingerprint) =>
        await cache.TryGetAsync(Database, "family-of-" + fingerprint, fingerprint);

    private async Task<string[]> CachedAsync(params string[] fingerprints)
    {
        List<string> cached = [];

        foreach (string fingerprint in fingerprints)
        {
            if (await ReadAsync(fingerprint) is not null)
                cached.Add(fingerprint);
        }

        return [.. cached];
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(15);

        while (!await condition())
        {
            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), "the condition did not become true");
            await Task.Delay(10);
        }
    }

    /// <summary>A node whose watches and clock the test drives.</summary>
    private sealed class FakeWatchSource : ICacheWatchSource
    {
        private readonly ConcurrentDictionary<string, FakeStream> streams = new();

        private long clock = 1_000;

        internal ConcurrentQueue<string> Requests { get; } = new();

        internal Func<KeyValueWatchScope, KeyValueResponseType> Answer { get; set; } = _ => KeyValueResponseType.Get;

        /// <summary>How far the newest write from before an opening is ahead of the clock.</summary>
        internal long OpenedAhead { get; set; }

        /// <summary>When it is set, an opening waits for it.</summary>
        internal TaskCompletionSource? Gate { get; set; }

        public HLCTimestamp ReadClock() => new(1, Interlocked.Increment(ref clock), 0);

        internal void Advance(long milliseconds) => Interlocked.Add(ref clock, milliseconds);

        public async Task<CacheWatchOpening> OpenAsync(KeyValueWatchScope scope, CancellationToken cancellationToken)
        {
            string keyspace = scope.Kind == KeyValueWatchScopeKind.Range ? scope.StartKey! : scope.Value + "r";
            Requests.Enqueue(keyspace);

            if (Gate is { } gate)
                await gate.Task.WaitAsync(cancellationToken);

            KeyValueResponseType answer = Answer(scope);
            return answer == KeyValueResponseType.Get
                ? new(answer, streams[keyspace] = new FakeStream(scope), new(1, Interlocked.Read(ref clock) + OpenedAhead, 0))
                : new(answer, null);
        }

        internal FakeStream Of(string keyspace) => streams[keyspace];

        internal FakeStream? TryOf(string keyspace) => streams.GetValueOrDefault(keyspace);

        internal async Task WaitForRequestsAsync(int count) =>
            await WaitUntilAsync(() => Task.FromResult(Requests.Count >= count));
    }

    /// <summary>A watch that yields what the test writes.</summary>
    private sealed class FakeStream(KeyValueWatchScope scope) : ICacheWatchStream
    {
        private sealed record Item(KeyValueWatchFrame? Frame, TaskCompletionSource? Mark = null, Exception? Failure = null);

        private readonly Channel<Item> items = Channel.CreateUnbounded<Item>();

        private readonly TaskCompletionSource disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private volatile TaskCompletionSource? hold;

        internal KeyValueWatchScope Scope { get; } = scope;

        internal bool Disposed => disposed.Task.IsCompleted;

        internal void Write(string key, HLCTimestamp commit, KeyValueWatchEventKind kind = KeyValueWatchEventKind.Set)
        {
            if (Scope.Matches(key))
                items.Writer.TryWrite(new(KeyValueWatchFrame.ForEvent(new(key, kind, null, 1, HLCTimestamp.Zero, commit, commit, 1))));
        }

        internal void End(KeyValueWatchFrame? terminal, Exception? failure)
        {
            if (terminal is not null || failure is not null)
                items.Writer.TryWrite(new(terminal, Failure: failure));

            items.Writer.TryComplete();
        }

        internal void Hold() => hold = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal void Release() => hold!.SetResult();

        /// <summary>Waits until the reader applied every frame that was written before the call.</summary>
        internal async Task ReadAsync() => Assert.That(await TryReadAsync(), Is.True, "the watch ended");

        internal async Task<bool> TryReadAsync()
        {
            TaskCompletionSource mark = new(TaskCreationOptions.RunContinuationsAsynchronously);
            return items.Writer.TryWrite(new(null, mark)) && await Task.WhenAny(mark.Task, disposed.Task) == mark.Task;
        }

        public IAsyncEnumerable<KeyValueWatchFrame> ReadFramesAsync() => new Reader(this);

        public ValueTask DisposeAsync()
        {
            items.Writer.TryComplete();
            disposed.TrySetResult();
            return ValueTask.CompletedTask;
        }

        /// <summary>
        /// Yields the items. For a mark it returns a task that stays incomplete until the consumer awaits it. A consumer
        /// that applies its batch when the next frame is not ready did so by then, so the mark is set at that moment.
        /// </summary>
        private sealed class Reader(FakeStream stream) : IAsyncEnumerable<KeyValueWatchFrame>, IAsyncEnumerator<KeyValueWatchFrame>, IValueTaskSource<bool>
        {
            private static readonly KeyValueWatchFrame Nothing = KeyValueWatchFrame.ForProgress(1, HLCTimestamp.Zero);

            private TaskCompletionSource? reached;

            public KeyValueWatchFrame Current { get; private set; } = Nothing;

            public IAsyncEnumerator<KeyValueWatchFrame> GetAsyncEnumerator(CancellationToken cancellationToken = default) => this;

            public ValueTask<bool> MoveNextAsync()
            {
                if (!stream.items.Reader.TryPeek(out Item? next) || next.Mark is null)
                    return NextAsync();

                stream.items.Reader.TryRead(out _);
                Current = Nothing;
                reached = next.Mark;
                return new ValueTask<bool>(this, 0);
            }

            private async ValueTask<bool> NextAsync()
            {
                if (!await stream.items.Reader.WaitToReadAsync())
                    return false;

                if (stream.hold is { } held)
                    await held.Task;

                Current = Nothing;

                // A mark that arrives during the wait stays for the next call.
                if (stream.items.Reader.TryPeek(out Item? next) && next.Mark is not null)
                    return true;

                stream.items.Reader.TryRead(out _);

                if (next!.Failure is { } failure)
                    throw failure;

                Current = next.Frame!;
                return true;
            }

            public ValueTaskSourceStatus GetStatus(short token) => ValueTaskSourceStatus.Pending;

            public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
            {
                reached!.TrySetResult();
                ThreadPool.UnsafeQueueUserWorkItem(_ => continuation(state), null);
            }

            public bool GetResult(short token) => true;

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
