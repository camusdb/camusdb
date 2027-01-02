/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging.Abstractions;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Cache.Cluster;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Two engines in cluster mode over one store, each with its own result cache. The second engine is another node for
/// the first one: only the watches of the store can tell the first cache about its writes. The TTL is far above the
/// limit of the tests, so an entry that goes away was evicted.
/// </summary>
[TestFixture]
// Serial: boots an embedded Kahuna node per test, and one test reads a metric of the process.
[NonParallelizable]
public sealed class TestQueryResultCacheSharedStore : ResultCacheStatementTest
{
    protected override bool IsClusterMode => true;

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { QueryResultCacheDefaultTtlMs = 600_000 };

    [TestCaseSource(nameof(TwoTableShapes))]
    public async Task AWriteOfAnotherNode_EvictsTheEntry(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersViewsAndIndex();
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        string hinted = Hinted(sql);

        foreach (string write in (string[])["DELETE FROM orders WHERE id = 'b'", "INSERT INTO orders (id, amount) VALUES ('b', 2)", "DELETE FROM refunds WHERE id = 'r1'"])
        {
            await UntilAsync(async () => (await Select(dbname, database, executor, hinted)).Status == QueryCacheStatus.Hit, "no hit before " + write);

            await Write(dbname, otherDatabase, other, write);

            string expected = await LiveRows(dbname, database, executor, sql);
            await UntilAsync(async () => (await Select(dbname, database, executor, hinted)).Rows == expected, "old rows after " + write);
        }
    }

    [Test]
    public async Task ADdlStatementOfAnotherNode_IsSeen()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        const string sql = "SELECT * FROM orders {cache=c} WHERE id = 'a'";
        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("amount=1/id='a'"));

        await Ddl(dbname, otherDatabase, other, "ALTER TABLE orders ADD COLUMN note STRING DEFAULT ('new')");
        await UntilAsync(async () => (await Select(dbname, database, executor, sql)).Rows == "amount=1/id='a'/note='new'", "the old columns stay");
    }

    /// <summary>
    /// No write goes to a dropped index, so the watch reports nothing that matches the entry. The table is empty: with
    /// a key in the index, the removal of its key space would evict the entry some time later.
    /// </summary>
    [Test]
    public async Task AnIndexThatAnotherNodeDropped_LeavesNoEntry([Values] bool strict)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        await Write(dbname, database, executor, "DELETE FROM refunds WHERE id = 'r1'");
        await Ddl(dbname, database, executor, "CREATE UNIQUE INDEX refunds_order ON refunds (order_id)");
        string sql = $"SELECT COUNT(*) AS total FROM refunds {{cache=r{(strict ? ", strict" : "")}}} WHERE order_id = 'z'";
        await UntilAsync(async () => (await Select(dbname, database, executor, sql)).Status == QueryCacheStatus.Hit, "no hit");

        await Ddl(dbname, otherDatabase, other, "DROP INDEX refunds_order ON refunds");
        await Write(dbname, otherDatabase, other, "INSERT INTO refunds (id, order_id) VALUES ('r2', 'z')");

        await UntilAsync(async () => (await LiveRows(dbname, database, executor, sql)) == "total=1", "the write does not arrive");
        await UntilAsync(async () => (await Select(dbname, database, executor, sql)).Rows == "total=1", "the old count stays");
    }

    /// <summary>
    /// The statement reads more rows than the entry can name. The second entry covers the whole table, so its eviction
    /// shows that the watch reported the write.
    /// </summary>
    [Test]
    public async Task AWriteOfAnotherNodeToARowPastTheLimit_EvictsTheEntry()
    {
        CamusDBOptions options = Options with { QueryResultCacheMaxPointDeps = 1 };
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(options);
        CommandExecutor other = CreateCommandExecutor(options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        const string some = "SELECT id, amount FROM orders {cache=some} WHERE id IN ('a', 'b', 'c') ORDER BY id";
        const string all = "SELECT * FROM orders {cache=all}";

        await UntilAsync(async () => (await Select(dbname, database, executor, some)).Status == QueryCacheStatus.Hit, "no hit");
        await UntilAsync(async () => (await Select(dbname, database, executor, all)).Status == QueryCacheStatus.Hit, "no hit");

        await Write(dbname, otherDatabase, other, "UPDATE orders SET amount = 99 WHERE id = 'b'");
        await UntilAsync(async () => (await Select(dbname, database, executor, all)).Rows.Contains("99"), "the write does not arrive");

        Assert.That((await Select(dbname, database, executor, some)).Rows, Is.EqualTo("amount=1/id='a',amount=99/id='b',amount=3/id='c'"));
    }

    /// <summary>
    /// The watch is refused at the first miss, so the entry says that it does not see every write. The hits of the entry
    /// ask again. The watch that opens evicts it, and the entry after it sees every write.
    /// </summary>
    [Test]
    public async Task AHitOnAnEntryWithNoWatch_AsksForTheWatchAgain()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        RefusingSource source = new(new KahunaCacheWatchSource(TestNode!));
        await using WatchEvictionSubscriber watches = new(Cache, source, Options, NullLogger.Instance);
        Cache.JoinCluster(watches);
        const string sql = "SELECT id FROM orders {cache=c}";

        async Task<bool> SeesEveryWrite()
        {
            await Select(dbname, database, executor, sql);
            return Cache.GetFirstFingerprintByCacheName(database.Id, "c") is { } fingerprint
                && (await Cache.TryGetAsync(database.Id, "c", fingerprint)) is { SeesEveryWrite: true };
        }

        Assert.That(await SeesEveryWrite(), Is.False);
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        source.Refuses = false;
        await UntilAsync(SeesEveryWrite, "no hit opened the watch");
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));
    }

    /// <summary>The time of the opening is the one that Kahuna measured after the registration.</summary>
    [Test]
    public async Task AnOpenedWatch_SaysWhichWritesItDoesNotReport()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        KahunaCacheWatchSource source = new(TestNode!);
        await Write(dbname, database, executor, "INSERT INTO orders (id, amount) VALUES ('x1', 1)");
        HLCTimestamp before = source.ReadClock();

        CacheWatchOpening opening = await source.OpenAsync(
            KeyValueWatchScope.ForPrefix((await database.TableDescriptors["orders"]).Store.RowKeySpace), CancellationToken.None);

        Assert.That(opening.Answer, Is.EqualTo(KeyValueResponseType.Get));
        await using ICacheWatchStream watch = opening.Watch!;
        Assert.That(opening.OpenedAt, Is.GreaterThan(before));
    }

    /// <summary>Answers as a node that hosts no replica of the partition until the test says otherwise.</summary>
    private sealed class RefusingSource(ICacheWatchSource node) : ICacheWatchSource
    {
        internal volatile bool Refuses = true;

        public Task<CacheWatchOpening> OpenAsync(KeyValueWatchScope scope, CancellationToken cancellationToken) =>
            Refuses ? Task.FromResult(new CacheWatchOpening(KeyValueResponseType.DoesNotExist, null)) : node.OpenAsync(scope, cancellationToken);

        public HLCTimestamp ReadClock() => node.ReadClock();
    }

    [Test]
    public async Task EvictCache_ReachesTheOtherNode()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        QueryResultCache cache = Cache;
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        await Select(dbname, database, executor, "SELECT id FROM orders {cache=one}");
        await Select(dbname, database, executor, "SELECT id FROM orders {cache=two}");
        Assert.That(cache.EntryCount, Is.EqualTo(2));

        await Write(dbname, otherDatabase, other, "EVICT CACHE 'one'");
        await UntilAsync(() => Task.FromResult(cache.EntryCount == 1), "the marker does not arrive");
        Assert.That((await Select(dbname, database, executor, "SELECT id FROM orders {cache=two}")).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(dbname, otherDatabase, other, "EVICT CACHE ALL");
        await UntilAsync(() => Task.FromResult(cache.EntryCount == 0), "the marker does not arrive");
    }

    [Test]
    public async Task TheDisposalOfAnEngine_ClosesItsWatchesInTheStore()
    {
        long active = 0;
        using MeterListener listener = new();
        listener.InstrumentPublished = (instrument, self) =>
        {
            if (instrument.Name == "kahuna.kv.watch.active")
                self.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => Interlocked.Add(ref active, value));
        listener.Start();

        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        Assert.That(Interlocked.Read(ref active), Is.Zero, "a node that caches nothing watches nothing");

        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        await Select(dbname, otherDatabase, other, "SELECT o.id FROM orders o {cache=c} JOIN refunds r ON r.order_id = o.id");
        Assert.That(Interlocked.Read(ref active), Is.EqualTo(3), "two tables and the markers");

        await other.DisposeAsync();
        Assert.That(Interlocked.Read(ref active), Is.Zero);
    }

    private static async Task UntilAsync(Func<Task<bool>> condition, string what)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(15);

        while (!await condition())
        {
            Assert.That(DateTime.UtcNow, Is.LessThan(deadline), what);
            await Task.Delay(5);
        }
    }
}
