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

using CamusDB.Core;
using CamusDB.Core.Cache;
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
