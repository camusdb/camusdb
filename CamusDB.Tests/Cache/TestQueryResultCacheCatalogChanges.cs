/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Tests.Cache;

/// <summary>
/// A cached result beside DDL. An index that is dropped receives no writes, so an entry that rests on it would never
/// be evicted. The version of the table does not change with its indexes, and only the check of the entry can find
/// the drop.
/// </summary>
[TestFixture]
// Serial: boots an embedded Kahuna node per test.
[NonParallelizable]
public sealed class TestQueryResultCacheCatalogChanges : ResultCacheStatementTest
{
    private const string CountOfZ = "SELECT COUNT(*) AS total FROM refunds {{cache=r{0}}} WHERE order_id = 'z'";

    [Test]
    public async Task AnIndexThatIsDroppedBeforeTheEndOfTheMiss_LeavesNoEntry([Values] bool strict, [Values] bool unique)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        string sql = string.Format(CountOfZ, strict ? ", strict" : "");
        await Ddl(dbname, database, executor, $"CREATE {(unique ? "UNIQUE " : "")}INDEX refunds_order ON refunds (order_id)");

        Read miss = await Select(dbname, database, executor, sql,
            afterFirstRow: () => Ddl(dbname, database, executor, "DROP INDEX refunds_order ON refunds"));
        Assert.That(miss.Rows, Is.EqualTo("total=0"));

        await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES ('r2', 'z')");

        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("total=1"));
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(new Read("total=1", QueryCacheStatus.Hit, null)));
    }

    /// <summary>A document index is not among the ordered indexes of its table, and the check of a hit must know it too.</summary>
    [Test]
    public async Task AnEntryOfADocumentIndex_IsServedUntilTheIndexIsDropped([Values] bool strict)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        await Write(dbname, database, executor, "CREATE TABLE notes (id STRING NOT NULL PRIMARY KEY, doc JSONB)");
        await Ddl(dbname, database, executor, "CREATE INDEX notes_doc ON notes USING GIN (doc)");
        string sql = $"SELECT COUNT(*) AS total FROM notes {{cache=n{(strict ? ", strict" : "")}}} WHERE doc @> '{{\"a\":1}}'";

        await Select(dbname, database, executor, sql);
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(new Read("total=0", QueryCacheStatus.Hit, null)));

        await Write(dbname, database, executor, "EVICT CACHE ALL");
        await Select(dbname, database, executor, sql, afterFirstRow: () => Ddl(dbname, database, executor, "DROP INDEX notes_doc ON notes"));
        await Write(dbname, database, executor, "INSERT INTO notes (id, doc) VALUES ('n1', '{\"a\":1}')");

        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("total=1"));
    }

    /// <summary>
    /// The statement runs before the change ends and publishes after it, so the eviction of the change does not find the
    /// entry. The next statement must see the relation as it is now.
    /// </summary>
    [Test]
    public async Task AChangeOfTheTableBeforeTheEndOfTheMiss_IsSeenByTheNextStatement(
        [Values("TRUNCATE TABLE refunds", "ALTER TABLE refunds REWRITE STORAGE", "ALTER TABLE refunds ADD COLUMN note STRING DEFAULT ('new')",
            "ALTER TABLE refunds RENAME COLUMN order_id TO reference", "DROP TABLE refunds")] string change,
        [Values] bool strict)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        string sql = $"SELECT * FROM refunds {{cache=r{(strict ? ", strict" : "")}}}";

        await Select(dbname, database, executor, sql, afterFirstRow: () => Ddl(dbname, database, executor, change));

        if (change.StartsWith("DROP"))
        {
            await Ddl(dbname, database, executor, "CREATE TABLE refunds (id STRING NOT NULL PRIMARY KEY, order_id STRING)");
            await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES ('n1', 'n')");
        }

        string live = await LiveRows(dbname, database, executor, sql);
        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo(live));

        await Write(dbname, database, executor, $"INSERT INTO refunds (id, {(change.Contains("RENAME") ? "reference" : "order_id")}) VALUES ('n2', 'n')");
        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)).And.Not.EqualTo(live));
    }

    /// <summary>
    /// Warm hits while another statement adds tables. The check of a hit must not walk the catalog, which changes in
    /// place. The writer here changes the catalog as the applier of a schema change does: under the schema semaphore.
    /// It only adds, in a dictionary with room for every addition, so a lookup of one table by its name is safe.
    /// </summary>
    [Test]
    public async Task AHit_DoesNotWalkTheCatalogWhileItGrows([Values] bool strict)
    {
        const int additions = 50_000;

        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        string sql = $"SELECT o.id FROM orders o {{cache=j, ttl=10m{(strict ? ", strict" : "")}}} JOIN refunds r ON r.order_id = o.id";
        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("id='b'"));

        using CancellationTokenSource done = new();
        Dictionary<string, TableSchema> tables = database.Schema.Tables;
        TableSchema unrelated = tables["orders"];
        tables.EnsureCapacity(additions + tables.Count);
        int added = 0;

        Task changes = Task.Run(async () =>
        {
            while (added < additions && !done.IsCancellationRequested)
            {
                await database.Schema.Semaphore.WaitAsync();
                tables.Add("unrelated" + added++, unrelated);
                database.Schema.Semaphore.Release();
            }
        });

        List<QueryCacheStatus> outcomes = [];

        try
        {
            while (!changes.IsCompleted && outcomes.Count < 3_000)
                outcomes.Add((await Select(dbname, database, executor, sql)).Status);
        }
        finally
        {
            done.Cancel();
            await changes;

            while (added > 0)
                tables.Remove("unrelated" + --added);
        }

        Assert.That(outcomes, Has.Count.GreaterThan(10));
        Assert.That(outcomes.Distinct(), Is.EqualTo(new[] { QueryCacheStatus.Hit }));
    }

    /// <summary>
    /// The states of an index as a drop takes them. A node that sees an index in one of the later states cannot know
    /// that every other node still writes to it.
    /// </summary>
    [Test]
    public async Task OnlyAReadableIndexOfAnOpenedTable_KeepsAnEntryCurrent()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        await Ddl(dbname, database, executor, "CREATE INDEX orders_amount ON orders (amount)");
        TableDescriptor orders = await executor.OpenTable(new OpenTableTicket(dbname, "orders"));
        TableDescriptor refunds = await executor.OpenTable(new OpenTableTicket(dbname, "refunds"));
        TableIndexSchema index = orders.AllIndexes["orders_amount"];

        QueryDependencySet Deps(string range) => new([range], [], [(orders.Id, orders.Schema.Version, orders.Schema.ContentsGeneration)]);
        QueryDependencySet onIndex = Deps(orders.Store.IndexKeySpace(index.KvId));

        Assert.That(CatalogDependencyCheck.IsCurrent(onIndex, [refunds, orders]), Is.True);
        Assert.That(CatalogDependencyCheck.IsCurrent(onIndex, [refunds]), Is.False, "the table is not open");
        Assert.That(CatalogDependencyCheck.IsCurrent(Deps(refunds.Store.RowKeySpace), [orders]), Is.False, "the table of a range is not open");
        Assert.That(CatalogDependencyCheck.IsCurrent(Deps(orders.Store.LargeValueKeySpace), [orders]), Is.True);
        Assert.That(CatalogDependencyCheck.IsCurrent(Deps(orders.Store.IndexKeySpace(index.KvId + "0")), [orders]), Is.False, "another index id");

        foreach (SchemaElementState state in Enum.GetValues<SchemaElementState>())
        {
            orders.MutateIndexes(indexes => indexes[index.Name] = new(index.Name, index.Columns, index.Type, state, index.Id));
            Assert.That(CatalogDependencyCheck.IsCurrent(onIndex, [orders]), Is.EqualTo(state == SchemaElementState.Public), state.ToString());
        }
    }
}
