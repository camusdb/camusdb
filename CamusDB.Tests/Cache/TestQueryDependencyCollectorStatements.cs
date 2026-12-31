
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// One <see cref="QueryDependencyCollector"/> sees every table that a statement reads, whichever query of
/// the statement reads it. Each test puts a collector on the transaction and runs a statement with no hint.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryDependencyCollectorStatements : ResultCacheStatementTest
{
    [TestCaseSource(nameof(TwoTableShapes))]
    public async Task EveryTableOfTheStatement_IsTouched(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersViewsAndIndex();

        KvTransaction tx = database.Transactions.BeginReadOnly();
        QueryDependencyCollector collector = new(Cache.PublishGate, tx.ReadTimestamp, database.Options);
        tx.BeginDependencyCapture(collector);

        Read read = await Select(dbname, database, executor, sql, tx: tx);
        Assert.That(read.Rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)), "the collector changes no row");

        foreach (string table in new[] { "orders", "refunds" })
        {
            TableDescriptor descriptor = await database.TableDescriptors[table];
            Assert.That(collector.HasTouched(descriptor.Store), Is.True, table);
            Assert.That(collector.Build().SchemaDeps.Select(dep => dep.TableId), Does.Contain(descriptor.Id), table);
        }

        Assert.That(collector.Seal(out CacheGenerationToken? token, out _), Is.EqualTo(QueryCacheBypassReason.None), collector.UnrecordedRead);
        Assert.That(Cache.PublishGate.CanPublish(token!), Is.True);

        await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES ('r9', 'a')");
        Assert.That(Cache.PublishGate.CanPublish(token!), Is.False, "a write to the second table");
    }

    /// <summary>
    /// A scan that reads several ranges of a table at the same time records every row it reads, also the rows
    /// its filter drops, exactly as a scan with one reader does.
    /// </summary>
    [Test]
    public async Task AScanOfSeveralRanges_RecordsEveryRow()
    {
        const int rows = 2 * RowRangeMarks.RowsPerRange + 100;
        const string sql = "SELECT id FROM readings WHERE num < 20";

        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(
            Options with { MaxQueryParallelism = 4, QueryResultCacheMaxPointDeps = 2 * rows, QueryResultCacheMaxDeps = 4 * rows });

        await Write(dbname, database, executor, "CREATE TABLE readings (id INT64 PRIMARY KEY, num INT64)");
        await Write(dbname, database, executor, $"INSERT INTO readings (id, num) SELECT g, g % 100 FROM generate_series(1, {rows}) g");

        List<IEnumerable<string>> recorded = [];
        long ranges = 0;

        // The first full scan has one reader and learns where to divide the table for the second one.
        for (int scan = 0; scan < 2; scan++)
        {
            long before = executor.QueryExecutorForTests.TableScanner.RangesRead;
            KvTransaction tx = database.Transactions.BeginReadOnly();
            QueryDependencyCollector collector = new(Cache.PublishGate, tx.ReadTimestamp, database.Options);
            tx.BeginDependencyCapture(collector);

            await Select(dbname, database, executor, sql, tx: tx);

            recorded.Add(collector.Build().PointDeps.OrderBy(key => key, StringComparer.Ordinal).ToList());
            Assert.That(collector.Seal(out _, out _), Is.EqualTo(QueryCacheBypassReason.None), collector.UnrecordedRead);
            ranges = executor.QueryExecutorForTests.TableScanner.RangesRead - before;
        }

        Assert.That(ranges, Is.EqualTo(3));
        Assert.That(recorded[0].Count(), Is.EqualTo(rows));
        Assert.That(recorded[1], Is.EqualTo(recorded[0]));
    }

    /// <summary>
    /// The caps count the dependencies of every table together. A scan of the three orders records two key
    /// spaces, three rows and one schema version, and a scan of the one refund records four more.
    /// </summary>
    [TestCase("SELECT o.id, r.id AS r FROM orders o CROSS JOIN refunds r")]
    [TestCase("SELECT id FROM orders UNION ALL SELECT id FROM refunds")]
    [TestCase("SELECT id FROM orders WHERE amount = 9 OR EXISTS (SELECT 1 FROM refunds r WHERE r.order_id > orders.id)")]
    public async Task TheCaps_CountTheWholeStatement(string sql)
    {
        foreach ((int cap, QueryCacheStatus expected) in new[] { (10, QueryCacheStatus.Miss), (9, QueryCacheStatus.EvictedBeforePublish) })
        {
            (string dbname, DatabaseDescriptor database, CommandExecutor executor) =
                await CreateOrders(Options with { QueryResultCacheMaxDeps = cap });

            (string rows, QueryCacheStatus status, QueryDependencyCollector collector) = await Keep(dbname, database, executor, sql);

            Assert.That(status, Is.EqualTo(expected), $"cap {cap}");
            Assert.That(collector.CapExceeded, Is.EqualTo(cap == 9));
            Assert.That(await Kept(database, sql), cap == 9 ? Is.Null : Is.Not.Null);
            Assert.That(rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)));
        }
    }

    /// <summary>
    /// The second table is written after the statement took its snapshot, and before the statement reads the
    /// table for the first time. Its first touch finds the commit, so the rows are not kept.
    /// </summary>
    [Test]
    public async Task AWriteBeforeTheFirstReadOfTheSecondTable_BlocksThePublish()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        KvTransaction tx = database.Transactions.BeginReadOnly();
        QueryDependencyCollector collector = new(Cache.PublishGate, tx.ReadTimestamp, database.Options);
        tx.BeginDependencyCapture(collector);

        bool blockedBefore = true;
        Read read = await Select(dbname, database, executor, "SELECT id FROM orders UNION ALL SELECT id FROM refunds", tx: tx,
            afterFirstRow: async () =>
            {
                blockedBefore = collector.PublishBlocked;
                await Write(dbname, database, executor, "DELETE FROM refunds WHERE id = 'r1'");
            });

        Assert.That(blockedBefore, Is.False);
        Assert.That(collector.PublishBlocked, Is.True);
        Assert.That(read.Rows, Does.Contain("'r1'"), "the snapshot is from before the write");
    }

    /// <summary>A cached statement leaves no collector on its transaction, whether it ends or its reader stops early.</summary>
    [Test]
    public async Task ACachedStatement_TakesItsCollectorOffTheTransaction([Values] bool stopsEarly)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        KvTransaction tx = database.Transactions.BeginReadOnly();
        QueryDependencyCollector? duringTheRun = null;

        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(tx, dbname, "SELECT id FROM orders {cache=c}", null), new CacheMetadataHolder());

        await foreach (QueryResultRow _ in cursor)
        {
            duringTheRun = tx.DependencyCollector;

            if (stopsEarly)
                break;
        }

        Assert.That(duringTheRun, Is.Not.Null);
        Assert.That(tx.DependencyCollector, Is.Null);
        Assert.That(Cache.EntryCount, Is.EqualTo(stopsEarly ? 0 : 1));
    }

    /// <summary>
    /// Two cached statements of one transaction, one inside the other. The reads of the outer one that follow
    /// the start of the inner one record in the collector of the inner one, so only the inner one publishes.
    /// </summary>
    [Test]
    public async Task ACachedStatementInsideAnother_OfOneTransaction_IsTheOnlyOneThatPublishes()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        KvTransaction tx = database.Transactions.BeginReadOnly();
        Read inner = null!;

        Read outer = await Select(dbname, database, executor, "SELECT id FROM orders {cache=first}", tx: tx,
            afterFirstRow: async () => inner = await Select(dbname, database, executor, "SELECT id FROM refunds {cache=second}", tx: tx));

        Assert.That(inner.Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That(outer.Status, Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));
        Assert.That(outer.Reason, Is.EqualTo("in-transaction"));
        Assert.That(outer.Rows, Is.EqualTo(await LiveRows(dbname, database, executor, "SELECT id FROM orders")));
        Assert.That((await Select(dbname, database, executor, "SELECT id FROM orders {cache=first}")).Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That((await Select(dbname, database, executor, "SELECT id FROM refunds {cache=second}")).Status, Is.EqualTo(QueryCacheStatus.Hit));
    }

    /// <summary>
    /// A change of the schema ends between the plan and the first row, so the statement plans again at a new
    /// snapshot. The entry has the rows and the fence of the attempt that gave the rows.
    /// </summary>
    [Test]
    public async Task AStatementThatPlansAgain_PublishesItsLastAttempt()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(Options with { TransactionalDdlEnabled = true });
        const string sql = "SELECT * FROM orders {cache=c}";

        KvTransaction tx = database.Transactions.BeginReadOnly();
        CacheMetadataHolder meta = new();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(tx, dbname, sql, null), meta);

        KvTransaction ddl = await database.Transactions.BeginAsync();
        ddl.MarkSessionOwned();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            ddl, dbname, "ALTER TABLE orders ADD COLUMN note STRING DEFAULT ('x')", null));
        await database.Transactions.CommitAsync(ddl);

        int rows = 0;
        await foreach (QueryResultRow row in cursor)
        {
            Assert.That(row.Row.ContainsKey("note"), Is.True);
            rows++;
        }

        Assert.That(rows, Is.EqualTo(3));
        Assert.That(meta.Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That(tx.DependencyCollector, Is.Null);

        Read second = await Select(dbname, database, executor, sql);
        Assert.That(second.Status, Is.EqualTo(QueryCacheStatus.Hit));
        Assert.That(second.Rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)));
    }

    /// <summary>
    /// A covering index scan reads no row, and the delete removes the index entry too. A strict entry finds the
    /// delete of another node only through the keys of the rows that it returned.
    /// </summary>
    [TestCase("SELECT order_id FROM refunds {cache=c, strict} WHERE order_id = 'b'")]
    [TestCase("SELECT order_id FROM refunds {cache=c, strict} WHERE order_id >= 'a'")]
    [TestCase("SELECT order_id FROM refunds {cache=c, strict} ORDER BY order_id")]
    [TestCase("SELECT MAX(order_id) AS m FROM refunds {cache=c, strict} WHERE order_id >= 'a'")]
    [TestCase("SELECT id FROM refunds {cache=c, strict} WHERE id = 'r1'")]
    [TestCase("SELECT id FROM refunds {cache=c, strict} WHERE id >= 'r1'")]
    [TestCase("SELECT id FROM refunds {cache=c, strict} ORDER BY id")]
    public async Task ADeleteOfAnotherNode_MakesAStrictEntryOfACoveringScanStale(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersViewsAndIndex(Options);
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);

        Read plan = await Select(dbname, database, executor, "EXPLAIN " + sql.Replace("{cache=c, strict}", ""));
        Assert.That(plan.Rows, Does.Contain("index-only=true"), "the case is about a scan that reads no row");

        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(dbname, otherDatabase, other, "DELETE FROM refunds WHERE id = 'r1'");

        Read after = await Select(dbname, database, executor, sql);
        Assert.That(after.Rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)));
        Assert.That(after.Status, Is.EqualTo(QueryCacheStatus.StaleRevalidated));
    }

    /// <summary>An entry that is not strict depends on the index alone, so a change outside the index keeps it.</summary>
    [Test]
    public async Task AnUpdateOutsideTheIndex_KeepsAPlainEntryOfACoveringScan()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        await Ddl(dbname, database, executor, "CREATE INDEX orders_amount ON orders (amount)");
        await Ddl(dbname, database, executor, "ALTER TABLE orders ADD COLUMN note STRING");
        const string sql = "SELECT amount FROM orders {cache=c} WHERE amount >= 2";

        await Select(dbname, database, executor, sql);
        await Write(dbname, database, executor, "UPDATE orders SET note = 'x' WHERE id = 'b'");
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(dbname, database, executor, "DELETE FROM orders WHERE id = 'b'");
        Read after = await Select(dbname, database, executor, sql);
        Assert.That(after.Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That(after.Rows, Is.EqualTo("amount=3"));
    }

    /// <summary>
    /// The statement finds its row through an index and then reads the row, so its entry depends on the index and on
    /// the key of that row. A change outside the index evicts it when it is on that row, and not on another one.
    /// </summary>
    [Test]
    public async Task ARowThatAnIndexFinds_IsADependencyOfAPlainEntry()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        await Ddl(dbname, database, executor, "CREATE INDEX orders_amount ON orders (amount)");
        await Ddl(dbname, database, executor, "ALTER TABLE orders ADD COLUMN note STRING");
        await Write(dbname, database, executor, "UPDATE orders SET note = 'old' WHERE id = 'b'");
        const string sql = "SELECT id, note FROM orders {cache=c} WHERE amount = 2";

        Read plan = await Select(dbname, database, executor, "EXPLAIN " + sql.Replace("{cache=c}", ""));
        Assert.That(plan.Rows, Does.Contain("orders_amount").And.Not.Contain("index-only=true"), "the case is about a scan that reads the row too");

        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(new Read("id='b'/note='old'", QueryCacheStatus.Miss, null)));

        await Write(dbname, database, executor, "UPDATE orders SET note = 'x' WHERE id = 'c'");
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit), "a write to another row");

        await Write(dbname, database, executor, "UPDATE orders SET note = 'new' WHERE id = 'b'");
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(new Read("id='b'/note='new'", QueryCacheStatus.Miss, null)), "a write to the row");

        await Write(dbname, database, executor, "UPDATE orders SET amount = 2 WHERE id = 'c'");
        Read after = await Select(dbname, database, executor, sql);
        Assert.That(after.Status, Is.EqualTo(QueryCacheStatus.Miss), "a write that puts another row in the range of the index");
        Assert.That(after.Rows, Is.EqualTo("id='b'/note='new',id='c'/note='x'"));
    }
}
