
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
using CamusDB.Core.Transactions;
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// One <see cref="QueryDependencyCollector"/> sees every table that a statement reads, whichever query of
/// the statement reads it. Each test puts a collector on the transaction and runs a statement with no hint,
/// so that a shape that the result cache does not serve is covered too.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryDependencyCollectorStatements : ResultCacheStatementTest
{
    /// <summary>A statement that reads <c>orders</c> and <c>refunds</c>, by the part of it that reads the second table.</summary>
    private static readonly TestCaseData[] Shapes = new (string Name, string Sql)[]
    {
        ("join", "SELECT o.id, r.id AS r FROM orders o JOIN refunds r ON r.order_id = o.id"),
        ("left join", "SELECT o.id, r.id AS r FROM orders o LEFT JOIN refunds r ON r.order_id = o.id"),
        ("cross join", "SELECT o.id, r.id AS r FROM orders o CROSS JOIN refunds r"),
        ("join with an index probe", "SELECT o.id, r.id AS r FROM orders o JOIN refunds r @{FORCE_INDEX=refunds_order} ON r.order_id = o.id"),
        ("join with an IN list on a key", "SELECT o.id, r.id AS r FROM orders o JOIN refunds r ON r.order_id = o.id WHERE r.id IN ('r1', 'r2')"),
        ("join with an IN list on an index", "SELECT o.id, r.id AS r FROM orders o JOIN refunds r @{FORCE_INDEX=refunds_order} ON r.order_id = o.id WHERE r.order_id IN ('a', 'b')"),
        ("join with a range on an index", "SELECT o.id, r.id AS r FROM orders o CROSS JOIN refunds r @{FORCE_INDEX=refunds_order} WHERE r.order_id >= 'a'"),
        ("join on the primary key", "SELECT r.id AS r, o.amount FROM refunds r JOIN orders o ON o.id = r.order_id WHERE r.id = 'r1'"),
        ("derived table", "SELECT d.order_id FROM (SELECT order_id FROM refunds) AS d JOIN orders o ON o.id = d.order_id"),
        ("derived table that keeps its rows", "SELECT d.order_id FROM (SELECT DISTINCT order_id FROM refunds LIMIT 5) AS d JOIN orders o ON o.id = d.order_id"),
        ("view", "SELECT v.order_id FROM refunded v JOIN orders o ON o.id = v.order_id"),
        ("CTE", "WITH c AS (SELECT order_id FROM refunds) SELECT o.id FROM orders o JOIN c ON c.order_id = o.id"),
        ("CTE that is read two times", "WITH c AS (SELECT order_id FROM refunds) SELECT o.id FROM orders o JOIN c ON c.order_id = o.id JOIN c AS d ON d.order_id = o.id"),
        ("recursive CTE", "WITH RECURSIVE c (id) AS (SELECT id FROM orders WHERE id = 'b' UNION ALL SELECT r.id FROM refunds r JOIN c ON r.order_id = c.id) SELECT id FROM c"),
        ("LATERAL", "SELECT o.id, l.id AS r FROM orders o, LATERAL (SELECT r.id FROM refunds r WHERE r.order_id = o.id LIMIT 1) AS l"),
        ("UNION ALL", "SELECT id FROM orders UNION ALL SELECT order_id FROM refunds"),
        ("UNION", "SELECT id FROM orders UNION SELECT order_id FROM refunds"),
        ("INTERSECT", "SELECT id FROM orders INTERSECT SELECT order_id FROM refunds"),
        ("EXCEPT", "SELECT id FROM orders EXCEPT SELECT order_id FROM refunds"),
        ("scalar subquery", "SELECT id FROM orders WHERE id = (SELECT MAX(order_id) FROM refunds)"),
        ("scalar subquery in the select list", "SELECT id, (SELECT COUNT(*) FROM refunds) AS n FROM orders"),
        ("scalar subquery in HAVING", "SELECT id, COUNT(*) AS n FROM orders GROUP BY id HAVING COUNT(*) = (SELECT COUNT(*) FROM refunds)"),
        ("IN", "SELECT id FROM orders WHERE id IN (SELECT order_id FROM refunds)"),
        ("NOT IN", "SELECT id FROM orders WHERE id NOT IN (SELECT order_id FROM refunds)"),
        ("IN under OR", "SELECT id FROM orders WHERE amount = 1 OR id IN (SELECT order_id FROM refunds)"),
        ("EXISTS", "SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = orders.id)"),
        ("NOT EXISTS", "SELECT id FROM orders WHERE NOT EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = orders.id)"),
        ("EXISTS under OR, with an index seek", "SELECT id FROM orders WHERE amount = 9 OR EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = orders.id)"),
        ("EXISTS under OR, with a table scan", "SELECT id FROM orders WHERE amount = 9 OR EXISTS (SELECT 1 FROM refunds r WHERE r.order_id > orders.id)"),
        ("EXISTS with no equality", "SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM refunds r WHERE r.order_id > orders.id)"),
        ("NOT EXISTS in the select list", "SELECT id, NOT EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = orders.id) AS e FROM orders"),
        ("ANY", "SELECT id FROM orders WHERE id = ANY (SELECT order_id FROM refunds)"),
        ("ALL", "SELECT id FROM orders WHERE id >= ALL (SELECT order_id FROM refunds)"),
        ("correlated scalar subquery", "SELECT id, (SELECT COUNT(*) FROM refunds r WHERE r.order_id = orders.id) AS n FROM orders"),
        ("correlated scalar subquery in WHERE", "SELECT id FROM orders WHERE amount > (SELECT COUNT(*) FROM refunds r WHERE r.order_id = orders.id)"),
        ("correlated EXISTS of a grouped query", "SELECT id FROM orders WHERE amount = 9 OR EXISTS (SELECT r.order_id FROM refunds r WHERE r.order_id = orders.id GROUP BY r.order_id HAVING COUNT(*) = 1)"),
        ("subquery in a subquery", "SELECT id FROM orders WHERE id = (SELECT MAX(d.order_id) FROM (SELECT order_id FROM refunds) AS d)"),
        ("window over a derived table", "SELECT d.order_id, ROW_NUMBER() OVER (ORDER BY d.order_id) AS n FROM (SELECT order_id FROM refunds UNION ALL SELECT id FROM orders) AS d"),
        ("aggregate of a join", "SELECT o.id, COUNT(*) AS n FROM orders o JOIN refunds r ON r.order_id = o.id GROUP BY o.id ORDER BY n DESC LIMIT 1"),
        ("join with a function in FROM", "SELECT o.id, r.id AS r, s AS n FROM orders o JOIN refunds r ON r.order_id = o.id JOIN generate_series(1, 2) AS s ON s = o.amount"),
    }.Select(shape => new TestCaseData(shape.Sql).SetArgDisplayNames(shape.Name)).ToArray();

    private async Task<(string DbName, DatabaseDescriptor Database, CommandExecutor Executor)> CreateOrdersViewAndIndex(CamusDBOptions options)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(options);
        await Ddl(dbname, database, executor, "CREATE INDEX refunds_order ON refunds (order_id)");
        await Ddl(dbname, database, executor, "CREATE VIEW refunded AS SELECT order_id FROM refunds");

        return (dbname, database, executor);
    }

    [TestCaseSource(nameof(Shapes))]
    public async Task EveryTableOfTheStatement_IsTouched(string sql)
    {
        // The rows of a scan are decoded by several tasks, as on a server with this setting.
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateOrdersViewAndIndex(Options with { MaxQueryParallelism = 4 });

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
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersViewAndIndex(Options);
        CommandExecutor other = BuildCommandExecutor(Options);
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
}
