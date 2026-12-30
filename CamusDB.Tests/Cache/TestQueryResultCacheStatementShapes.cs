/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The result cache serves a <c>SELECT</c> of any shape. Each shape reads two tables, and each test checks both of them:
/// a write to the second table must remove the entry as a write to the first one does.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCacheStatementShapes : ResultCacheStatementTest
{
    private static readonly Read Hit = new("", QueryCacheStatus.Hit, null);

    private static readonly Read Miss = new("", QueryCacheStatus.Miss, null);

    /// <summary>
    /// Writes the hint after the first table of the text. That table is in the outer query, in a subquery, in a
    /// <c>WITH</c> query or in a branch of a set operation, so the shapes also cover the places of a hint.
    /// </summary>
    private static string Hinted(string sql, string hint = "{cache=c}")
    {
        string hinted = new Regex(@"FROM (orders|refunds|refunded|refunded_again)\b( [a-z]\b)?").Replace(sql, $"$0 {hint}", 1);
        Assert.That(hinted, Is.Not.EqualTo(sql));
        return hinted;
    }

    private static async Task<(string Rows, string Columns)> SelectWithColumns(
        string dbname, DatabaseDescriptor database, CommandExecutor executor, string sql, QueryCacheStatus expected)
    {
        CacheMetadataHolder meta = new();
        QuerySchemaHolder columns = new();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(database.Transactions.BeginReadOnly(), dbname, sql, null), meta, columns);

        // A client that reads rows by position needs the columns before the first row.
        string before = string.Join(",", columns.Schema.Select(column => $"{column.Name} {column.Type} {column.RowKey}"));
        List<QueryResultRow> rows = await cursor.ToListAsync();

        Assert.That(meta.Status, Is.EqualTo(expected), sql);
        Assert.That(meta.CacheName, Is.EqualTo("c"));
        Assert.That(before, Is.Not.Empty);

        return (string.Join(",", rows.Select(Render)), before);
    }

    [TestCaseSource(nameof(TwoTableShapes))]
    public async Task AnEntry_IsServedUntilOneOfItsTablesChanges(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersViewsAndIndex();
        string hinted = Hinted(sql);

        (string Rows, string Columns) first = await SelectWithColumns(dbname, database, executor, hinted, QueryCacheStatus.Miss);
        Assert.That(first.Rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)).And.Not.Empty);
        Assert.That(await SelectWithColumns(dbname, database, executor, hinted, QueryCacheStatus.Hit), Is.EqualTo(first));

        KvTransaction rolledBack = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(rolledBack, dbname, "DELETE FROM refunds WHERE id = 'r1'", null));
        await database.Transactions.RollbackAsync(rolledBack);
        Assert.That(await SelectWithColumns(dbname, database, executor, hinted, QueryCacheStatus.Hit), Is.EqualTo(first), "after a rollback");

        await Write(dbname, database, executor, "DELETE FROM orders WHERE id = 'b'");
        Assert.That(
            await Select(dbname, database, executor, hinted),
            Is.EqualTo(Miss with { Rows = await LiveRows(dbname, database, executor, sql) }), "after a write to orders");

        await Write(dbname, database, executor, "INSERT INTO orders (id, amount) VALUES ('b', 2)");
        string again = (await Select(dbname, database, executor, hinted)).Rows;
        Assert.That(await Select(dbname, database, executor, hinted), Is.EqualTo(Hit with { Rows = again }));

        await Write(dbname, database, executor, "DELETE FROM refunds WHERE id = 'r1'");
        string expected = await LiveRows(dbname, database, executor, sql);
        Assert.That(expected, Is.Not.EqualTo(again), "the delete must change the answer");
        Assert.That(await Select(dbname, database, executor, hinted), Is.EqualTo(Miss with { Rows = expected }), "after a write to refunds");
        Assert.That(await Select(dbname, database, executor, hinted), Is.EqualTo(Hit with { Rows = expected }));
    }

    [TestCaseSource(nameof(TwoTableShapes))]
    public async Task AWriteDuringTheRun_KeepsTheRowsOutOfTheCache(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersViewsAndIndex();
        string hinted = Hinted(sql);

        foreach (string write in (string[])["INSERT INTO orders (id, amount) VALUES ('d', 1)", "INSERT INTO refunds (id, order_id) VALUES ('r2', 'a')"])
        {
            string before = await LiveRows(dbname, database, executor, sql);
            Read during = await Select(dbname, database, executor, hinted, afterFirstRow: () => Write(dbname, database, executor, write));

            Assert.That(during, Is.EqualTo(new Read(before, QueryCacheStatus.EvictedBeforePublish, "in-flight-write")), write);
            Assert.That(Cache.EntryCount, Is.Zero);
        }

        Assert.That(
            await Select(dbname, database, executor, hinted),
            Is.EqualTo(Miss with { Rows = await LiveRows(dbname, database, executor, sql) }));
    }

    /// <summary>
    /// A strict entry is compared with the store before it is served, so it finds a write that this node was not told
    /// about, and also a row that is gone. Each write here changes the answer: an entry can stay valid after a write to
    /// a row that the statement did not read.
    /// </summary>
    [TestCaseSource(nameof(TwoTableShapes))]
    public async Task AWriteOfAnotherNode_MakesAStrictEntryStale(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersViewsAndIndex();
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        string hinted = Hinted(sql, "{cache=c, strict}");

        Assert.That((await Select(dbname, database, executor, hinted)).Status, Is.EqualTo(QueryCacheStatus.Miss));

        foreach (string write in (string[])["DELETE FROM orders WHERE id = 'b'", "INSERT INTO orders (id, amount) VALUES ('b', 2)", "DELETE FROM refunds WHERE id = 'r1'"])
        {
            Assert.That((await Select(dbname, database, executor, hinted)).Status, Is.EqualTo(QueryCacheStatus.Hit), "before " + write);

            await Write(dbname, otherDatabase, other, write);

            Read after = await Select(dbname, database, executor, hinted);
            Assert.That(after.Rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)), write);
            Assert.That(after.Status, Is.EqualTo(QueryCacheStatus.StaleRevalidated), write);
        }
    }

    [TestCaseSource(nameof(TwoTableShapes))]
    public async Task AResultAboveTheRowCap_IsReturnedAndNotStored(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateOrdersViewsAndIndex(Options with { QueryResultCacheMaxEntryRows = 0 });

        Assert.That(
            await Select(dbname, database, executor, Hinted(sql)),
            Is.EqualTo(new Read(await LiveRows(dbname, database, executor, sql), QueryCacheStatus.EvictedBeforePublish, "oversized-result")));
        Assert.That(Cache.EntryCount, Is.Zero);
    }

    /// <summary>A refresh gives the view new contents under the same id and schema version.</summary>
    [Test]
    public async Task AJoinWithAMaterializedView_IsServedUntilTheViewIsRefreshed()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        await Ddl(dbname, database, executor, "CREATE MATERIALIZED VIEW totals AS SELECT order_id, COUNT(*) AS n FROM refunds GROUP BY order_id");
        const string sql = "SELECT o.id, t.n FROM orders o {cache=c} JOIN totals t ON t.order_id = o.id";

        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(Miss with { Rows = "id='b'/n=1" }));

        await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES ('r2', 'b')");
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(Hit with { Rows = "id='b'/n=1" }), "the stored rows of the view did not change");

        await Write(dbname, database, executor, "REFRESH MATERIALIZED VIEW totals");
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(Miss with { Rows = "id='b'/n=2" }));
    }

    /// <summary>A new body of a function changes the rows and writes no table.</summary>
    [Test]
    public async Task AJoinThatCallsAnInlineFunction_IsServedUntilTheFunctionChanges()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(Options with { InlineFunctionsEnabled = true });
        const string sql = "SELECT o.id, scaled(o.amount) AS x FROM orders o {cache=c} JOIN refunds r ON r.order_id = o.id";

        await Ddl(dbname, database, executor, "CREATE FUNCTION scaled(x INT64) RETURNS INT64 LANGUAGE csharp AS $$ return x * 10; $$");
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(Miss with { Rows = "id='b'/x=20" }));
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(Hit with { Rows = "id='b'/x=20" }));

        await Ddl(dbname, database, executor, "CREATE OR REPLACE FUNCTION scaled(x INT64) RETURNS INT64 LANGUAGE csharp AS $$ return x * 100; $$");
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(Miss with { Rows = "id='b'/x=200" }));
    }

    /// <summary>
    /// The text of the statement stays the same, and the view reads another table. The view is written out in the tree
    /// before the key is built.
    /// </summary>
    [Test]
    public async Task ANewBodyOfAView_ChangesTheKey()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string sql = "SELECT v.k FROM both_ids v {cache=c}";

        await Ddl(dbname, database, executor, "CREATE VIEW both_ids AS SELECT id AS k FROM orders WHERE id = 'a'");
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(Miss with { Rows = "k='a'" }));

        await Ddl(dbname, database, executor, "CREATE OR REPLACE VIEW both_ids AS SELECT id AS k FROM orders WHERE id = 'c'");
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(Miss with { Rows = "k='c'" }));
    }

    /// <summary>
    /// Two tables with one column list exchange their names. The statement reads the same two table ids, so the key
    /// must also say which name each id had.
    /// </summary>
    [Test]
    public async Task TwoTablesThatExchangeTheirNames_ChangeTheKey()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Write(dbname, database, executor, "CREATE TABLE x (id STRING NOT NULL PRIMARY KEY, v INT64)");
        await Write(dbname, database, executor, "CREATE TABLE y (id STRING NOT NULL PRIMARY KEY, v INT64)");
        await Write(dbname, database, executor, "INSERT INTO x (id, v) VALUES ('k', 1)");
        await Write(dbname, database, executor, "INSERT INTO y (id, v) VALUES ('k', 2)");
        const string sql = "SELECT a.v, b.v AS w FROM x a {cache=c} JOIN y b ON b.id = a.id";

        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(Miss with { Rows = "v=1/w=2" }));

        foreach (string rename in (string[])["ALTER TABLE x RENAME TO z", "ALTER TABLE y RENAME TO x", "ALTER TABLE z RENAME TO y"])
            await Ddl(dbname, database, executor, rename);

        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("v=2/w=1"));

        (string, int, long)[] relations = [("t1", 1, 0L), ("t2", 1, 0L)];
        string Key(IEnumerable<(string, int, long)> order) => ResultFingerprintBuilder.Build("db1", "c", 1, null, [.. order], new CacheHintOptions("c"));
        Assert.That(Key(relations.Reverse()), Is.Not.EqualTo(Key(relations)), "the order of the relations is in the key");
    }

    /// <summary>
    /// The version of a table does not cover its indexes, so the key holds what each index hint finds. A hint that finds
    /// no index differs from a hint that finds one, whatever the id of that index is.
    /// </summary>
    [Test]
    public void TheIndexThatAHintFinds_IsInTheKey()
    {
        string?[]?[] hints = [null, [null], ["1"], ["2"], ["-"], ["1", null], [null, "1"], ["1|1:1"], ["1", "1"]];

        IEnumerable<string> keys = hints.Select(found =>
            ResultFingerprintBuilder.Build("db1", "c", 1, null, [("t1", 1, 0L)], new CacheHintOptions("c"), hintedIndexes: found));

        Assert.That(keys, Is.Unique);
    }

    [Test]
    public async Task EvictCache_RemovesTheEntryOfAJoin()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string sql = "SELECT o.id FROM orders o {cache=Joined} JOIN refunds r ON r.order_id = o.id";

        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(dbname, database, executor, "EVICT CACHE 'JOINED'");
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Miss));
    }

    [Test]
    public async Task TwoDifferentHints_FailTheStatement()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(() => Select(
            dbname, database, executor, "SELECT id FROM orders {cache=one} WHERE id IN (SELECT order_id FROM refunds {cache=two})"));

        Assert.That(ex!.Code, Is.EqualTo(CamusDBErrorCodes.InvalidInput));
        Assert.That(ex.Message, Does.Contain("'one'").And.Contain("'two'").Or.Contain("'two'").And.Contain("'one'"));
    }

    /// <summary>A statement that writes runs its query live, and the hint in it stores nothing.</summary>
    [Test]
    public async Task AHintInAStatementThatWrites_IsIgnored()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id) SELECT id, id FROM orders {cache=c} WHERE id = 'a'");
        await Write(dbname, database, executor, "UPDATE orders SET amount = 9 WHERE id IN (SELECT order_id FROM refunds {cache=c} WHERE id = 'a')");
        await Write(dbname, database, executor, "DELETE FROM refunds WHERE order_id IN (SELECT id FROM orders {cache=c} WHERE id = 'b')");

        Assert.That(await LiveRows(dbname, database, executor, "SELECT amount FROM orders WHERE id = 'a'"), Is.EqualTo("amount=9"));
        Assert.That(await LiveRows(dbname, database, executor, "SELECT id FROM refunds"), Is.EqualTo("id='a'"));
        Assert.That(Cache.EntryCount, Is.Zero);
    }
}
