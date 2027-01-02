/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Tests.Cache;

/// <summary>
/// A write to any row that a cached result rests on evicts the entry, also when the statement read more rows than an
/// entry can name one by one. An update of a column that no index holds changes the row key alone. So the range of an
/// index does not cover it, and an entry with no key and no row range for that row would stay.
/// </summary>
[TestFixture]
// Serial: boots an embedded Kahuna node per test.
[NonParallelizable]
public sealed class TestQueryResultCacheRowCoverage : ResultCacheStatementTest
{
    /// <summary>
    /// Statements that read rows of <c>orders</c> through an index, with a value that the index does not hold. A table
    /// has one hint, so the cache hint goes to <c>refunds</c> where the test names the index of <c>orders</c>.
    /// </summary>
    private static readonly TestCaseData[] IndexReads = new (string Name, string Sql)[]
    {
        ("IN list on the key", "SELECT id, amount, note FROM orders WHERE id IN ('a', 'b', 'c') ORDER BY id"),
        ("range on an index", "SELECT id, amount, note FROM refunds WHERE id = 'x' UNION ALL SELECT id, amount, note FROM orders @{FORCE_INDEX=orders_id} WHERE id <= 'c'"),
        ("filter after the index", "SELECT id FROM refunds WHERE id = 'x' UNION ALL SELECT id FROM orders @{FORCE_INDEX=orders_id} WHERE id <= 'c' AND note = 'old'"),
        ("index probes of a join", "SELECT o.id, o.amount, o.note FROM refunds r JOIN orders o @{FORCE_INDEX=orders_id} ON o.id = r.order_id WHERE r.id <= 'r3' ORDER BY o.id"),
        ("IN list of a join", "SELECT o.id, o.amount, o.note FROM refunds r CROSS JOIN orders o @{FORCE_INDEX=orders_id} WHERE r.id = 'r1' AND o.id IN ('a', 'b', 'c') ORDER BY o.id"),
        ("range of a join", "SELECT o.id, o.amount, o.note FROM refunds r CROSS JOIN orders o @{FORCE_INDEX=orders_id} WHERE r.id = 'r1' AND o.id >= 'a' AND o.id <= 'c' ORDER BY o.id"),
        ("lookup after another table", "SELECT id, amount, note FROM refunds WHERE id >= 'r' UNION ALL SELECT id, amount, note FROM orders WHERE id = 'b'"),
        ("EXISTS for each row", "SELECT r.id FROM refunds r WHERE r.amount = 9 OR EXISTS (SELECT 1 FROM orders o WHERE o.id = r.order_id AND o.note = 'old') ORDER BY r.id"),
    }.Select(read => new TestCaseData(read.Sql).SetArgDisplayNames(read.Name)).ToArray();

    [TestCaseSource(nameof(IndexReads))]
    public async Task AWriteToAnyRow_IsSeen_WhenTheRowsPassTheLimit(string sql)
    {
        // The limit is passed at the second row of the statement, whatever its tables are.
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateDatabase(Options with { QueryResultCacheMaxPointDeps = 1, QueryResultCacheDefaultTtlMs = 600_000 });
        await Write(dbname, database, executor, "CREATE TABLE orders (id STRING NOT NULL PRIMARY KEY, amount INT64 NOT NULL, note STRING)");
        await Write(dbname, database, executor, "CREATE TABLE refunds (id STRING NOT NULL PRIMARY KEY, order_id STRING NOT NULL, amount INT64 NOT NULL, note STRING)");
        await Ddl(dbname, database, executor, "CREATE INDEX orders_id ON orders (id)");
        await Write(dbname, database, executor, "INSERT INTO orders (id, amount, note) VALUES ('a', 1, 'old'), ('b', 1, 'old'), ('c', 1, 'old')");
        // With only three rows, a join scans the table and uses no index.
        await Write(dbname, database, executor, "INSERT INTO orders (id, amount, note) VALUES " + string.Join(", ", Enumerable.Range(0, 400).Select(i => $"('x{i}', 1, 'old')")));
        await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id, amount) VALUES ('r1', 'a', 0), ('r2', 'b', 0), ('r3', 'c', 0)");
        string hinted = Hinted(sql);

        foreach (string id in (string[])["a", "b", "c"])
        {
            await Select(dbname, database, executor, hinted);
            Assert.That((await Select(dbname, database, executor, hinted)).Status, Is.EqualTo(QueryCacheStatus.Hit), "the statement stays in the cache past the limit");

            await Write(dbname, database, executor, $"UPDATE orders SET note = 'new' WHERE id = '{id}'");
            Assert.That((await Select(dbname, database, executor, hinted)).Rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)), "after the write to " + id);
        }
    }

    /// <summary>
    /// With the limits of the default configuration, the scan of a wide table must not use up the keys that another
    /// table of the statement needs.
    /// </summary>
    [Test]
    public async Task AWideScanBesideALookup_KeepsTheRowOfTheLookup()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        int rows = Options.QueryResultCacheMaxPointDeps + 52;

        foreach (int[] batch in Enumerable.Range(0, rows).Chunk(700))
            await Write(dbname, database, executor, "INSERT INTO orders (id, amount) VALUES " + string.Join(", ", batch.Select(i => $"('k{i}', 1)")));

        const string sql = "SELECT MAX(id) AS total FROM orders {cache=wide, ttl=10m} UNION ALL SELECT order_id FROM refunds WHERE id = 'r1'";
        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("total='k999',total='b'"));
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(dbname, database, executor, "UPDATE refunds SET order_id = 'q' WHERE id = 'r1'");
        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("total='k999',total='q'"));
    }
}
