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
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Cached queries whose <c>WHERE</c> has an <c>IN</c>, <c>NOT IN</c>, <c>EXISTS</c> or <c>NOT EXISTS</c>
/// that runs as a semi or anti join. The inner table decides which outer rows pass, so a write to it must
/// have the effect on the entry that a write to the outer table has.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCacheSemiJoin : ResultCacheStatementTest
{
    /// <summary>The refunds table to read: with no index on the key, with an index, with a unique index.</summary>
    private static readonly string[] InnerTables = ["refunds", "refunds_ix", "refunds_uq"];

    private static readonly string[] Predicates =
    [
        "id IN (SELECT order_id FROM {0})",
        "id NOT IN (SELECT order_id FROM {0})",
        "EXISTS (SELECT 1 FROM {0} WHERE {1}.order_id = orders.id)",
        "NOT EXISTS (SELECT 1 FROM {0} WHERE {1}.order_id = orders.id)",
        "EXISTS (SELECT 1 FROM {0} WHERE {1}.order_id = orders.id AND {1}.id > 'q')",
    ];

    private static readonly string[] Writes =
    [
        "INSERT INTO {0} (id, order_id) VALUES ('r2', 'a')",
        "UPDATE {0} SET order_id = 'c' WHERE id = 'r1'",
        "DELETE FROM {0} WHERE id = 'r1'",
    ];

    private static string Query(string hint, string predicate, string table) =>
        $"SELECT id, amount FROM orders {hint} WHERE " + string.Format(predicate, table switch
        {
            "refunds_ix" => "refunds_ix@{FORCE_INDEX=refunds_ix_order}",
            "refunds_uq" => "refunds_uq@{FORCE_INDEX=refunds_uq_order}",
            _ => table
        }, table) + " ORDER BY id";

    /// <summary>The base tables, and two copies of the refunds with an index and with a unique index on the order.</summary>
    private async Task<(string DbName, DatabaseDescriptor Database, CommandExecutor Executor)> CreateOrdersAndIndexedRefunds()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        foreach (string table in InnerTables.Skip(1))
        {
            await Write(dbname, database, executor, $"CREATE TABLE {table} (id STRING NOT NULL PRIMARY KEY, order_id STRING NOT NULL)");
            await Ddl(dbname, database, executor, $"CREATE {(table == "refunds_uq" ? "UNIQUE " : "")}INDEX {table}_order ON {table} (order_id)");
            await Write(dbname, database, executor, $"INSERT INTO {table} (id, order_id) VALUES ('r1', 'b')");
        }

        return (dbname, database, executor);
    }

    [Test]
    public async Task AWriteToTheInnerTable_EvictsTheEntry([ValueSource(nameof(InnerTables))] string table)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersAndIndexedRefunds();

        foreach (string write in Writes)
        {
            // A name for each query: IN and the EXISTS with the same key are one semi join and share an entry.
            List<string> queries = Predicates.Select((predicate, i) => Query($"{{cache=c{i}}}", predicate, table)).ToList();

            foreach (string sql in queries)
            {
                await Select(dbname, database, executor, sql);
                Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit), sql);
            }

            await Write(dbname, database, executor, string.Format(write, table));

            foreach (string sql in queries)
            {
                Read after = await Select(dbname, database, executor, sql);
                Assert.That(after.Status, Is.EqualTo(QueryCacheStatus.Miss), $"{write}: {sql}");
                Assert.That(after.Rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)), $"{write}: {sql}");
            }
        }
    }

    /// <summary>
    /// The second engine cannot evict the entry of the first, as another node cannot. Only the check of the
    /// strict hit against the store finds the write.
    /// </summary>
    [Test]
    public async Task AWriteOfAnotherNodeToTheInnerTable_MakesAStrictEntryStale([ValueSource(nameof(InnerTables))] string table)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersAndIndexedRefunds();
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);

        foreach (string write in Writes)
        {
            List<string> queries = Predicates.Select((predicate, i) => Query($"{{cache=c{i}, strict}}", predicate, table)).ToList();

            foreach (string sql in queries)
            {
                await Select(dbname, database, executor, sql);
                Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit), sql);
            }

            await Write(dbname, otherDatabase, other, string.Format(write, table));

            foreach (string sql in queries)
            {
                string live = await LiveRows(dbname, database, executor, sql);
                Read after = await Select(dbname, database, executor, sql);
                Assert.That(after.Rows, Is.EqualTo(live), $"{write}: {sql}");

                // A delete that removes no match leaves the answer and the entry as they are.
                if (after.Status != QueryCacheStatus.Hit)
                    Assert.That(after.Status, Is.EqualTo(QueryCacheStatus.StaleRevalidated), $"{write}: {sql}");
                else
                    Assert.That(write, Does.StartWith("DELETE"), sql);
            }
        }
    }

    [Test]
    public async Task ADeleteOfAnotherNode_OfTheOnlyMatch_MakesAStrictEntryStale(
        [ValueSource(nameof(InnerTables))] string table, [ValueSource(nameof(Predicates))] string predicate)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersAndIndexedRefunds();
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        string sql = Query("{cache=c, strict}", predicate, table);

        await Select(dbname, database, executor, sql);
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(dbname, otherDatabase, other, $"DELETE FROM {table} WHERE id = 'r1'");

        Read after = await Select(dbname, database, executor, sql);
        Assert.That(after.Rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)));
        Assert.That(after.Status, Is.EqualTo(QueryCacheStatus.StaleRevalidated));
    }

    [Test]
    public async Task ACommitToTheInnerTableWhileTheRowsAreRead_IsNotHiddenByTheEntry([ValueSource(nameof(InnerTables))] string table)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersAndIndexedRefunds();
        string sql = Query("{cache=c}", Predicates[1], table).Replace(" ORDER BY id", "");

        Read first = await Select(dbname, database, executor, sql,
            afterFirstRow: () => Write(dbname, database, executor, $"UPDATE {table} SET order_id = 'c' WHERE id = 'r1'"));
        Assert.That(first.Status, Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));
        Assert.That(first.Reason, Is.EqualTo("in-flight-write"));

        Read second = await Select(dbname, database, executor, sql);
        Assert.That(second.Rows, Is.EqualTo("amount=1/id='a',amount=2/id='b'"));
        Assert.That(second.Status, Is.EqualTo(QueryCacheStatus.Miss));
    }

    [Test]
    public async Task ACommitToTheInnerTableAfterTheSnapshot_IsNotHiddenByTheEntry([ValueSource(nameof(InnerTables))] string table)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersAndIndexedRefunds();
        string sql = Query("{cache=c}", Predicates[0], table);

        Core.Transactions.KvTransaction early = Core.Transactions.KvTransaction.CreateSnapshotReadOnly(database.Transactions.BeginReadOnly().ReadTimestamp);
        await Write(dbname, database, executor, $"UPDATE {table} SET order_id = 'c' WHERE id = 'r1'");

        Read first = await Select(dbname, database, executor, sql, tx: early);
        Assert.That(first, Is.EqualTo(new Read("amount=2/id='b'", QueryCacheStatus.EvictedBeforePublish, "in-flight-write")));

        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("amount=3/id='c'"));
    }

    /// <summary>
    /// <c>NOT IN</c> over an inner side with a <c>NULL</c> returns no row, so the answer depends on the one
    /// row with the <c>NULL</c>. The index method finds it with a scan of its own.
    /// </summary>
    [Test]
    public async Task ADeleteOfTheInnerNull_ByAnotherNode_MakesAStrictNotInStale([Values(false, true)] bool index)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        await Write(dbname, database, executor, "CREATE TABLE notes (id STRING NOT NULL PRIMARY KEY, order_id STRING)");
        await Ddl(dbname, database, executor, "CREATE INDEX notes_order ON notes (order_id)");
        await Write(dbname, database, executor, "INSERT INTO notes (id, order_id) VALUES ('n1', 'b'), ('n2', NULL)");

        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        string sql = $"SELECT id FROM orders {{cache=c, strict}} WHERE id NOT IN (SELECT order_id FROM notes{(index ? "@{FORCE_INDEX=notes_order}" : "")}) ORDER BY id";

        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.Empty);
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(dbname, otherDatabase, other, "DELETE FROM notes WHERE id = 'n2'");

        Read after = await Select(dbname, database, executor, sql);
        Assert.That((after.Rows, after.Status), Is.EqualTo(("id='a',id='c'", QueryCacheStatus.StaleRevalidated)));
    }

    /// <summary>A <c>NULL</c> outer key passes <c>NOT IN</c> only while the inner side is empty.</summary>
    [Test]
    public async Task ADeleteOfTheLastInnerRow_ByAnotherNode_MakesAStrictNotInStale_ForANullOuterKey([Values(false, true)] bool index)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrdersAndIndexedRefunds();
        await Write(dbname, database, executor, "CREATE TABLE notes (id STRING NOT NULL PRIMARY KEY, order_id STRING)");
        await Write(dbname, database, executor, "INSERT INTO notes (id, order_id) VALUES ('n1', NULL)");

        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        string inner = index ? "refunds_ix@{FORCE_INDEX=refunds_ix_order}" : "refunds";
        string sql = $"SELECT id FROM notes {{cache=c, strict}} WHERE order_id NOT IN (SELECT order_id FROM {inner})";

        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.Empty);
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(dbname, otherDatabase, other, $"DELETE FROM {(index ? "refunds_ix" : "refunds")} WHERE id = 'r1'");

        Read after = await Select(dbname, database, executor, sql);
        Assert.That((after.Rows, after.Status), Is.EqualTo(("id='n1'", QueryCacheStatus.StaleRevalidated)));
    }

    /// <summary>
    /// A row that the inner filter removes cannot change the answer when it is deleted, so the entry does
    /// not depend on it. An update that makes it pass the filter is found by the range dependency.
    /// </summary>
    [Test]
    public async Task AnInnerRowThatTheFilterRemoves_MattersOnlyWhenItChanges()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES ('x1', 'a'), ('x2', 'c')");

        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        const string sql = "SELECT id FROM orders {cache=c, strict} WHERE id IN (SELECT order_id FROM refunds WHERE id < 's') ORDER BY id";

        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("id='b'"));

        await Write(dbname, otherDatabase, other, "DELETE FROM refunds WHERE id = 'x1'");
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(dbname, otherDatabase, other, "INSERT INTO refunds (id, order_id) VALUES ('r3', 'c')");
        Read after = await Select(dbname, database, executor, sql);
        Assert.That((after.Rows, after.Status), Is.EqualTo(("id='b',id='c'", QueryCacheStatus.StaleRevalidated)));
    }

    /// <summary>
    /// A strict entry that cannot list every inner row it depends on could miss a delete, so it is not
    /// stored. A plain entry needs no list: a write on the same node evicts it through the key space.
    /// </summary>
    [Test]
    public async Task MoreInnerRowsThanTheDependencyLimit_StoresAPlainEntryAndNoStrictOne()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateOrders(Options with { QueryResultCacheMaxPointDeps = 8 });

        await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES " +
            string.Join(", ", Enumerable.Range(0, 20).Select(i => $"('s{i:00}', 'c')")));

        const string sql = "SELECT id FROM orders {cache=c} WHERE id IN (SELECT order_id FROM refunds)";

        Read strict = await Select(dbname, database, executor, sql.Replace("{cache=c}", "{cache=c, strict}"));
        Assert.That((strict.Status, strict.Reason), Is.EqualTo((QueryCacheStatus.EvictedBeforePublish, "dependency-limit")));

        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));
    }

    /// <summary>The spilled hash join and the nested loop read the inner rows on paths of their own.</summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task AJoinThatDoesNotFitInMemory_DependsOnTheInnerRowsToo(bool spill)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(Options with
        {
            SpillEnabled = spill,
            ForceSpillThresholdRows = 1,
            HashJoinMaxBuildRows = 1,
        });

        await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES ('r2', 'a'), ('r3', 'z')");

        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        const string sql = "SELECT id FROM orders {cache=c, strict} WHERE id NOT IN (SELECT order_id FROM refunds) ORDER BY id";

        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("id='c'"));
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(dbname, otherDatabase, other, "DELETE FROM refunds WHERE id = 'r2'");

        Read after = await Select(dbname, database, executor, sql);
        Assert.That((after.Rows, after.Status), Is.EqualTo(("id='a',id='c'", QueryCacheStatus.StaleRevalidated)));
    }
}
