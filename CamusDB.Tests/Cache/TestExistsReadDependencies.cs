/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// A correlated <c>EXISTS</c> over one table reads the store itself, with no plan and no scan operator, so it
/// records its own dependencies. Each test stores the rows of such a statement, writes to the inner table and
/// looks for the entry. The four access paths are a scan of the table, and a seek of an index, of a unique
/// index and of the primary key.
///
/// <para>Every inner row has a <c>state</c> with no index, and the subquery tests it. An update of the state
/// writes the row key alone, so an entry that recorded only the index would survive it.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestExistsReadDependencies : ResultCacheStatementTest
{
    /// <summary>The inner table and the column that the subquery compares with <c>orders.id</c>.</summary>
    public sealed record Access(string Name, string Table, string Column, string? Index)
    {
        public override string ToString() => Name;
    }

    private static readonly Access[] Accesses =
    [
        new("scan", "notes", "order_id", null),
        new("index", "notes_ix", "order_id", "notes_ix_order"),
        new("unique index", "notes_uq", "order_id", "notes_uq_order"),
        new("primary key", "notes", "id", "~pk"),
    ];

    /// <summary>The statements that keep the subquery for each outer row. {0} is the subquery.</summary>
    private static readonly string[] Shapes =
    [
        "SELECT id FROM orders WHERE amount = 9 OR EXISTS {0}",
        "SELECT id FROM orders WHERE amount = 9 OR NOT EXISTS {0}",
        "SELECT id, EXISTS {0} AS e FROM orders",
        "SELECT id, CASE WHEN EXISTS {0} THEN 1 ELSE 0 END AS e FROM orders",
    ];

    /// <summary>
    /// Order b has an open note and order c has a closed one. Each write changes the answer for one order.
    /// </summary>
    private static readonly string[] Writes =
    [
        "INSERT INTO {0} (id, order_id, state) VALUES ('a', 'a', 'open')",
        "UPDATE {0} SET state = 'open' WHERE id = 'c'",
        "UPDATE {0} SET state = 'closed' WHERE id = 'b'",
        "DELETE FROM {0} WHERE id = 'b'",
    ];

    private static List<string> Queries(Access access) => Shapes
        .Select(shape => string.Format(shape, $"(SELECT 1 FROM {access.Table} n WHERE n.{access.Column} = orders.id AND n.state = 'open')"))
        .ToList();

    private async Task<(string DbName, DatabaseDescriptor Database, CommandExecutor Executor)> CreateNotes()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        foreach (string table in new[] { "notes", "notes_ix", "notes_uq" })
        {
            await Write(dbname, database, executor, $"CREATE TABLE {table} (id STRING NOT NULL PRIMARY KEY, order_id STRING NOT NULL, state STRING NOT NULL)");

            if (table != "notes")
                await Ddl(dbname, database, executor, $"CREATE {(table == "notes_uq" ? "UNIQUE " : "")}INDEX {table}_order ON {table} (order_id)");

            await Write(dbname, database, executor, $"INSERT INTO {table} (id, order_id, state) VALUES ('b', 'b', 'open'), ('c', 'c', 'closed')");
        }

        return (dbname, database, executor);
    }

    /// <summary>The entry rests on the bucket that the access path reads, and on no other bucket of the table.</summary>
    private static async Task AssertReadThrough(DatabaseDescriptor database, Access access, QueryDependencySet deps)
    {
        TableDescriptor table = await database.TableDescriptors[access.Table];

        string[] expected = access.Index is null
            ? [table.Store.RowKeySpace]
            : [table.Store.IndexKeySpace(table.Indexes[access.Index].KvId)];

        string own = table.Store.PlacementGroup + "|";
        Assert.That(deps.RangeDeps.Where(range => range.StartsWith(own)), Is.EquivalentTo(expected));
        Assert.That(deps.SchemaDeps.Select(dep => dep.TableId), Does.Contain(table.Id));
    }

    [Test]
    public async Task AWriteToTheInnerTable_EvictsTheEntry(
        [ValueSource(nameof(Accesses))] Access access, [ValueSource(nameof(Writes))] string write)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateNotes();
        Dictionary<string, string> before = [];

        foreach (string sql in Queries(access))
        {
            (string rows, QueryCacheStatus status, QueryDependencyCollector collector) = await Keep(dbname, database, executor, sql);

            Assert.That(status, Is.EqualTo(QueryCacheStatus.Miss), $"{sql}: {collector.UnrecordedRead}");
            Assert.That(rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)), sql);
            await AssertReadThrough(database, access, (await Kept(database, sql))!.Value.Deps);
            before.Add(sql, rows);
        }

        await Write(dbname, database, executor, string.Format(write, access.Table));

        foreach ((string sql, string rows) in before)
        {
            Assert.That(await LiveRows(dbname, database, executor, sql), Is.Not.EqualTo(rows), $"the write changes the answer: {sql}");
            Assert.That(await Kept(database, sql), Is.Null, sql);
        }
    }

    /// <summary>
    /// The second engine cannot evict the entry of the first, as another node cannot. Only the check of a strict
    /// hit against the store finds the write.
    /// </summary>
    [Test]
    public async Task AWriteOfAnotherNodeToTheInnerTable_MakesAStrictEntryStale(
        [ValueSource(nameof(Accesses))] Access access, [ValueSource(nameof(Writes))] string write)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateNotes();
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        List<string> queries = Queries(access);

        async Task<bool> IsValid(string sql)
        {
            (CachedQueryResult result, QueryDependencySet deps) = (await Kept(database, sql))!.Value;
            return await StrictValidator.ValidateAsync(result, deps, TestNode!.Clock.Now(), database.Options, TestNode!.Kahuna, default) == StrictValidation.Valid;
        }

        foreach (string sql in queries)
        {
            Assert.That((await Keep(dbname, database, executor, sql, strict: true)).Status, Is.EqualTo(QueryCacheStatus.Miss), sql);
            Assert.That(await IsValid(sql), Is.True, sql);
        }

        await Write(dbname, otherDatabase, other, string.Format(write, access.Table));

        foreach (string sql in queries)
            Assert.That(await IsValid(sql), Is.False, sql);
    }

    /// <summary>
    /// With no predicate of its own, the first row of the scan proves the answer and nothing is decoded. The
    /// entry still rests on that row: when another node deletes it, only its key shows the change.
    /// </summary>
    [Test]
    public async Task TheRowThatProvesExistence_IsADependency()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateNotes();
        await Write(dbname, database, executor, "DELETE FROM notes WHERE id = 'c'");

        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        const string sql = "SELECT id, EXISTS (SELECT orders.amount FROM notes) AS e FROM orders";

        (string rows, _, _) = await Keep(dbname, database, executor, sql, strict: true);
        (CachedQueryResult result, QueryDependencySet deps) = (await Kept(database, sql))!.Value;
        string notes = (await database.TableDescriptors["notes"]).Store.RowKeySpace + "/";
        Assert.That(deps.PointDeps.Count(key => key.StartsWith(notes)), Is.EqualTo(1));

        await Write(dbname, otherDatabase, other, "DELETE FROM notes WHERE id = 'b'");

        Assert.That(await LiveRows(dbname, database, executor, sql), Is.Not.EqualTo(rows));
        Assert.That(await StrictValidator.ValidateAsync(result, deps, TestNode!.Clock.Now(), database.Options, TestNode!.Kahuna, default), Is.EqualTo(StrictValidation.Stale));
    }

    /// <summary>
    /// The outer rows repeat the values that the body reads, so most of them get the answer of an earlier run and
    /// read nothing. The run that gave the answer recorded its reads for all of them.
    /// </summary>
    [TestCase("EXISTS (SELECT 1 FROM notes n WHERE n.order_id = o.id AND n.state = 'open')")]
    [TestCase("EXISTS (SELECT n.order_id FROM notes n WHERE n.order_id = o.id AND n.state = 'open' GROUP BY n.order_id HAVING COUNT(*) = 1)")]
    [TestCase("(SELECT COUNT(*) FROM notes n WHERE n.order_id = o.id AND n.state = 'open') = 1")]
    [TestCase("o.id IN (SELECT n.order_id FROM notes n WHERE n.order_id = o.id AND n.state = 'open')")]
    public async Task AnAnswerThatIsKeptForLaterOuterRows_HasTheDependenciesOfItsRun(string condition)
    {
        string sql = $"SELECT o.id, p.id AS p FROM orders o CROSS JOIN orders p WHERE o.amount = 9 OR {condition}";

        foreach (string write in Writes)
        {
            (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateNotes();
            string rows;

            using (CorrelatedRunProbe.Observe(out CorrelatedRunProbe probe))
            {
                (rows, QueryCacheStatus status, QueryDependencyCollector collector) = await Keep(dbname, database, executor, sql);
                Assert.That(status, Is.EqualTo(QueryCacheStatus.Miss), collector.UnrecordedRead);
                Assert.That((probe.Runs, probe.Hits), Is.EqualTo((3, 6)), "three distinct values over nine rows");
            }

            await Write(dbname, database, executor, string.Format(write, "notes"));

            Assert.That(await LiveRows(dbname, database, executor, sql), Is.Not.EqualTo(rows), write);
            Assert.That(await Kept(database, sql), Is.Null, write);
        }
    }

    /// <summary>
    /// An equality with NULL is never true, so a seek for a NULL outer value reads nothing and records nothing.
    /// No write to the inner table can change that answer.
    /// </summary>
    [Test]
    public async Task ANullOuterValue_LeavesAnEntryThatNoInnerWriteCanMakeWrong()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateNotes();
        await Write(dbname, database, executor, "CREATE TABLE drafts (id STRING NOT NULL PRIMARY KEY, order_id STRING)");
        await Write(dbname, database, executor, "INSERT INTO drafts (id, order_id) VALUES ('d1', NULL), ('d2', NULL)");
        const string sql = "SELECT id, EXISTS (SELECT 1 FROM notes_ix n WHERE n.order_id = drafts.order_id) AS e FROM drafts";

        Assert.That((await Keep(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Miss));

        await Write(dbname, database, executor, "INSERT INTO notes_ix (id, order_id, state) VALUES ('a', 'a', 'open')");

        (string rows, _, _) = await Keep(dbname, database, executor, sql);
        Assert.That(rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)));
        Assert.That(rows, Does.Not.Contain("true"));

        await Write(dbname, database, executor, "UPDATE drafts SET order_id = 'a' WHERE id = 'd1'");
        Assert.That(await Kept(database, sql), Is.Null, "a write to the outer table");
    }
}
