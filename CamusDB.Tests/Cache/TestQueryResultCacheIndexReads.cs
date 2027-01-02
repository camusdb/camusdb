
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
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Statements that read a part of a table through an index, and writes to that part and to the rest of the table. An
/// entry must see every write that changes its rows, and it should not pay for the other ones: the publish is refused
/// only by a write that concerns the statement, and the check of a strict entry reads only what the statement read.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCacheIndexReads : ResultCacheStatementTest
{
    private const int Rows = 60;

    /// <summary>
    /// A limit for the keys of a strict check. The table and each of its indexes have more keys, so only a check that reads
    /// the intervals of the statement stays below it.
    /// </summary>
    private const int FewKeys = 30;

    private static readonly string[] statements =
    [
        "SELECT id, v FROM items WHERE id = 'r07'",
        "SELECT id, v FROM items WHERE id = 'none'",
        "SELECT id, v FROM items WHERE id IN ('r07', 'r08', 'none')",
        "SELECT id, v FROM items WHERE u = 7",
        "SELECT u FROM items @{FORCE_INDEX=items_u} WHERE u = 7",
        "SELECT id, v FROM items WHERE u IN (7, 9, 1000)",
        "SELECT id, v FROM items @{FORCE_INDEX=items_k} WHERE k = 'k3'",
        "SELECT id, v FROM items @{FORCE_INDEX=items_k} WHERE k IN ('k3', 'k4')",
        "SELECT id, v FROM items @{FORCE_INDEX=items_n} WHERE n >= 10 AND n < 14",
        "SELECT id, v FROM items @{FORCE_INDEX=items_n} WHERE n > 10 AND n <= 14 ORDER BY n DESC",
        "SELECT id, v FROM items @{FORCE_INDEX=items_n} WHERE n > 1000",
        "SELECT id, v FROM items @{FORCE_INDEX=items_kn} WHERE k = 'k3' AND n > 30",
        "SELECT k, n FROM items @{FORCE_INDEX=items_kn} WHERE k = 'k3'",
        "SELECT COUNT(*) AS c FROM items @{FORCE_INDEX=items_k} WHERE k = 'k3'",
        "SELECT id, w FROM items @{FORCE_INDEX=items_w} WHERE w > 55",
        "SELECT p.id, i.id AS i, i.v FROM probes p JOIN items i @{FORCE_INDEX=items_k} ON i.k = p.id",
        "SELECT p.id, i.id AS i, i.v FROM probes p JOIN items i ON i.id = p.item",
        "SELECT p.id, i.id AS i, i.v FROM probes p JOIN items i ON i.id = p.item WHERE p.id = 'k3'",
        "SELECT p.id, i.id AS i, i.v FROM probes p JOIN items i ON i.k = p.id WHERE p.id IN ('k3', 'k4')",
        "SELECT p.id FROM probes p WHERE p.id = 'k4' AND (p.item = 'none' OR EXISTS (SELECT 1 FROM items i WHERE i.k = p.id AND i.v > 5))",
        "SELECT id, v FROM items WHERE id = 'r07' UNION ALL SELECT id, 0 FROM probes WHERE id = 'k3'",
        "SELECT p.id FROM probes p WHERE p.id = 'none' OR EXISTS (SELECT 1 FROM items i WHERE i.k = p.id AND i.v > 5)",
    ];

    private async Task<(string DbName, DatabaseDescriptor Database, CommandExecutor Executor)> CreateItems(CamusDBOptions options)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(options);

        await Write(dbname, database, executor,
            "CREATE TABLE items (id STRING NOT NULL PRIMARY KEY, k STRING NOT NULL, n INT64 NOT NULL, u INT64 NOT NULL, w INT64 NOT NULL, v INT64 NOT NULL)");
        await Write(dbname, database, executor, "CREATE TABLE probes (id STRING NOT NULL PRIMARY KEY, item STRING NOT NULL)");
        await Write(dbname, database, executor, "CREATE TABLE marks (id STRING NOT NULL PRIMARY KEY)");
        await Ddl(dbname, database, executor, "CREATE INDEX items_k ON items (k)");
        await Ddl(dbname, database, executor, "CREATE INDEX items_n ON items (n)");
        await Ddl(dbname, database, executor, "CREATE INDEX items_kn ON items (k, n)");
        await Ddl(dbname, database, executor, "CREATE INDEX items_w ON items (w DESC)");
        await Ddl(dbname, database, executor, "CREATE UNIQUE INDEX items_u ON items (u)");

        await Write(dbname, database, executor, "INSERT INTO items (id, k, n, u, w, v) VALUES "
            + string.Join(", ", Enumerable.Range(0, Rows).Select(row => $"('r{row:D2}', 'k{row % 20}', {row}, {row}, {row}, {row})")));
        await Write(dbname, database, executor, "INSERT INTO probes (id, item) VALUES ('k3', 'r07'), ('k4', 'r08')");

        return (dbname, database, executor);
    }

    /// <summary>A write near the keys that the statements read, or anywhere else in the table.</summary>
    private static string RandomWrite(Random random, int number)
    {
        int row = random.Next(Rows), near = random.Next(2, 18);

        return random.Next(9) switch
        {
            0 => $"INSERT INTO items (id, k, n, u, w, v) VALUES ('x{number}', 'k{near}', {near}, {1_000 + number}, {near * 4}, 6)",
            1 => $"INSERT INTO items (id, k, n, u, w, v) VALUES ('none', 'k{near}', 2000, {1_000 + number}, 0, 6) ON CONFLICT (id) DO UPDATE SET v = v + 1",
            2 => $"DELETE FROM items WHERE id = 'r{row:D2}'",
            3 => $"DELETE FROM items WHERE n = {near}",
            4 => $"UPDATE items SET v = v + 1 WHERE id = 'r{row:D2}'",
            5 => $"UPDATE items SET v = v + 1 WHERE k = 'k{near}'",
            6 => $"UPDATE items SET k = 'k{near}', n = {near} WHERE id = 'r{row:D2}'",
            7 => $"UPDATE items SET u = {2_000 + number} WHERE id = 'r{near:D2}'",
            _ => $"UPDATE items SET w = {random.Next(50, 65)} WHERE id = 'r{row:D2}'",
        };
    }

    /// <summary>
    /// Another engine writes, and the entry stays in the cache of the first one, as it does after a write of another
    /// node. Only the check of the strict entry finds the write.
    /// </summary>
    [Test]
    public async Task AStrictEntry_IsStale_AfterEachWriteThatChangesItsRows([Values(1, 2, 3)] int seed)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateItems(
            Options with { QueryResultCacheStrictValidationMaxKeys = FewKeys });
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);

        Random random = new(seed);
        Dictionary<string, (int Changed, int StillValid)> outcomes = statements.ToDictionary(sql => sql, _ => (0, 0));

        for (int i = 0; i < 40; i++)
        {
            Dictionary<string, string> before = [];

            foreach (string sql in statements)
            {
                (string rows, QueryCacheStatus status, QueryDependencyCollector collector) = await Keep(dbname, database, executor, sql, strict: true);
                Assert.That(status, Is.EqualTo(QueryCacheStatus.Miss), $"{sql}: {collector.UnrecordedRead}");
                before.Add(sql, rows);
            }

            string write = RandomWrite(random, i);
            await Write(dbname, otherDatabase, other, write);

            foreach (string sql in statements)
            {
                (CachedQueryResult result, QueryDependencySet deps) = (await Kept(database, sql))!.Value;
                StrictValidation answer = await StrictValidator.ValidateAsync(result, deps, TestNode!.Clock.Now(), database.Options, TestNode!.Kahuna, default);
                bool changed = await LiveRows(dbname, database, executor, sql) != before[sql];
                string context = $"{sql}\nafter {write}\n{before[sql]}";

                if (changed)
                    Assert.That(answer, Is.EqualTo(StrictValidation.Stale), context);
                else
                    Assert.That(answer, Is.Not.EqualTo(StrictValidation.LimitReached), context);

                (int Changed, int StillValid) outcome = outcomes[sql];
                outcomes[sql] = (outcome.Changed + (changed ? 1 : 0), outcome.StillValid + (answer == StrictValidation.Valid ? 1 : 0));
            }
        }

        Assert.That(outcomes.Where(outcome => outcome.Value.StillValid == 0), Is.Empty, "a write that does not concern the statement leaves the entry valid");
        Assert.That(outcomes.Values.Count(outcome => outcome.Changed > 0), Is.GreaterThan(statements.Length / 2), "the writes change the rows of most statements");
    }

    /// <summary>Each index that the statement reads is checked by its intervals. A whole index would be above the limit.</summary>
    [TestCaseSource(nameof(statements))]
    public async Task AStrictEntryOfAnIndexRead_IsAHit_InATableAboveTheKeyLimit(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateItems(
            Options with { QueryResultCacheStrictValidationMaxKeys = FewKeys });

        await Keep(dbname, database, executor, sql, strict: true);
        QueryDependencySet deps = (await Kept(database, sql))!.Value.Deps;
        Assert.That(deps.RangeDeps.Where(range => range.Contains("|i:")), Is.EquivalentTo(deps.IndexReads.Keys), "every index has its intervals");

        string strict = Hint(sql, "{cache=c, strict, ttl=10m}");
        Read miss = await Select(dbname, database, executor, strict);
        Read hit = await Select(dbname, database, executor, strict);

        Assert.That(miss.Status, Is.EqualTo(QueryCacheStatus.Miss), miss.Reason);
        Assert.That(hit, Is.EqualTo(miss with { Status = QueryCacheStatus.Hit }));
    }

    /// <summary>
    /// The entry has more keys than the check can read. The statement must not make and check a new entry at each run,
    /// and the answer must not say that the data changed.
    /// </summary>
    [Test]
    public async Task AStrictStatementAboveTheKeyLimit_RunsWithoutTheCache_AndSaysWhy()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateItems(
            Options with { QueryResultCacheStrictValidationMaxKeys = FewKeys });

        const string sql = "SELECT id, v FROM items {cache=c, strict} WHERE v > 50";
        string rows = await LiveRows(dbname, database, executor, sql);

        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(new Read(rows, QueryCacheStatus.Miss, null)));
        Assert.That(Cache.EntryCount, Is.EqualTo(1));

        for (int i = 0; i < 3; i++)
        {
            Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(new Read(rows, QueryCacheStatus.Bypass, "strict-validation-limit")));
            Assert.That(Cache.EntryCount, Is.Zero);
        }

        // A change of the limit counts at the next run.
        Cache.ApplyOptions(Options with { QueryResultCacheStrictValidationMaxKeys = 1_000 });
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Miss));
    }

    /// <summary>
    /// A commit lands after the first row of the statement. When the result is stored in spite of it, the next reader must
    /// get the rows that a live run returns.
    /// </summary>
    [Test]
    public async Task AResultThatIsStoredBesideACommit_HoldsEveryWrite([Values(1, 2, 3)] int seed)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateItems(Options);
        Random random = new(seed);
        int stored = 0, refused = 0;

        for (int i = 0; i < 12; i++)
        {
            foreach (string sql in statements)
            {
                string hinted = Hint(sql, $"{{cache=c{i}, ttl=10m}}"), write = RandomWrite(random, i * 100 + stored + refused);
                bool wrote = false;

                Read miss = await Select(dbname, database, executor, hinted, afterFirstRow: () =>
                {
                    wrote = true;
                    return Write(dbname, database, executor, write);
                });

                if (!wrote)
                    continue;

                Read next = await Select(dbname, database, executor, hinted);
                string context = $"{hinted}\nbeside {write}: {miss.Status}, {miss.Reason}";

                Assert.That(next.Rows, Is.EqualTo(await LiveRows(dbname, database, executor, sql)), context);
                Assert.That(next.Status, Is.EqualTo(miss.Status == QueryCacheStatus.Miss ? QueryCacheStatus.Hit : QueryCacheStatus.Miss), context);

                _ = miss.Status == QueryCacheStatus.Miss ? stored++ : refused++;
            }
        }

        Assert.That(stored, Is.GreaterThan(20), "a write to other rows does not refuse the result");
        Assert.That(refused, Is.GreaterThan(5), "a write to the rows of the statement does");
    }

    [TestCase("UPDATE items SET v = v + 1 WHERE id = 'r40'", QueryCacheStatus.Miss)]
    [TestCase("UPDATE items SET v = v + 1 WHERE id = 'r23'", QueryCacheStatus.EvictedBeforePublish)]
    [TestCase("UPDATE items SET k = 'k3' WHERE id = 'r40'", QueryCacheStatus.EvictedBeforePublish)]
    [TestCase("UPDATE probes SET item = 'r09' WHERE id = 'k3'", QueryCacheStatus.Miss)]
    public async Task ACommitDuringAnIndexRead_RefusesTheResultOnlyWhenItConcernsIt(string write, QueryCacheStatus expected)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateItems(Options);

        Read read = await Select(dbname, database, executor, Hint("SELECT id, v FROM items @{FORCE_INDEX=items_k} WHERE k = 'k3'", "{cache=c}"),
            afterFirstRow: () => Write(dbname, database, executor, write));

        Assert.That(read.Status, Is.EqualTo(expected), read.Reason);
    }

    /// <summary>
    /// Adds the cache hint. A table accepts one hint, so a statement with an index hint gets a subquery of an empty table
    /// that carries the cache hint.
    /// </summary>
    private static string Hint(string sql, string hint)
    {
        string hinted = sql.Contains("FROM items @{")
            ? sql.Replace(" WHERE ", $" WHERE (SELECT COUNT(*) FROM marks {hint}) = 0 AND ")
            : new System.Text.RegularExpressions.Regex(@"FROM (items|probes)\b( [a-z]\b)?").Replace(sql, $"$0 {hint}", 1);

        Assert.That(hinted, Is.Not.EqualTo(sql));
        return hinted;
    }
}
