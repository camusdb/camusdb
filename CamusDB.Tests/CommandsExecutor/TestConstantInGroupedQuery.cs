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
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A grouped SELECT may carry select-list items that read no column (a literal, a parameter, an
/// expression over them) without an entry in GROUP BY: each group gets the same value, as in
/// PostgreSQL and MySQL. An item that reads a column outside the group keys is still refused.
///
/// <para>The statements run on three engines: the default one, one that spills from the second
/// group, and one with spill off. <c>players.region</c> is NOT NULL and indexed, so GROUP BY region
/// takes the streaming path; GROUP BY score has no index and takes the hash path.</para>
///
/// <para>The last tests cover an alias that has the name of a column: a compound aggregate
/// expression reads the column, and the alias names only the output cell.</para>
/// </summary>
public sealed class TestConstantInGroupedQuery : SharedNodeBaseTest
{
    private static async Task Exec(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql, bool ddl)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: null);
        if (ddl)
            await executor.ExecuteDDLSQL(ticket);
        else
            await executor.ExecuteNonSQLQuery(ticket);
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> Query(
        DatabaseDescriptor database,
        CommandExecutor executor,
        string dbname,
        string sql,
        Dictionary<string, ColumnValue>? parameters = null)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: parameters);
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(tx);
        return rows;
    }

    private async Task<(string, DatabaseDescriptor, CommandExecutor)> SetupAsync(string mode = "default")
    {
        CamusDBOptions options = mode switch
        {
            "spill" => Options with { SpillEnabled = true, ForceSpillThresholdRows = 1 },
            "nospill" => Options with { SpillEnabled = false },
            _ => Options,
        };

        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(options);

        await Exec(database, executor, dbname, "CREATE TABLE players (id int64 primary key, region string(16) not null, score int64)", ddl: true);
        await Exec(database, executor, dbname, "CREATE INDEX players_region ON players (region)", ddl: true);
        await Exec(database, executor, dbname, "CREATE TABLE nobody (id int64 primary key, region string(16) not null, score int64)", ddl: true);
        await Exec(database, executor, dbname, "CREATE TABLE zones (region string(16) primary key, zone int64)", ddl: true);
        await Exec(database, executor, dbname,
            "INSERT INTO players (id, region, score) VALUES (1, 'north', 10), (2, 'north', 20), (3, 'south', 10), (4, 'west', NULL)",
            ddl: false);
        await Exec(database, executor, dbname, "INSERT INTO zones (region, zone) VALUES ('north', 1), ('south', 2), ('west', 2)", ddl: false);

        return (dbname, database, executor);
    }

    /// <summary>The cells of each row in select-list order, joined with <c>|</c>.</summary>
    private static List<string> Lines(List<QueryResultRow> rows) =>
        rows.Select(row => string.Join("|", row.Row.Values.Select(Text))).ToList();

    private static string Text(ColumnValue value) => value.Type switch
    {
        ColumnType.Null => "NULL",
        ColumnType.String => value.StrValue!,
        ColumnType.Integer64 => value.LongValue.ToString(),
        _ => value.ToString(),
    };

    [TestCase("default")]
    [TestCase("spill")]
    [TestCase("nospill")]
    public async Task ConstantNextToGroupKeyAndAggregate(string mode)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(mode);

        // Streaming path: region is NOT NULL and indexed.
        CollectionAssert.AreEquivalent(
            new[] { "by region|north|2", "by region|south|1", "by region|west|1" },
            Lines(await Query(database, executor, dbname, "SELECT 'by region' AS kind, region, COUNT(*) AS n FROM players GROUP BY region")),
            mode);

        // Hash path: score has no index and one NULL group.
        CollectionAssert.AreEquivalent(
            new[] { "2|10|2", "2|20|1", "2|NULL|1" },
            Lines(await Query(database, executor, dbname, "SELECT 1 + 1 AS two, score, COUNT(*) AS n FROM players GROUP BY score")),
            mode);

        // The constant after the aggregate, with a compound aggregate.
        CollectionAssert.AreEquivalent(
            new[] { "north|31|k", "south|11|k", "west|NULL|k" },
            Lines(await Query(database, executor, dbname, "SELECT region, SUM(score) + 1 AS s, 'k' AS kind FROM players GROUP BY region")),
            mode);

        // No group key in the select list: one row for each group.
        CollectionAssert.AreEquivalent(
            new[] { "x|2", "x|1", "x|1" },
            Lines(await Query(database, executor, dbname, "SELECT 'x' AS k, COUNT(*) AS n FROM players GROUP BY region")),
            mode);

        // No aggregate.
        CollectionAssert.AreEquivalent(
            new[] { "x|north", "x|south", "x|west" },
            Lines(await Query(database, executor, dbname, "SELECT 'x' AS k, region FROM players GROUP BY region")),
            mode);

        // A join groups through the post-scan pipeline.
        CollectionAssert.AreEquivalent(
            new[] { "x|1|2", "x|2|2" },
            Lines(await Query(database, executor, dbname,
                "SELECT 'x' AS k, z.zone, COUNT(*) AS n FROM players p JOIN zones z ON p.region = z.region GROUP BY z.zone")),
            mode);

        // An empty input has no group, so it has no row.
        Assert.AreEqual(0, (await Query(database, executor, dbname, "SELECT 'x' AS k, region, COUNT(*) AS n FROM nobody GROUP BY region")).Count, mode);
    }

    /// <summary>
    /// An uncorrelated scalar subquery reads no column of the grouped query. The statement
    /// evaluates it once, and each group gets its value.
    /// </summary>
    [TestCase("default")]
    [TestCase("spill")]
    [TestCase("nospill")]
    public async Task UncorrelatedScalarSubqueryNextToGroupKey(string mode)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(mode);

        CollectionAssert.AreEqual(
            new[] { "north|5|2", "south|5|1", "west|5|1" },
            Lines(await Query(database, executor, dbname,
                "SELECT region, (SELECT 5) AS five, COUNT(*) AS n FROM players GROUP BY region ORDER BY region")),
            mode);

        // The subquery reads another table, and the group key has no index.
        CollectionAssert.AreEquivalent(
            new[] { "10|2|2", "20|2|1", "NULL|2|1" },
            Lines(await Query(database, executor, dbname,
                "SELECT score, (SELECT MAX(zone) FROM zones) AS top, COUNT(*) AS n FROM players GROUP BY score")),
            mode);

        // No row in the subquery gives NULL in each group.
        CollectionAssert.AreEquivalent(
            new[] { "north|NULL", "south|NULL", "west|NULL" },
            Lines(await Query(database, executor, dbname,
                "SELECT region, (SELECT zone FROM zones WHERE zone = 99) AS none FROM players GROUP BY region")),
            mode);
    }

    [Test]
    public async Task StreamingPath_IsTheOneTheIndexedGroupKeyTakes()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        List<QueryResultRow> explain = await Query(database, executor, dbname,
            "EXPLAIN SELECT 'by region' AS kind, region, COUNT(*) AS n FROM players GROUP BY region");

        Assert.IsTrue(
            explain.Any(row => row.Row.Values.Any(value => value.StrValue?.Contains("streaming: true") == true)),
            "GROUP BY region must plan a streaming aggregate, or the hash path is tested two times");
    }

    [Test]
    public async Task ParameterNextToGroupKey()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        // Two executions with different values: the second must not reuse the value of the first.
        foreach (string label in new[] { "p", "q" })
        {
            List<QueryResultRow> rows = await Query(database, executor, dbname,
                "SELECT @label AS kind, region, COUNT(*) AS n FROM players GROUP BY region ORDER BY region",
                new() { { "@label", new ColumnValue(ColumnType.String, label) } });

            CollectionAssert.AreEqual(new[] { $"{label}|north|2", $"{label}|south|1", $"{label}|west|1" }, Lines(rows));
        }
    }

    [Test]
    public async Task OrderByHavingAndLimit()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        // The constant is a sort key that never decides the order.
        CollectionAssert.AreEqual(
            new[] { "west|1|k", "south|1|k", "north|2|k" },
            Lines(await Query(database, executor, dbname,
                "SELECT region, COUNT(*) AS n, 'k' AS kind FROM players GROUP BY region ORDER BY kind, region DESC")));

        // A position that names the constant, then a position that names the key.
        CollectionAssert.AreEqual(
            new[] { "x|north|2", "x|south|1", "x|west|1" },
            Lines(await Query(database, executor, dbname, "SELECT 'x', region, COUNT(*) FROM players GROUP BY region ORDER BY 1, 2")));

        // The largest group first, cut to one row.
        CollectionAssert.AreEqual(
            new[] { "north|2|k" },
            Lines(await Query(database, executor, dbname,
                "SELECT region, COUNT(*) AS n, 'k' AS kind FROM players GROUP BY region ORDER BY n DESC LIMIT 1")));

        CollectionAssert.AreEqual(
            new[] { "x|north|2" },
            Lines(await Query(database, executor, dbname,
                "SELECT 'x' AS k, region, COUNT(*) AS n FROM players GROUP BY region HAVING COUNT(*) > 1")));

        // HAVING reads the constant by its alias.
        Assert.AreEqual(3, (await Query(database, executor, dbname,
            "SELECT 'x' AS k, region, COUNT(*) AS n FROM players GROUP BY region HAVING k = 'x'")).Count);
        Assert.AreEqual(0, (await Query(database, executor, dbname,
            "SELECT 'x' AS k, region, COUNT(*) AS n FROM players GROUP BY region HAVING k = 'y'")).Count);
    }

    [Test]
    public async Task GroupRowsAndTotalRowUnderUnionAll()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        CollectionAssert.AreEquivalent(
            new[] { "region|north|2", "region|south|1", "region|west|1", "all|NULL|4" },
            Lines(await Query(database, executor, dbname,
                "SELECT 'region' AS kind, region, COUNT(*) AS n FROM players GROUP BY region " +
                "UNION ALL SELECT 'all', NULL, COUNT(*) FROM players")));
    }

    [Test]
    public async Task DerivedTableCteViewInsertSelectAndCreateTableAs()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        CollectionAssert.AreEqual(
            new[] { "d|north|2" },
            Lines(await Query(database, executor, dbname,
                "SELECT t.kind, t.region, t.n FROM (SELECT 'd' AS kind, region, COUNT(*) AS n FROM players GROUP BY region) t WHERE t.n > 1")));

        CollectionAssert.AreEqual(
            new[] { "c|north|2", "c|south|1", "c|west|1" },
            Lines(await Query(database, executor, dbname,
                "WITH t AS (SELECT 'c' AS kind, region, COUNT(*) AS n FROM players GROUP BY region) SELECT kind, region, n FROM t ORDER BY region")));

        await Exec(database, executor, dbname, "CREATE VIEW by_region AS SELECT 'v' AS kind, region, COUNT(*) AS n FROM players GROUP BY region", ddl: true);
        CollectionAssert.AreEqual(
            new[] { "v|north|2", "v|south|1", "v|west|1" },
            Lines(await Query(database, executor, dbname, "SELECT kind, region, n FROM by_region ORDER BY region")));

        await Exec(database, executor, dbname, "CREATE TABLE summary (region string(16) primary key, kind string(16), n int64)", ddl: true);
        await Exec(database, executor, dbname, "INSERT INTO summary (kind, region, n) SELECT 'i', region, COUNT(*) FROM players GROUP BY region", ddl: false);
        CollectionAssert.AreEqual(
            new[] { "i|north|2", "i|south|1", "i|west|1" },
            Lines(await Query(database, executor, dbname, "SELECT kind, region, n FROM summary ORDER BY region")));

        await Exec(database, executor, dbname, "CREATE TABLE copied AS SELECT 'a' AS kind, region, COUNT(*) AS n FROM players GROUP BY region", ddl: true);
        CollectionAssert.AreEqual(
            new[] { "a|north|2", "a|south|1", "a|west|1" },
            Lines(await Query(database, executor, dbname, "SELECT kind, region, n FROM copied ORDER BY region")));
    }

    [TestCase("SELECT 'x' AS k, score, COUNT(*) FROM players GROUP BY region")]
    [TestCase("SELECT 'x' || region AS k, COUNT(*) FROM players GROUP BY id")]
    [TestCase("SELECT upper(region) AS r, COUNT(*) FROM players GROUP BY id")]
    [TestCase("SELECT *, COUNT(*) FROM players GROUP BY region")]
    public async Task ColumnOutsideTheGroupKeys_IsStillRefused(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await Query(database, executor, dbname, sql))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code, sql);
        Assert.AreEqual("Non-aggregate projection must appear in GROUP BY", ex.Message, sql);
    }

    // A subquery reads no column of this query by itself, but a correlated one reads a column of
    // each row. The subquery stage refuses it in a grouped select list.
    [TestCase("SELECT (SELECT MAX(z.zone) FROM zones z WHERE z.region = p.region) AS zone, COUNT(*) AS n FROM players p GROUP BY p.region")]
    [TestCase("SELECT EXISTS (SELECT 1 FROM zones z WHERE z.region = p.region) AS zoned, COUNT(*) AS n FROM players p GROUP BY p.region")]
    public async Task CorrelatedSubqueryInTheSelectList_IsStillRefused(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await Query(database, executor, dbname, sql))!;

        StringAssert.Contains("in the select list of a query that groups or aggregates", ex.Message, sql);
    }

    [TestCase("default")]
    [TestCase("spill")]
    [TestCase("nospill")]
    public async Task AliasWithTheNameOfAColumn_CompoundReadsTheColumn(string mode)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(mode);

        // A constant takes the name of the group key, before and after the compound item.
        CollectionAssert.AreEqual(
            new[] { "x|north-2", "x|south-1", "x|west-1" },
            Lines(await Query(database, executor, dbname,
                "SELECT 'x' AS region, region || '-' || CAST(COUNT(*) AS string) AS label FROM players GROUP BY region ORDER BY label")),
            mode);

        CollectionAssert.AreEqual(
            new[] { "north-2|x", "south-1|x", "west-1|x" },
            Lines(await Query(database, executor, dbname,
                "SELECT region || '-' || CAST(COUNT(*) AS string) AS label, 'x' AS region FROM players GROUP BY region ORDER BY label")),
            mode);

        // An aggregate and a group expression take the name too.
        CollectionAssert.AreEqual(
            new[] { "2|north-2", "1|south-1", "1|west-1" },
            Lines(await Query(database, executor, dbname,
                "SELECT COUNT(*) AS region, region || '-' || CAST(COUNT(*) AS string) AS label FROM players GROUP BY region ORDER BY label")),
            mode);

        CollectionAssert.AreEqual(
            new[] { "NORTH|north-2", "SOUTH|south-1", "WEST|west-1" },
            Lines(await Query(database, executor, dbname,
                "SELECT upper(region) AS region, region || '-' || CAST(COUNT(*) AS string) AS label FROM players GROUP BY upper(region), region ORDER BY label")),
            mode);

        // The same name with one value: the key itself next to the compound item.
        CollectionAssert.AreEqual(
            new[] { "north|north-2", "south|south-1", "west|west-1" },
            Lines(await Query(database, executor, dbname,
                "SELECT region, region || '-' || CAST(COUNT(*) AS string) AS label FROM players GROUP BY region ORDER BY label")),
            mode);
    }
}
