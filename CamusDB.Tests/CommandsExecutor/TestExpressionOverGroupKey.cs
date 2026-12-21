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
/// A grouped SELECT may carry a select-list item that is an expression over its group keys, such as
/// <c>v + 1</c> with <c>GROUP BY v</c>, or that holds a <c>GROUP BY</c> expression inside it, such as
/// <c>(score + 1) * 2</c> with <c>GROUP BY score + 1</c>. Each group then has one value for the item, as
/// in PostgreSQL. An item that reads a column outside the group keys is still refused.
///
/// <para>The statements run on three engines: the default one, one that spills from the second group,
/// and one with spill off. <c>players.region</c> is NOT NULL and indexed, so GROUP BY region takes the
/// streaming path; GROUP BY score has no index and takes the hash path.</para>
/// </summary>
public sealed class TestExpressionOverGroupKey : SharedNodeBaseTest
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
        ColumnType.Date => value.IsoValue!,
        _ => value.ToString(),
    };

    [TestCase("default")]
    [TestCase("spill")]
    [TestCase("nospill")]
    public async Task ExpressionOverAGroupColumn(string mode)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(mode);

        // Streaming path: region is NOT NULL and indexed.
        CollectionAssert.AreEquivalent(
            new[] { "NORTH|2", "SOUTH|1", "WEST|1" },
            Lines(await Query(database, executor, dbname, "SELECT upper(region) AS r, COUNT(*) AS n FROM players GROUP BY region")),
            mode);

        // Hash path, with a NULL group.
        CollectionAssert.AreEquivalent(
            new[] { "11|2", "21|1", "NULL|1" },
            Lines(await Query(database, executor, dbname, "SELECT score + 1 AS s, COUNT(*) AS n FROM players GROUP BY score")),
            mode);

        // No aggregate, as in the PostgreSQL example SELECT v + 1 FROM d GROUP BY v.
        CollectionAssert.AreEquivalent(
            new[] { "20", "40", "NULL" },
            Lines(await Query(database, executor, dbname, "SELECT score * 2 FROM players GROUP BY score")),
            mode);

        // The group key next to an expression over it, and a cast.
        CollectionAssert.AreEquivalent(
            new[] { "north|north!|2", "south|south!|1", "west|west!|1" },
            Lines(await Query(database, executor, dbname,
                "SELECT region, region || '!' AS shout, CAST(COUNT(*) AS string) AS n FROM players GROUP BY region")),
            mode);

        // An expression over two group keys.
        CollectionAssert.AreEquivalent(
            new[] { "north:10|1", "north:20|1", "south:10|1", "NULL|1" },
            Lines(await Query(database, executor, dbname,
                "SELECT region || ':' || CAST(score AS string) AS k, COUNT(*) AS n FROM players GROUP BY region, score")),
            mode);

        // An empty input has no group, so it has no row.
        Assert.AreEqual(0, (await Query(database, executor, dbname, "SELECT upper(region), COUNT(*) FROM nobody GROUP BY region")).Count, mode);
    }

    /// <summary>
    /// A part of the item that matches a GROUP BY expression is grouped, so the columns inside it are
    /// grouped, as in PostgreSQL. A column that is only inside the group expression is not a group key.
    /// </summary>
    [TestCase("default")]
    [TestCase("spill")]
    [TestCase("nospill")]
    public async Task ExpressionOverAGroupExpression(string mode)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(mode);

        CollectionAssert.AreEquivalent(
            new[] { "22|2", "42|1", "NULL|1" },
            Lines(await Query(database, executor, dbname,
                "SELECT (score + 1) * 2 AS doubled, COUNT(*) AS n FROM players GROUP BY score + 1")),
            mode);

        // The same with an aggregate in the item.
        CollectionAssert.AreEquivalent(
            new[] { "22", "21", "NULL" },
            Lines(await Query(database, executor, dbname,
                "SELECT (score + 1) * COUNT(*) AS t FROM players GROUP BY score + 1")),
            mode);

        CollectionAssert.AreEquivalent(
            new[] { "N|2", "S|1", "W|1" },
            Lines(await Query(database, executor, dbname,
                "SELECT substring(upper(region), 1, 1) AS initial, COUNT(*) AS n FROM players GROUP BY upper(region)")),
            mode);

        // A monthly report: the group key is the month, and the item formats it.
        await Exec(database, executor, dbname, "CREATE TABLE events (id int64 primary key, ts datetime)", ddl: true);
        await Exec(database, executor, dbname,
            "INSERT INTO events (id, ts) VALUES (1, '2012-09-01 16:00:30'), (2, '2012-09-15 10:00'), (3, '2012-11-02 08:00')",
            ddl: false);

        CollectionAssert.AreEqual(
            new[] { "2012-09|2", "2012-11|1" },
            Lines(await Query(database, executor, dbname,
                "SELECT to_char(date_trunc('month', ts), 'YYYY-MM') AS month, COUNT(*) AS n " +
                "FROM events GROUP BY date_trunc('month', ts) ORDER BY month")),
            mode);
    }

    /// <summary>
    /// The statement of the report: a series of months, an outer join to the events, and the month as a
    /// date next to the count of its events.
    /// </summary>
    [TestCase("default")]
    [TestCase("spill")]
    [TestCase("nospill")]
    public async Task MonthSeriesJoinedToEvents(string mode)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(mode);

        CollectionAssert.AreEqual(
            new[] { "2012-09-01|2", "2012-10-01|0", "2012-11-01|1" },
            Lines(await Query(database, executor, dbname,
                "SELECT m::date AS month, count(o.ts) AS total " +
                "FROM generate_series(timestamp '2012-09-01', timestamp '2012-11-01', interval '1 month') AS m " +
                "LEFT JOIN (VALUES (timestamp '2012-09-01 16:00:30'), ('2012-09-15 10:00'), ('2012-11-02 08:00')) AS o(ts) " +
                "ON date_trunc('month', o.ts) = m " +
                "GROUP BY m ORDER BY m")),
            mode);
    }

    [TestCase("default")]
    [TestCase("spill")]
    [TestCase("nospill")]
    public async Task JoinGroupsThroughThePostScanPipeline(string mode)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(mode);

        CollectionAssert.AreEquivalent(
            new[] { "NORTH|10|2", "SOUTH|20|1", "WEST|20|1" },
            Lines(await Query(database, executor, dbname,
                "SELECT upper(p.region) AS r, z.zone * 10 AS zz, COUNT(*) AS n " +
                "FROM players p JOIN zones z ON p.region = z.region GROUP BY p.region, z.zone")),
            mode);
    }

    [Test]
    public async Task OrderByHavingAndLimit()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        CollectionAssert.AreEqual(
            new[] { "WEST|1", "SOUTH|1" },
            Lines(await Query(database, executor, dbname,
                "SELECT upper(region) AS r, COUNT(*) AS n FROM players GROUP BY region ORDER BY r DESC LIMIT 2")));

        // The sort key is the group key, which the select list does not hold.
        CollectionAssert.AreEqual(
            new[] { "NORTH", "SOUTH", "WEST" },
            Lines(await Query(database, executor, dbname, "SELECT upper(region) AS r FROM players GROUP BY region ORDER BY region")));

        // A position that names the expression.
        CollectionAssert.AreEqual(
            new[] { "west!", "south!", "north!" },
            Lines(await Query(database, executor, dbname, "SELECT region || '!' FROM players GROUP BY region ORDER BY 1 DESC")));

        // The largest group first, cut to one row.
        CollectionAssert.AreEqual(
            new[] { "NORTH|2" },
            Lines(await Query(database, executor, dbname,
                "SELECT upper(region) AS r, COUNT(*) AS n FROM players GROUP BY region ORDER BY n DESC LIMIT 1")));

        CollectionAssert.AreEqual(
            new[] { "NORTH|2" },
            Lines(await Query(database, executor, dbname,
                "SELECT upper(region) AS r, COUNT(*) AS n FROM players GROUP BY region HAVING COUNT(*) > 1")));
    }

    [Test]
    public async Task ParameterInTheExpression()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        // Two executions with different values: the second must not reuse the value of the first.
        foreach (long step in new long[] { 1, 5 })
        {
            List<QueryResultRow> rows = await Query(database, executor, dbname,
                "SELECT score + @step AS s, COUNT(*) AS n FROM players WHERE score IS NOT NULL GROUP BY score ORDER BY s",
                new() { { "@step", new ColumnValue(ColumnType.Integer64, step) } });

            CollectionAssert.AreEqual(new[] { $"{10 + step}|2", $"{20 + step}|1" }, Lines(rows));
        }
    }

    [Test]
    public async Task WindowFunctionOverTheGroups()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        CollectionAssert.AreEqual(
            new[] { "11|1", "21|2" },
            Lines(await Query(database, executor, dbname,
                "SELECT score + 1 AS s, ROW_NUMBER() OVER (ORDER BY score) AS rn " +
                "FROM players WHERE score IS NOT NULL GROUP BY score ORDER BY s")));
    }

    [Test]
    public async Task DerivedTableCteAndView()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        CollectionAssert.AreEqual(
            new[] { "NORTH|2" },
            Lines(await Query(database, executor, dbname,
                "SELECT t.r, t.n FROM (SELECT upper(region) AS r, COUNT(*) AS n FROM players GROUP BY region) t WHERE t.n > 1")));

        CollectionAssert.AreEqual(
            new[] { "NORTH|2", "SOUTH|1", "WEST|1" },
            Lines(await Query(database, executor, dbname,
                "WITH t AS (SELECT upper(region) AS r, COUNT(*) AS n FROM players GROUP BY region) SELECT r, n FROM t ORDER BY r")));

        await Exec(database, executor, dbname,
            "CREATE VIEW by_region AS SELECT upper(region) AS r, COUNT(*) AS n FROM players GROUP BY region", ddl: true);
        CollectionAssert.AreEqual(
            new[] { "NORTH|2", "SOUTH|1", "WEST|1" },
            Lines(await Query(database, executor, dbname, "SELECT r, n FROM by_region ORDER BY r")));
    }

    /// <summary>
    /// An alias with the name of the group column names the output cell. The expression and a compound
    /// item next to it read the column.
    /// </summary>
    [TestCase("default")]
    [TestCase("spill")]
    [TestCase("nospill")]
    public async Task AliasWithTheNameOfTheGroupColumn(string mode)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(mode);

        CollectionAssert.AreEquivalent(
            new[] { "11|20", "21|20", "NULL|NULL" },
            Lines(await Query(database, executor, dbname,
                "SELECT score + 1 AS score, score * COUNT(*) AS t FROM players GROUP BY score")),
            mode);
    }

    [TestCase("SELECT score + id FROM players GROUP BY score")]
    [TestCase("SELECT upper(region) FROM players GROUP BY score")]
    [TestCase("SELECT score FROM players GROUP BY score + 1")]
    [TestCase("SELECT score * 2 FROM players GROUP BY score + 1")]
    [TestCase("SELECT region || CAST(id AS string), COUNT(*) FROM players GROUP BY region")]
    [TestCase("SELECT CASE WHEN score > 5 THEN id ELSE 0 END FROM players GROUP BY score")]
    [TestCase("SELECT p.score + 1 FROM players p GROUP BY score")]
    public async Task ColumnOutsideTheGroupKeys_IsStillRefused(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await Query(database, executor, dbname, sql))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code, sql);
        Assert.AreEqual("Non-aggregate projection must appear in GROUP BY", ex.Message, sql);
    }

    [TestCase("SELECT id + COUNT(*) FROM players GROUP BY region", "id")]
    [TestCase("SELECT score * COUNT(*) FROM players GROUP BY score + 1", "score")]
    public async Task CompoundItemWithAColumnOutsideTheGroupKeys_IsStillRefused(string sql, string column)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await Query(database, executor, dbname, sql))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code, sql);
        Assert.AreEqual($"Column '{column}' must appear in the GROUP BY clause or be used in an aggregate function", ex.Message, sql);
    }
}
