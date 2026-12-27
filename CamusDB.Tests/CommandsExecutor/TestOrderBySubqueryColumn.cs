/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The statements and the tables that <see cref="TestOrderBySubqueryColumn"/> and
/// <see cref="TestOrderBySubqueryColumnCluster"/> share. Each expected result was measured on PostgreSQL 16
/// with the same rows.
///
/// <para>The tables: <c>d(id, g, v)</c> = (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'c', 40) and
/// <c>r(id, d_id, w)</c> = (1, 1, 5), (2, 1, 6), (3, 3, 1), (4, 3, 2), (5, 3, 3), (6, 4, 50). The count of
/// <c>r</c> for the rows of <c>d</c> is 2, 0, 3, 1, so an order by that count is not the order of a scan.</para>
/// </summary>
internal static class SubqueryColumnOrder
{
    /// <summary>The correlated count that most statements sort by.</summary>
    internal const string Count = "(SELECT COUNT(*) FROM r WHERE r.d_id = d.id)";

    internal static async Task CreateTables(DatabaseDescriptor database, CommandExecutor executor, string dbname)
    {
        await Commit(database, executor, dbname, "CREATE TABLE d (id INT64 PRIMARY KEY, g STRING, v INT64)", ddl: true);
        await Commit(database, executor, dbname, "CREATE TABLE r (id INT64 PRIMARY KEY, d_id INT64, w INT64)", ddl: true);
        await Commit(database, executor, dbname, "INSERT INTO d (id, g, v) VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'c', 40)");
        await Commit(database, executor, dbname, "INSERT INTO r (id, d_id, w) VALUES (1, 1, 5), (2, 1, 6), (3, 3, 1), (4, 3, 2), (5, 3, 3), (6, 4, 50)");
    }

    internal static async Task Commit(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql, bool ddl = false)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();

        if (ddl)
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));
        else
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

        await database.Transactions.CommitAsync(tx);
    }

    internal static async Task<List<QueryResultRow>> Query(
        DatabaseDescriptor database,
        CommandExecutor executor,
        string dbname,
        string sql,
        Dictionary<string, ColumnValue>? parameters = null,
        QuerySchemaHolder? schema = null)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, dbname, sql, parameters), schemaOut: schema);

            return await cursor.ToListAsync();
        }
        finally
        {
            await database.Transactions.RollbackAsync(tx);
        }
    }

    /// <summary>The rows in the order the query returned them: cells joined with <c>|</c>, rows with <c> ; </c>.</summary>
    internal static async Task<string> Rows(
        DatabaseDescriptor database,
        CommandExecutor executor,
        string dbname,
        string sql,
        Dictionary<string, ColumnValue>? parameters = null) =>
        Render(await Query(database, executor, dbname, sql, parameters));

    internal static string Render(IEnumerable<QueryResultRow> rows) =>
        string.Join(" ; ", rows.Select(row => string.Join("|", row.Row.Values.Select(Render))));

    private static string Render(ColumnValue value) => value.Type switch
    {
        ColumnType.Null => "",
        ColumnType.Integer64 => value.LongValue.ToString(CultureInfo.InvariantCulture),
        ColumnType.Bool => value.BoolValue ? "t" : "f",
        _ => value.StrValue ?? "",
    };

    /// <summary>The position form and the alias form, over an uncorrelated and a correlated subquery.</summary>
    internal static readonly object[] PositionAndAlias =
    [
        new object[] { "SELECT id, (SELECT COUNT(*) FROM r) AS n FROM d ORDER BY n, id DESC", "4|6 ; 3|6 ; 2|6 ; 1|6" },
        new object[] { "SELECT id, (SELECT COUNT(*) FROM r) AS n FROM d ORDER BY 2, id DESC", "4|6 ; 3|6 ; 2|6 ; 1|6" },
        new object[] { "SELECT id, (SELECT COUNT(*) FROM r) AS n FROM d ORDER BY n, id DESC LIMIT 2", "4|6 ; 3|6" },
        new object[] { "SELECT id, (SELECT COUNT(*) FROM r) AS n FROM d ORDER BY 2, 1 DESC LIMIT 2", "4|6 ; 3|6" },
        new object[] { $"SELECT id, {Count} AS n FROM d ORDER BY n", "2|0 ; 4|1 ; 1|2 ; 3|3" },
        new object[] { $"SELECT id, {Count} AS n FROM d ORDER BY 2", "2|0 ; 4|1 ; 1|2 ; 3|3" },
        new object[] { $"SELECT id, {Count} AS n FROM d ORDER BY n DESC", "3|3 ; 1|2 ; 4|1 ; 2|0" },
        new object[] { $"SELECT id, {Count} AS n FROM d ORDER BY 2 DESC", "3|3 ; 1|2 ; 4|1 ; 2|0" },
        new object[] { $"SELECT id, {Count} AS n FROM d ORDER BY n LIMIT 2", "2|0 ; 4|1" },
        new object[] { $"SELECT id, {Count} AS n FROM d ORDER BY 2 LIMIT 2", "2|0 ; 4|1" },
        new object[] { $"SELECT id, {Count} AS n FROM d ORDER BY n DESC LIMIT 2 OFFSET 1", "1|2 ; 4|1" },
        new object[] { $"SELECT id, {Count} AS n FROM d ORDER BY 2 DESC LIMIT 2 OFFSET 1", "1|2 ; 4|1" },
    ];
}

/// <summary>
/// ORDER BY can name a select-list column that holds a subquery, by its alias or by its position, and the rows
/// come in the order of the projected value. A correlated subquery runs once for each row: the sort computes it
/// and the projection reads that value. A subquery written in the ORDER BY itself is refused.
/// </summary>
[TestFixture]
internal sealed class TestOrderBySubqueryColumn : BaseTest
{
    private const string Count = SubqueryColumnOrder.Count;

    private static readonly object[] PositionAndAlias = SubqueryColumnOrder.PositionAndAlias;

    private async Task<(string dbname, DatabaseDescriptor database, CommandExecutor executor)> CreateTables(CamusDBOptions? options = null)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = options is null
            ? await CreateDatabase()
            : await CreateDatabase(options);

        await SubqueryColumnOrder.CreateTables(database, executor, dbname);
        return (dbname, database, executor);
    }

    private async Task AssertRows(string sql, string expected, CamusDBOptions? options = null)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables(options);

        Assert.That(await SubqueryColumnOrder.Rows(database, executor, dbname, sql), Is.EqualTo(expected));
    }

    [TestCaseSource(nameof(PositionAndAlias))]
    public Task PositionAndAlias_NameTheSameColumn(string sql, string expected) => AssertRows(sql, expected);

    /// <summary>The same statements with a buffer of one row, so the sort goes through its spill files.</summary>
    [TestCaseSource(nameof(PositionAndAlias))]
    public Task PositionAndAlias_NameTheSameColumn_WhenTheSortSpills(string sql, string expected) =>
        AssertRows(sql, expected, Options with { SpillEnabled = true, ForceSpillThresholdRows = 1 });

    [TestCase($"SELECT {Count}, id FROM d ORDER BY 1 DESC", "3|3 ; 2|1 ; 1|4 ; 0|2")]
    [TestCase("SELECT id, (SELECT r.w AS s FROM r WHERE r.d_id = d.id ORDER BY r.w DESC LIMIT 1) FROM d WHERE id <> 2 ORDER BY s", "3|3 ; 1|6 ; 4|50")]
    [TestCase("SELECT id, (SELECT r.w AS id FROM r WHERE r.d_id = d.id ORDER BY r.w DESC LIMIT 1) FROM d WHERE id <> 2 ORDER BY 2", "3|3 ; 1|6 ; 4|50")]
    public Task Subquery_WithNoAliasOfItsOwn_Sorts(string sql, string expected) => AssertRows(sql, expected);

    [TestCase($"SELECT id, {Count} * -1 AS n FROM d ORDER BY n", "3|-3 ; 1|-2 ; 4|-1 ; 2|0")]
    [TestCase("SELECT id, COALESCE((SELECT MAX(w) FROM r WHERE r.d_id = d.id), 4) AS n FROM d ORDER BY 2", "3|3 ; 2|4 ; 1|6 ; 4|50")]
    [TestCase("SELECT id, EXISTS (SELECT 1 FROM r WHERE r.d_id = d.id AND r.w > 4) AS e FROM d ORDER BY e, id", "2|f ; 3|f ; 1|t ; 4|t")]
    [TestCase("SELECT id, 3 IN (SELECT w FROM r WHERE r.d_id = d.id) AS e FROM d ORDER BY 2 DESC, id DESC", "3|t ; 4|f ; 2|f ; 1|f")]
    [TestCase($"SELECT id, CASE WHEN id = 3 THEN -1 ELSE {Count} END AS n FROM d ORDER BY n", "3|-1 ; 2|0 ; 4|1 ; 1|2")]
    public Task Expression_OverASubquery_Sorts(string sql, string expected) => AssertRows(sql, expected);

    [TestCase($"SELECT *, {Count} AS n FROM d ORDER BY n", "2|b|20|0 ; 4|c|40|1 ; 1|a|10|2 ; 3|a|30|3")]
    [TestCase($"SELECT *, {Count} AS n FROM d ORDER BY 4 DESC", "3|a|30|3 ; 1|a|10|2 ; 4|c|40|1 ; 2|b|20|0")]
    [TestCase("SELECT *, (SELECT COUNT(*) FROM r) AS n FROM d ORDER BY 4, 1 DESC", "4|c|40|6 ; 3|a|30|6 ; 2|b|20|6 ; 1|a|10|6")]
    [TestCase($"SELECT * FROM (SELECT *, {Count} AS n FROM d ORDER BY n LIMIT 3) y ORDER BY y.id", "1|a|10|2 ; 2|b|20|0 ; 4|c|40|1")]
    [TestCase(
        $"SELECT z.*, (SELECT MIN(w) FROM r WHERE r.d_id = z.id) AS m FROM (SELECT *, {Count} AS n FROM d ORDER BY n DESC LIMIT 3) z ORDER BY m",
        "3|a|30|3|1 ; 1|a|10|2|5 ; 4|c|40|1|50")]
    public Task Star_BesideASubquery_PutsOutNoExtraColumn(string sql, string expected) => AssertRows(sql, expected);

    [TestCase(
        $"SELECT g, {Count} AS n, (SELECT MIN(w) FROM r WHERE r.d_id = d.id) AS m FROM d WHERE id <> 2 ORDER BY g, n DESC, m",
        "a|3|1 ; a|2|5 ; c|1|50")]
    [TestCase($"SELECT id, {Count} AS n FROM d ORDER BY n, 2 DESC, id", "2|0 ; 4|1 ; 1|2 ; 3|3")]
    public Task SeveralKeys_Sort(string sql, string expected) => AssertRows(sql, expected);

    [TestCase($"SELECT DISTINCT g, {Count} AS n FROM d ORDER BY 2", "b|0 ; c|1 ; a|2 ; a|3")]
    [TestCase($"SELECT DISTINCT g, {Count} AS n FROM d ORDER BY n LIMIT 2", "b|0 ; c|1")]
    [TestCase("SELECT DISTINCT g, (SELECT COUNT(*) FROM r) AS n FROM d ORDER BY 2, 1 DESC", "c|6 ; b|6 ; a|6")]
    [TestCase("SELECT COUNT(*) AS c, (SELECT COUNT(*) FROM r) AS n FROM d ORDER BY 2", "4|6")]
    [TestCase("SELECT id, (SELECT COUNT(*) FROM r) AS n, row_number() OVER (ORDER BY id DESC) FROM d ORDER BY 2, 3", "4|6|1 ; 3|6|2 ; 2|6|3 ; 1|6|4")]
    public Task DistinctAggregateAndWindowQueries_Sort(string sql, string expected) => AssertRows(sql, expected);

    /// <summary>
    /// Two output columns have one name, and the position names the second one. A scalar subquery takes the name
    /// of its inner column, so it can repeat a name with no alias in the select list. The second column orders
    /// the rows, also in a query that sorts its output rows and with no subquery in the statement.
    /// </summary>
    [TestCase(
        "SELECT DISTINCT id, (SELECT r.w AS id FROM r WHERE r.d_id = d.id ORDER BY r.w DESC LIMIT 1) FROM d WHERE id <> 2 ORDER BY 2",
        "3|3 ; 1|6 ; 4|50")]
    [TestCase($"SELECT DISTINCT id AS a, {Count} AS a FROM d ORDER BY 2 DESC LIMIT 2", "3|3 ; 1|2")]
    [TestCase("SELECT DISTINCT id, id * 0 - (SELECT 1) AS id FROM d ORDER BY 2, 1 DESC", "4|-1 ; 3|-1 ; 2|-1 ; 1|-1")]
    [TestCase(
        "SELECT DISTINCT *, (SELECT 0 - r.w AS id FROM r WHERE r.id = d.id) FROM d ORDER BY 4",
        "2|b|20|-6 ; 1|a|10|-5 ; 4|c|40|-2 ; 3|a|30|-1")]
    [TestCase("SELECT DISTINCT *, 0 - id AS id FROM d ORDER BY 4", "4|c|40|-4 ; 3|a|30|-3 ; 2|b|20|-2 ; 1|a|10|-1")]
    [TestCase("SELECT DISTINCT id, 0 - id AS id FROM d ORDER BY 2", "4|-4 ; 3|-3 ; 2|-2 ; 1|-1")]
    [TestCase("SELECT DISTINCT w, d_id AS w FROM r ORDER BY 2 DESC, 1", "50|4 ; 1|3 ; 2|3 ; 3|3 ; 5|1 ; 6|1")]
    [TestCase("SELECT DISTINCT a.id, b.id FROM d a JOIN d b ON a.g = b.g ORDER BY 2 DESC, 1", "4|4 ; 1|3 ; 3|3 ; 2|2 ; 1|1 ; 3|1")]
    [TestCase("SELECT g, 0 - COUNT(*) AS g FROM d GROUP BY g ORDER BY 2 DESC, 1 DESC", "c|-1 ; b|-1 ; a|-2")]
    [TestCase("SELECT g, 0 - MAX(v) AS g FROM d GROUP BY g ORDER BY 2 LIMIT 2", "c|-40 ; a|-30")]
    [TestCase("SELECT g, 0 - MAX(v) AS g FROM d GROUP BY g HAVING SUM(id) > 1 ORDER BY 2", "c|-40 ; a|-30 ; b|-20")]
    public Task Position_NamesTheSecondColumnOfARepeatedName(string sql, string expected) => AssertRows(sql, expected);

    [TestCase(
        "SELECT a.id, b.id, (SELECT COUNT(*) FROM r WHERE r.d_id = b.id) AS n FROM d a JOIN d b ON a.g = b.g ORDER BY n, a.id",
        "2|2|0 ; 4|4|1 ; 1|1|2 ; 3|1|2 ; 1|3|3 ; 3|3|3")]
    [TestCase(
        "SELECT a.id, b.id, (SELECT COUNT(*) FROM r WHERE r.d_id = b.id) AS n FROM d a JOIN d b ON a.g = b.g ORDER BY 3 DESC, a.id DESC LIMIT 3",
        "3|3|3 ; 1|3|3 ; 3|1|2")]
    [TestCase(
        "SELECT d.id, w, (SELECT MAX(q.w) FROM r q WHERE q.d_id = d.id) AS m FROM d JOIN r ON r.d_id = d.id ORDER BY m, w DESC",
        "3|3|3 ; 3|2|3 ; 3|1|3 ; 1|6|6 ; 1|5|6 ; 4|50|50")]
    [TestCase("SELECT x.id, (SELECT COUNT(*) FROM r WHERE r.d_id = x.id) AS n FROM (SELECT id FROM d WHERE id > 1) x ORDER BY n", "2|0 ; 4|1 ; 3|3")]
    [TestCase(
        "SELECT x.g, (SELECT COUNT(*) FROM r WHERE r.d_id = x.m) AS n FROM (SELECT g, MAX(id) AS m FROM d GROUP BY g) x ORDER BY 2",
        "b|0 ; c|1 ; a|3")]
    [TestCase("SELECT id, (SELECT COUNT(*) FROM d o WHERE o.v < x.v) AS older FROM d x ORDER BY older DESC", "4|3 ; 3|2 ; 2|1 ; 1|0")]
    [TestCase($"SELECT y.id FROM (SELECT id, {Count} AS n FROM d ORDER BY 2 LIMIT 2) y ORDER BY y.id", "2 ; 4")]
    [TestCase($"WITH c AS (SELECT id, {Count} AS n FROM d ORDER BY 2 DESC LIMIT 2) SELECT id FROM c ORDER BY id", "1 ; 3")]
    [TestCase($"SELECT id, {Count} AS n FROM d WHERE {Count} > 0 ORDER BY 2", "4|1 ; 1|2 ; 3|3")]
    [TestCase($"SELECT id FROM d WHERE id IN (SELECT q.id FROM (SELECT id, {Count} AS n FROM d ORDER BY 2 LIMIT 2) q) ORDER BY id", "2 ; 4")]
    [TestCase(
        "SELECT id, (SELECT (SELECT COUNT(*) FROM r r2 WHERE r2.d_id = d.id) FROM r r1 WHERE r1.d_id = d.id ORDER BY 1 LIMIT 1) AS n FROM d WHERE id <> 2 ORDER BY n",
        "4|1 ; 1|2 ; 3|3")]
    public Task JoinsDerivedTablesAndNestedQueries_Sort(string sql, string expected) => AssertRows(sql, expected);

    [TestCase($"SELECT id, {Count} AS n, row_number() OVER (ORDER BY id DESC) AS rn FROM d ORDER BY n", "2|0|3 ; 4|1|1 ; 1|2|4 ; 3|3|2")]
    [TestCase($"SELECT id, {Count} AS n, row_number() OVER (ORDER BY id DESC) AS rn FROM d ORDER BY 2 DESC, 3", "3|3|2 ; 1|2|4 ; 4|1|1 ; 2|0|3")]
    [TestCase($"SELECT *, {Count} AS n, row_number() OVER (ORDER BY v) AS rn FROM d ORDER BY 4 DESC LIMIT 2", "3|a|30|3|3 ; 1|a|10|2|1")]
    [TestCase($"SELECT id, row_number() OVER (ORDER BY v) + {Count} * 10 AS n FROM d ORDER BY 2", "2|2 ; 4|14 ; 1|21 ; 3|33")]
    [TestCase(
        "SELECT a.id, l.w, (SELECT MIN(w) FROM r WHERE r.d_id = a.id) AS n FROM d a, LATERAL (SELECT r.w, (SELECT COUNT(*) FROM r z WHERE z.w < r.w) AS k FROM r WHERE r.d_id = a.id ORDER BY k DESC LIMIT 1) l ORDER BY 3",
        "3|3|1 ; 1|6|5 ; 4|50|50")]
    [TestCase(
        "SELECT a.id, b.id, (SELECT COUNT(*) FROM r WHERE r.d_id = b.id) AS n FROM d a LEFT JOIN d b ON b.id = a.id + 2 ORDER BY 3 DESC, 1",
        "1|3|3 ; 2|4|1 ; 3||0 ; 4||0")]
    [TestCase($"SELECT id, {Count} AS n FROM d UNION ALL SELECT 9, 9 ORDER BY 2 DESC", "9|9 ; 3|3 ; 1|2 ; 4|1 ; 2|0")]
    public Task WindowLateralOuterJoinAndSetOperationQueries_Sort(string sql, string expected) => AssertRows(sql, expected);

    /// <summary>The join and the star forms again, with a sort buffer of one row.</summary>
    [TestCase(
        "SELECT d.id, w, (SELECT MAX(q.w) FROM r q WHERE q.d_id = d.id) AS m FROM d JOIN r ON r.d_id = d.id ORDER BY m, w DESC",
        "3|3|3 ; 3|2|3 ; 3|1|3 ; 1|6|6 ; 1|5|6 ; 4|50|50")]
    [TestCase(
        "SELECT x.g, (SELECT COUNT(*) FROM r WHERE r.d_id = x.m) AS n FROM (SELECT g, MAX(id) AS m FROM d GROUP BY g) x ORDER BY 2",
        "b|0 ; c|1 ; a|3")]
    [TestCase($"SELECT *, {Count} AS n FROM d ORDER BY 4 DESC", "3|a|30|3 ; 1|a|10|2 ; 4|c|40|1 ; 2|b|20|0")]
    [TestCase($"SELECT *, {Count} AS n FROM d ORDER BY 4 DESC LIMIT 3", "3|a|30|3 ; 1|a|10|2 ; 4|c|40|1")]
    public Task SpilledSort_KeepsTheSubqueryValues(string sql, string expected) =>
        AssertRows(sql, expected, Options with { SpillEnabled = true, ForceSpillThresholdRows = 1 });

    [Test]
    public async Task Star_ReportsTheColumnsOfTheTableAndTheSubquery()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        QuerySchemaHolder schema = new();
        List<QueryResultRow> rows = await SubqueryColumnOrder.Query(database, executor, dbname, $"SELECT *, {Count} AS n FROM d ORDER BY n", schema: schema);

        Assert.That(schema.Schema.Select(column => column.Name), Is.EqualTo(new[] { "id", "g", "v", "n" }));
        Assert.That(rows.Select(row => row.Row.Keys), Is.All.EqualTo(new[] { "id", "g", "v", "n" }));
    }

    [Test]
    public async Task Parameters_InTheSubquery_ReachTheSort()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        Dictionary<string, ColumnValue> parameters = new() { ["@min"] = new ColumnValue(ColumnType.Integer64, 3) };

        Assert.That(
            await SubqueryColumnOrder.Rows(database, executor, dbname,
                "SELECT id, (SELECT COUNT(*) FROM r WHERE r.d_id = d.id AND r.w >= @min) AS n FROM d ORDER BY 2 DESC, id", parameters),
            Is.EqualTo("1|2 ; 3|1 ; 4|1 ; 2|0"));
    }

    /// <summary>
    /// The body runs once for each of the four rows, also with a LIMIT, and no run or kept result serves the
    /// projection: the value comes from the sort.
    /// </summary>
    [TestCase($"SELECT id, {Count} AS n FROM d ORDER BY n")]
    [TestCase($"SELECT id, {Count} AS n FROM d ORDER BY 2 LIMIT 3")]
    [TestCase($"SELECT id, {Count} AS n FROM d ORDER BY n, 2 DESC")]
    [TestCase($"SELECT *, {Count} AS n FROM d ORDER BY n")]
    public async Task CorrelatedSubquery_RunsOnceForEachRow(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        using (CorrelatedRunProbe.Observe(out CorrelatedRunProbe probe))
        {
            await SubqueryColumnOrder.Query(database, executor, dbname, sql);

            Assert.That((probe.Runs, probe.Hits), Is.EqualTo((4, 0)));
        }
    }

    /// <summary>A subquery that is not a sort key runs only for the rows that the LIMIT keeps.</summary>
    [Test]
    public async Task OtherSubquery_RunsOnlyForTheRowsOfTheLimit()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        using (CorrelatedRunProbe.Observe(out CorrelatedRunProbe probe))
        {
            Assert.That(
                await SubqueryColumnOrder.Rows(database, executor, dbname,
                    $"SELECT id, {Count} AS n, (SELECT MAX(w) FROM r WHERE r.d_id = d.id) AS m FROM d ORDER BY n DESC LIMIT 1"),
                Is.EqualTo("3|3|3"));

            Assert.That((probe.Runs, probe.Hits), Is.EqualTo((5, 0)));
        }
    }

    /// <summary>
    /// A volatile body gives another value on each run, so the rows are in the order of the values that the
    /// client gets only when the projection reads the value of the sort.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task VolatileSubquery_ReturnsTheValueThatOrderedTheRow(bool spill)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables(
            spill ? Options with { SpillEnabled = true, ForceSpillThresholdRows = 2 } : null);

        for (int i = 0; i < 40; i++)
            await SubqueryColumnOrder.Commit(database, executor, dbname, $"INSERT INTO d (id, g, v) VALUES ({100 + i}, 'z', {i})");

        foreach (string sql in new[]
        {
            "SELECT id, (SELECT random() + d.id * 0 FROM r WHERE r.id = 1) AS n FROM d ORDER BY n",
            "SELECT id, (SELECT random() + d.id * 0 FROM r WHERE r.id = 1) AS n FROM d ORDER BY 2 LIMIT 30",
        })
        {
            List<QueryResultRow> rows = await SubqueryColumnOrder.Query(database, executor, dbname, sql);

            Assert.That(rows, Has.Count.GreaterThanOrEqualTo(30));
            Assert.That(rows.Select(row => row.Row["n"].FloatValue).Distinct().Count(), Is.EqualTo(rows.Count));
            Assert.That(rows.Select(row => row.Row["n"].FloatValue), Is.Ordered);
        }
    }

    [TestCase("SELECT id, (SELECT w FROM r WHERE r.d_id = d.id) AS n FROM d ORDER BY n")]
    [TestCase("SELECT id, (SELECT w FROM r WHERE r.d_id = d.id) AS n FROM d ORDER BY 2 LIMIT 1")]
    public async Task SubqueryWithTwoRows_IsAnError(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        CamusDBException e = Assert.ThrowsAsync<CamusDBException>(async () => await SubqueryColumnOrder.Rows(database, executor, dbname, sql))!;

        Assert.That(e.Code, Is.EqualTo(CamusDBErrorCodes.InvalidInput));
        Assert.That(e.Message, Is.EqualTo("Scalar subquery returned more than one row"));
    }

    /// <summary>
    /// The subquery fails for the row with id 3, but the CASE does not take that branch, so the statement
    /// succeeds and the row keeps its place.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public Task ErrorInABranchThatIsNotTaken_DoesNotAppear(bool spill) => AssertRows(
        "SELECT id, CASE WHEN id = 3 THEN 0 ELSE (SELECT w FROM r WHERE r.d_id = d.id AND d.id > 1) END AS n FROM d WHERE id > 2 ORDER BY n",
        "3|0 ; 4|50",
        spill ? Options with { SpillEnabled = true, ForceSpillThresholdRows = 1 } : null);

    [TestCase($"SELECT id FROM d ORDER BY {Count}")]
    [TestCase($"SELECT id, {Count} AS n FROM d ORDER BY {Count}")]
    [TestCase("SELECT id FROM d ORDER BY (SELECT COUNT(*) FROM r)")]
    [TestCase($"SELECT id, {Count} AS n FROM d ORDER BY 2, (SELECT 1)")]
    [TestCase("SELECT COUNT(*), (SELECT 5) AS n FROM d ORDER BY (SELECT 5)")]
    public async Task SubqueryWrittenInTheOrderBy_IsRefused(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        CamusDBException e = Assert.ThrowsAsync<CamusDBException>(async () => await SubqueryColumnOrder.Rows(database, executor, dbname, sql))!;

        Assert.That(e.Code, Is.EqualTo(CamusDBErrorCodes.InvalidInput));
        Assert.That(e.Message, Is.EqualTo("ORDER BY does not support subqueries"));
    }

    /// <summary>
    /// FOR UPDATE reads each row again after it locks the row, so the projection computes the subquery for the
    /// row it returns.
    /// </summary>
    [Test]
    public Task ForUpdate_Sorts() => AssertRows($"SELECT id, {Count} AS n FROM d ORDER BY n FOR UPDATE", "2|0 ; 4|1 ; 1|2 ; 3|3");

    [Test]
    public async Task View_InsertSelectAndCreateTableAsSelect_Sort()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        await SubqueryColumnOrder.Commit(database, executor, dbname, $"CREATE VIEW top_d AS SELECT id, {Count} AS n FROM d ORDER BY 2 DESC LIMIT 2", ddl: true);
        await SubqueryColumnOrder.Commit(database, executor, dbname, $"CREATE VIEW low_d AS SELECT id, {Count} AS n FROM d ORDER BY n LIMIT 2", ddl: true);
        await SubqueryColumnOrder.Commit(database, executor, dbname, "CREATE VIEW total AS SELECT COUNT(*) AS c, (SELECT COUNT(*) FROM r) AS n FROM d ORDER BY 2", ddl: true);
        await SubqueryColumnOrder.Commit(database, executor, dbname, "CREATE TABLE copy (id INT64 PRIMARY KEY, n INT64)", ddl: true);
        await SubqueryColumnOrder.Commit(database, executor, dbname, $"INSERT INTO copy (id, n) SELECT id, {Count} AS n FROM d ORDER BY 2 LIMIT 2");
        await SubqueryColumnOrder.Commit(database, executor, dbname, $"CREATE TABLE made AS SELECT id, {Count} AS n FROM d ORDER BY n DESC LIMIT 1", ddl: true);

        Assert.That(await SubqueryColumnOrder.Rows(database, executor, dbname, "SELECT id, n FROM top_d ORDER BY id"), Is.EqualTo("1|2 ; 3|3"));
        Assert.That(await SubqueryColumnOrder.Rows(database, executor, dbname, "SELECT id, n FROM low_d ORDER BY id"), Is.EqualTo("2|0 ; 4|1"));
        Assert.That(await SubqueryColumnOrder.Rows(database, executor, dbname, "SELECT c, n FROM total"), Is.EqualTo("4|6"));
        Assert.That(await SubqueryColumnOrder.Rows(database, executor, dbname, "SELECT id, n FROM copy ORDER BY id"), Is.EqualTo("2|0 ; 4|1"));
        Assert.That(await SubqueryColumnOrder.Rows(database, executor, dbname, "SELECT id, n FROM made"), Is.EqualTo("3|3"));
    }

    [Test]
    public async Task ExpressionIndex_OnTheTable_DoesNotChangeTheOrder()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        await SubqueryColumnOrder.Commit(database, executor, dbname, "CREATE INDEX d_v ON d ((v + 1))", ddl: true);

        Assert.That(
            await SubqueryColumnOrder.Rows(database, executor, dbname, $"SELECT id, {Count} AS n FROM d ORDER BY n"),
            Is.EqualTo("2|0 ; 4|1 ; 1|2 ; 3|3"));
    }

    [Test]
    public async Task Explain_ShowsTheSubqueryKey()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        foreach (string sql in new[] { $"SELECT id, {Count} AS n FROM d ORDER BY n", $"SELECT id, {Count} AS n FROM d ORDER BY 2" })
        {
            List<QueryResultRow> plan = await SubqueryColumnOrder.Query(database, executor, dbname, "EXPLAIN " + sql);

            Assert.That(SubqueryColumnOrder.Render(plan), Does.Contain("(SELECT ...) ASC"));
        }
    }
}

/// <summary>
/// The position form and the alias form on an engine in cluster mode, with the results of
/// <see cref="TestOrderBySubqueryColumn"/>.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestOrderBySubqueryColumnCluster : SharedNodeBaseTest
{
    private static readonly object[] PositionAndAlias = SubqueryColumnOrder.PositionAndAlias;

    [TestCaseSource(nameof(PositionAndAlias))]
    public async Task PositionAndAlias_NameTheSameColumn(string sql, string expected)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await SubqueryColumnOrder.CreateTables(database, executor, dbname);

        Assert.That(await SubqueryColumnOrder.Rows(database, executor, dbname, sql), Is.EqualTo(expected));
    }
}
