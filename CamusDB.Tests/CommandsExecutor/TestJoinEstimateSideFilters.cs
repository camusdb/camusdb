/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Tests.SqlFuzz;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The row estimate that EXPLAIN prints for a join counts the filter of each side. The right side of a
/// hash, merge or nested-loop join is read with its pushed filter, so the estimate takes the rows that
/// pass the filter and not the rows of the table. A join key that is unique on one side gives one match
/// at most for each row of the other side, and the match exists only when its row passed the filter of
/// the unique side.
///
/// <para><c>players</c> has 400 rows and a unique <c>id</c>; a quarter of them have <c>tier = 1</c>.
/// <c>items</c> has 4,000 rows in 10 rounds of one item for each player. <c>weight</c> is the round, and
/// the items of the first two rounds are <c>'rare'</c>, so each player owns 2 rare items and one item of
/// each weight. The join of the rare items with the players of tier 1 has 100 × 2 = 200 rows.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestJoinEstimateSideFilters : BaseTest
{
    private const int Players = 400;

    private const int Items = 4000;

    private CamusDBOptions PlanOptions => Options with { AutoAnalyzeEnabled = false, QueryResultCacheEnabled = false };

    /// <summary>The heuristic join order: no join then carries an estimate of the join-order search.</summary>
    private CamusDBOptions HeuristicOrder => PlanOptions with { CostBasedJoinOrderEnabled = false };

    private async Task<SqlFuzzReplay> SetupAsync(CamusDBOptions options)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(options);
        SqlFuzzReplay db = new(executor, database, dbname);

        await db.Ddl("CREATE TABLE players (id int64 PRIMARY KEY, tier int64 NOT NULL)");
        await db.Write("INSERT INTO players (id, tier) VALUES " +
            string.Join(", ", Enumerable.Range(1, Players).Select(i => $"({i}, {i % 4})")));

        await db.Ddl("CREATE TABLE items (id int64 PRIMARY KEY, owner_id int64 NOT NULL, rarity string NOT NULL, weight int64 NOT NULL)");
        await db.Ddl("CREATE INDEX items_rarity_idx ON items (rarity)");

        for (int batch = 0; batch < Items / 500; batch++)
        {
            await db.Write("INSERT INTO items (id, owner_id, rarity, weight) VALUES " +
                string.Join(", ", Enumerable.Range(batch * 500, 500).Select(i =>
                    $"({i + 1}, {i % Players + 1}, '{(i / Players < 2 ? "rare" : "common")}', {i / Players})")));
        }

        await db.Analyze("players");
        await db.Analyze("items");

        return db;
    }

    private static string Text(SqlFuzzRows rows) =>
        string.Join("\n", rows.Rows.Select(r => string.Join(" ", r.Select(v => v.Type == ColumnType.String ? v.StrValue ?? "" : v.LongValue.ToString(CultureInfo.InvariantCulture)))));

    /// <summary>The EXPLAIN (ANALYZE) row of the one join of the plan: its estimate, its actual rows and its detail.</summary>
    private static (long Estimated, long Actual, string Node, string Detail) JoinRow(SqlFuzzRows analyzed)
    {
        List<string> columns = analyzed.Columns.ToList();
        int node = columns.IndexOf("node");
        int detail = columns.IndexOf("detail");
        int estimated = columns.IndexOf("estimated_rows");
        int actual = columns.IndexOf("actual_rows");

        foreach (IReadOnlyList<ColumnValue> row in analyzed.Rows)
        {
            string name = row[node].StrValue ?? "";
            if (name.EndsWith("-join", System.StringComparison.Ordinal))
                return (row[estimated].LongValue, row[actual].LongValue, name, row[detail].StrValue ?? "");
        }

        Assert.Fail("no join row:\n" + Text(analyzed));
        return default;
    }

    /// <summary>Asserts that the estimate is within a factor of two of the actual count.</summary>
    private static void AssertNear(long estimated, long actual, string sql, SqlFuzzRows analyzed)
    {
        double ratio = (double)System.Math.Max(estimated, 1) / System.Math.Max(actual, 1);
        Assert.That(ratio, Is.InRange(0.5, 2.0), $"estimated {estimated}, actual {actual}: {sql}\n{Text(analyzed)}");
    }

    /// <summary>
    /// The plan of the cost-based order: a hash join that builds the filtered players and probes the
    /// filtered items through the index on <c>rarity</c>. The estimate of the join agrees with the
    /// estimate of the join-order search.
    /// </summary>
    [Test]
    public async Task HashJoin_WithAFilterOnEachSide_AgreesWithTheJoinOrderSearch()
    {
        SqlFuzzReplay db = await SetupAsync(PlanOptions);

        const string sql = "SELECT p.id, i.id FROM players p JOIN items i ON p.id = i.owner_id WHERE p.tier = 1 AND i.rarity = 'rare'";

        SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
        (long estimated, long actual, string node, string detail) = JoinRow(analyzed);

        TestContext.Out.WriteLine(Text(analyzed));

        Assert.That(node, Is.EqualTo("hash-join"), Text(analyzed));
        Assert.That(detail, Does.Contain("probe-filter=i.rarity = 'rare'").And.Contain("right-index=items_rarity_idx"), Text(analyzed));
        Assert.That(actual, Is.EqualTo(200), Text(analyzed));
        AssertNear(estimated, actual, sql, analyzed);

        Match search = Regex.Match(detail, @"join-order-est-rows=(\d+)");
        Assert.That(search.Success, Is.True, detail);

        // The two estimates come from different code, so a difference of one rounding step is allowed.
        long searchRows = long.Parse(search.Groups[1].Value, CultureInfo.InvariantCulture);
        Assert.That((double)estimated, Is.EqualTo((double)searchRows).Within(5).Percent, Text(analyzed));
    }

    /// <summary>The three join operators, each forced through its test seam.</summary>
    public enum Operator { Hash, Merge, NestedLoop }

    /// <summary>
    /// Each operator with the filter on the right side, on the left side, and on the two sides, with the
    /// unique key on the left and on the right. The cost-based order is off, so the join carries no
    /// estimate of the join-order search and the plan annotation is the only estimate.
    /// </summary>
    [TestCase(Operator.Hash)]
    [TestCase(Operator.Merge)]
    [TestCase(Operator.NestedLoop)]
    public async Task EachOperator_CountsTheFilterOfEachSide(Operator op)
    {
        SqlFuzzReplay db = await SetupAsync(HeuristicOrder);

        switch (op)
        {
            case Operator.Hash: db.Executor.Statistics.ForceHashJoinForTesting = true; break;
            case Operator.Merge: db.Executor.Statistics.ForceMergeJoinForTesting = true; break;
            case Operator.NestedLoop: db.Executor.Statistics.ForceNestedLoopForTesting = true; break;
        }

        string expectedNode = op switch { Operator.Hash => "hash-join", Operator.Merge => "merge-join", _ => "nested-loop-join" };

        (string From, string Where, int Rows)[] cases =
        [
            // The heuristic order starts with the table whose filter drives an index, so the items
            // filtered through items_rarity_idx are the left side in each case that names rarity.

            // The right side has the unique key and no filter.
            ("players p JOIN items i ON p.id = i.owner_id", "i.rarity = 'rare'", 800),
            // The left side has the unique key and the filter.
            ("players p JOIN items i ON p.id = i.owner_id", "p.tier = 1", 1000),
            // The right side has the unique key and the filter.
            ("players p JOIN items i ON p.id = i.owner_id", "p.tier = 1 AND i.rarity = 'rare'", 200),
            ("items i JOIN players p ON p.id = i.owner_id", "p.tier = 1", 1000),
            ("items i JOIN players p ON p.id = i.owner_id", "i.rarity = 'rare'", 800),
            ("items i JOIN players p ON p.id = i.owner_id", "p.tier = 1 AND i.rarity = 'rare'", 200),
            // The left side has the unique key; a full scan of the right side applies the filter.
            ("players p JOIN items i ON p.id = i.owner_id", "i.weight = 3", 400),
            // No unique key on either side: the distinct-count rule, with the filtered right side.
            ("items a JOIN items b ON a.owner_id = b.owner_id", "a.weight = 3 AND b.rarity = 'rare'", 800),
        ];

        List<(string Sql, SqlFuzzRows Analyzed, int Rows)> runs = [];

        foreach ((string from, string where, int rows) in cases)
        {
            string sql = $"SELECT 1 FROM {from} WHERE {where}";
            runs.Add((sql, await db.Query("EXPLAIN (ANALYZE) " + sql), rows));
        }

        Assert.Multiple(() =>
        {
            foreach ((string sql, SqlFuzzRows analyzed, int rows) in runs)
            {
                (long estimated, long actual, string node, string _) = JoinRow(analyzed);

                Assert.That(node, Is.EqualTo(expectedNode), sql + "\n" + Text(analyzed));
                Assert.That(actual, Is.EqualTo(rows), sql + "\n" + Text(analyzed));
                AssertNear(estimated, actual, sql, analyzed);
            }
        });
    }

    /// <summary>Without a filter the estimate of each operator is the size of the join, as before.</summary>
    [TestCase(Operator.Hash)]
    [TestCase(Operator.Merge)]
    [TestCase(Operator.NestedLoop)]
    public async Task EachOperator_WithoutAFilter_EstimatesTheWholeJoin(Operator op)
    {
        SqlFuzzReplay db = await SetupAsync(HeuristicOrder);

        switch (op)
        {
            case Operator.Hash: db.Executor.Statistics.ForceHashJoinForTesting = true; break;
            case Operator.Merge: db.Executor.Statistics.ForceMergeJoinForTesting = true; break;
            case Operator.NestedLoop: db.Executor.Statistics.ForceNestedLoopForTesting = true; break;
        }

        foreach (string from in new[] { "players p JOIN items i ON p.id = i.owner_id", "items i JOIN players p ON p.id = i.owner_id" })
        {
            string sql = $"SELECT 1 FROM {from}";

            SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
            (long estimated, long actual, string _, string _) = JoinRow(analyzed);

            Assert.That(actual, Is.EqualTo(Items), sql + "\n" + Text(analyzed));
            Assert.That(estimated, Is.EqualTo(Items), sql + "\n" + Text(analyzed));
        }
    }

    /// <summary>
    /// A left outer join keeps each left row, so a filter on its right side cannot take the estimate under
    /// the left row count.
    /// </summary>
    [Test]
    public async Task LeftOuterJoin_WithAFilteredRightSide_KeepsTheLeftRows()
    {
        SqlFuzzReplay db = await SetupAsync(HeuristicOrder);

        const string sql = "SELECT 1 FROM items i LEFT JOIN players p ON p.id = i.owner_id AND p.tier = 1";

        SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
        (long estimated, long actual, string _, string _) = JoinRow(analyzed);

        Assert.That(actual, Is.EqualTo(Items), Text(analyzed));
        Assert.That(estimated, Is.EqualTo(Items), Text(analyzed));
    }
}
