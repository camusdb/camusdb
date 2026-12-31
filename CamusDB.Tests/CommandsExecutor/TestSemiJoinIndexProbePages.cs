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
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Tests.SqlFuzz;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The index lookup method of a semi or anti join probes a page of outer rows at a time. These tests give
/// it more outer rows than one page, repeated and NULL keys, and keys with more inner rows than one page
/// of entries, and compare the rows and their order with the general path: the same predicate under a
/// CASE, which no rewrite lifts.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSemiJoinIndexProbePages : BaseTest
{
    private const int OuterRows = 200;

    /// <summary>The key with more entries than <see cref="SemiJoinIndexProbe.EntriesPerKey"/>. Its last row alone has <c>f = 9</c>.</summary>
    private const int WideKey = 7;

    private const int WideRows = 3 * SemiJoinIndexProbe.EntriesPerKey + 5;

    /// <summary>
    /// <c>o</c> holds 200 rows whose keys run four times over 0..49, with <c>g</c> the number of the run and
    /// a NULL key in every 17th row. <c>i</c> holds a row
    /// for the keys 0..29, three more for the even ones, and <see cref="WideRows"/> for
    /// <see cref="WideKey"/>. <c>iu</c> holds one row for each even key.
    /// </summary>
    private async Task<SqlFuzzReplay> SetupAsync(string indexDefinition, int batchSize = 64)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(
            Options with { AutoAnalyzeEnabled = false, QueryResultCacheEnabled = false, IndexScanFetchBatchSize = batchSize });
        SqlFuzzReplay db = new(executor, database, dbname);

        await db.Ddl("CREATE TABLE o (id int64 PRIMARY KEY, k int64, g int64 NOT NULL)");
        await db.Write("INSERT INTO o (id, k, g) VALUES " + string.Join(", ",
            Enumerable.Range(0, OuterRows).Select(n => $"({n}, {(n % 17 == 0 ? "NULL" : (n * 7 % 50).ToString())}, {n / 50})")));

        await db.Ddl("CREATE TABLE i (id int64 PRIMARY KEY, k int64 NOT NULL, n int64 NOT NULL, f int64 NOT NULL)");
        await db.Ddl(indexDefinition);

        List<string> rows = [];
        for (int k = 0; k < 30; k++)
        {
            int copies = k == WideKey ? WideRows : k % 2 == 0 ? 4 : 1;
            for (int n = 0; n < copies; n++)
                rows.Add($"({rows.Count}, {k}, {n}, {(k == WideKey ? n == copies - 1 ? 9 : 5 : n)})");
        }

        await db.Write("INSERT INTO i (id, k, n, f) VALUES " + string.Join(", ", rows));

        await db.Ddl("CREATE TABLE iu (id int64 PRIMARY KEY, k int64 NOT NULL, f int64 NOT NULL)");
        await db.Ddl("CREATE UNIQUE INDEX iu_k ON iu (k)");
        await db.Write("INSERT INTO iu (id, k, f) VALUES " + string.Join(", ", Enumerable.Range(0, 25).Select(n => $"({n}, {n * 2}, {n % 5})")));

        return db;
    }

    private static string Text(SqlFuzzRows rows) =>
        string.Join("\n", rows.Rows.Select(r => string.Join(" ", r.Select(v => v.StrValue ?? v.ToString()))));

    private static long Counter(SqlFuzzRows analyzed, string node, string column)
    {
        int index = analyzed.Columns.ToList().IndexOf(column);
        IReadOnlyList<ColumnValue> row = analyzed.Rows.First(r => r.Any(v => v.Type == ColumnType.String && (v.StrValue ?? "").Contains(node)));
        return row[index].LongValue;
    }

    /// <summary>Runs <paramref name="predicate"/> by index and compares the ids, in order, with the general path.</summary>
    private static async Task<int> AssertSameRowsInOrder(SqlFuzzReplay db, string predicate)
    {
        string sql = $"SELECT o.id FROM o WHERE {predicate}";
        SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
        Assert.That(Text(analyzed), Does.Contain("ran=index").And.Contain("probe-batches="), sql);

        string plain = Regex.Replace(predicate, @"@\{FORCE_INDEX=\w+\}", "");
        SqlFuzzRows reference = await db.Query($"SELECT o.id, (CASE WHEN ({plain}) THEN 1 ELSE 0 END) AS keep FROM o");
        long[] expected = reference.Rows.Where(r => r[1].LongValue == 1).Select(r => r[0].LongValue).ToArray();

        SqlFuzzRows actual = await db.Query(sql);
        Assert.That(actual.Rows.Select(r => r[0].LongValue).ToArray(), Is.EqualTo(expected), sql);
        return expected.Length;
    }

    [TestCase("CREATE INDEX i_k ON i (k)", 64, TestName = "EveryKind_OverManyPages_NonUniqueIndex")]
    [TestCase("CREATE INDEX i_k ON i (k DESC, n)", 64, TestName = "EveryKind_OverManyPages_DescendingCompositeIndex")]
    [TestCase("CREATE UNIQUE INDEX i_k ON i (k, n)", 64, TestName = "EveryKind_OverManyPages_UniqueCompositeIndex")]
    [TestCase("CREATE INDEX i_k ON i (k)", 1, TestName = "EveryKind_OverManyPages_PagesOfOneRow")]
    [TestCase("CREATE INDEX i_k ON i (k)", 3, TestName = "EveryKind_OverManyPages_PagesOfThreeRows")]
    public async Task EveryKind_OverManyPages(string indexDefinition, int batchSize)
    {
        SqlFuzzReplay db = await SetupAsync(indexDefinition, batchSize);

        string[] predicates =
        [
            // No row is read: the index entry answers, also for the wide key.
            "EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k)",
            "NOT EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k)",
            "o.k IN (SELECT i.k FROM i@{FORCE_INDEX=i_k})",
            "o.k NOT IN (SELECT i.k FROM i@{FORCE_INDEX=i_k})",

            // The match is the first row, a later round, or past the first page of entries.
            "EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k AND i.f >= 0)",
            "EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k AND i.f = 3)",
            "NOT EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k AND i.f = 3)",
            "EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k AND i.f = 9)",
            "NOT EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k AND i.f = 9)",
            "o.k NOT IN (SELECT i.k FROM i@{FORCE_INDEX=i_k} WHERE i.f = 9)",

            // The residual gives outer rows with one key different answers.
            "EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k AND i.f > o.g)",
            "NOT EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k AND i.f > o.g + 5)",
            "EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k AND i.f = o.g + 6)",

            // Point lookups.
            "EXISTS (SELECT 1 FROM iu@{FORCE_INDEX=iu_k} WHERE iu.k = o.k)",
            "NOT EXISTS (SELECT 1 FROM iu@{FORCE_INDEX=iu_k} WHERE iu.k = o.k AND iu.f = 1)",
            "EXISTS (SELECT 1 FROM iu@{FORCE_INDEX=iu_k} WHERE iu.k = o.k AND iu.f > o.g)",
        ];

        foreach (string predicate in predicates)
            Assert.That(await AssertSameRowsInOrder(db, predicate), Is.InRange(1, OuterRows - 1), predicate + " must keep some rows and drop some");
    }

    /// <summary>
    /// A probe reads the rows of a key in rounds of 1, 1, 2, 4 …, and stops at the first match. The first row
    /// of every key matches here, so one row is read for each distinct key, also for the key with many rows.
    /// </summary>
    [Test]
    public async Task AMatchInTheFirstRow_ReadsOneRowForEachKey()
    {
        SqlFuzzReplay db = await SetupAsync("CREATE INDEX i_k ON i (k)", batchSize: 1024);
        await db.Ddl("CREATE TABLE small (id int64 PRIMARY KEY, k int64 NOT NULL)");
        await db.Write($"INSERT INTO small (id, k) VALUES (1, 2), (2, {WideKey}), (3, 4), (4, 2), (5, 40)");

        SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) SELECT small.id FROM small WHERE EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = small.k AND i.f >= 0)");

        Assert.That(Counter(analyzed, "index-semi-join", "rows_read"), Is.EqualTo(3), "keys 2, 7 and 4 have rows\n" + Text(analyzed));
        Assert.That(Counter(analyzed, "index-semi-join", "kv_lookups"), Is.EqualTo(4), "key 2 is probed once\n" + Text(analyzed));
        Assert.That(Text(analyzed), Does.Contain("probe-batches=1").And.Contain("probe-memo-hits=1"));
    }

    /// <summary>The first page is small, so a LIMIT that one outer row satisfies probes no more than that page.</summary>
    [Test]
    public async Task ASmallLimit_ProbesOnlyTheFirstPage()
    {
        SqlFuzzReplay db = await SetupAsync("CREATE INDEX i_k ON i (k)");

        SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i@{FORCE_INDEX=i_k} WHERE i.k = o.k) LIMIT 1");

        Assert.That(Counter(analyzed, "index-semi-join", "kv_lookups"), Is.LessThanOrEqualTo(SemiJoinIndexProbe.FirstPageRows), Text(analyzed));
        Assert.That(Text(analyzed), Does.Contain("probe-batches=1"));
    }
}
