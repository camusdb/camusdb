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
using CamusDB.Tests.SqlFuzz;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A subquery that joins tables is planned with the table statistics and the plan cache, as the same join is
/// at the top level: it seeks the rows of its key and does not read a whole table. A correlated body runs
/// once for each distinct set of outer values, so a full read there is repeated for each of them.
///
/// <para>The tables: <c>part(p_id)</c> with 5 rows; <c>stock(s_part, s_supp, s_cost)</c> with 4 rows for each
/// of 500 parts, keyed by (s_part, s_supp); <c>supp(u_id, u_region)</c> with 100 rows. A correlated body has no
/// node of its own in EXPLAIN, so the tests observe its plan through the locks that its reads take and
/// through the hits of the plan cache.</para>
/// </summary>
[TestFixture]
internal sealed class TestSubqueryJoinPlanning : BaseTest
{
    private const int StockRows = 2_000;

    private const string Body = "FROM stock, supp WHERE s_part = p_id AND u_id = s_supp AND u_region < 5";

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with { PlanCacheEnabled = true };

    private async Task<(string DbName, DatabaseDescriptor Database, CommandExecutor Executor)> CreateTables()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        SqlFuzzReplay db = new(executor, database, dbname);

        await db.Ddl("CREATE TABLE part (p_id int64 PRIMARY KEY)");
        await db.Ddl("CREATE TABLE stock (s_part int64, s_supp int64, s_cost int64, PRIMARY KEY (s_part, s_supp))");
        await db.Ddl("CREATE TABLE supp (u_id int64 PRIMARY KEY, u_region int64)");

        await db.Write("INSERT INTO part (p_id) VALUES (1), (2), (3), (4), (900)");
        await db.Write("INSERT INTO supp (u_id, u_region) VALUES " + string.Join(", ", Enumerable.Range(0, 100).Select(i => $"({i}, {i % 10})")));

        foreach (int[] parts in Enumerable.Range(0, StockRows / 4).Chunk(125))
        {
            await db.Write("INSERT INTO stock (s_part, s_supp, s_cost) VALUES " + string.Join(", ",
                parts.SelectMany(p => Enumerable.Range(0, 4).Select(i => $"({p}, {(p * 7 + i * 3) % 100}, {p * 10 + i})"))));
        }

        foreach (string table in (string[])["part", "stock", "supp"])
            await db.Analyze(table);

        return (dbname, database, executor);
    }

    /// <summary>The rows as INT64 columns joined with <c>|</c>, in the order of the first column; NULL is empty.</summary>
    private static string Render(IEnumerable<QueryResultRow> rows) => string.Join(" ; ", rows
        .OrderBy(row => row.Row["p_id"].LongValue)
        .Select(row => string.Join("|", row.Row.Values.Select(v => v.Type == ColumnType.Null ? "" : v.LongValue.ToString()))));

    /// <summary>
    /// Each place that runs a subquery reads and locks only the stock of its keys. The statement runs in a
    /// Serializable read-write transaction, where a full read of <c>stock</c> would lock the whole table, and the
    /// write of part 400 by another transaction would then be refused.
    ///
    /// <para>Part 900 has no stock, so its scalar is NULL and its count is 0. The expected rows follow from the data: part p has the suppliers 7p, 7p + 3,
    /// 7p + 6 and 7p + 9, the region of supplier u is u mod 10, and the cost is 10p + i.</para>
    /// </summary>
    [TestCase("SELECT p_id, (SELECT min(s_cost) " + Body + ") AS m FROM part", "1|11 ; 2|20 ; 3|30 ; 4|41 ; 900|", TestName = "JoinInACorrelatedSubquery_LocksOnlyTheRowsOfItsKeys_Scalar")]
    [TestCase("SELECT p_id, (SELECT count(*) " + Body + ") AS c FROM part", "1|2 ; 2|3 ; 3|3 ; 4|2 ; 900|0", TestName = "JoinInACorrelatedSubquery_LocksOnlyTheRowsOfItsKeys_Count")]
    [TestCase("SELECT p_id FROM part WHERE 20 = (SELECT min(s_cost) " + Body + ")", "2", TestName = "JoinInACorrelatedSubquery_LocksOnlyTheRowsOfItsKeys_Where")]
    [TestCase("SELECT p_id FROM part WHERE NOT EXISTS (SELECT 1 " + Body + ")", "900", TestName = "JoinInACorrelatedSubquery_LocksOnlyTheRowsOfItsKeys_NotExists")]
    [TestCase("SELECT p_id FROM part WHERE 41 IN (SELECT s_cost " + Body + ")", "4", TestName = "JoinInACorrelatedSubquery_LocksOnlyTheRowsOfItsKeys_In")]
    [TestCase("SELECT p_id, l.m FROM part, LATERAL (SELECT min(s_cost) AS m " + Body + ") AS l", "1|11 ; 2|20 ; 3|30 ; 4|41 ; 900|", TestName = "JoinInALateralBody_LocksOnlyTheRowsOfItsKeys")]
    [TestCase("SELECT p_id FROM part WHERE p_id IN (SELECT s_part FROM stock, supp WHERE s_part = 3 AND u_id = s_supp)", "3", TestName = "JoinInAnUncorrelatedSubquery_LocksOnlyTheRowsOfItsKeys")]
    public async Task JoinInASubquery_LocksOnlyTheRowsOfItsKeys(string sql, string expected)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        KvTransaction reader = await database.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, dbname, sql, null));
        Assert.That(Render(await cursor.ToListAsync()), Is.EqualTo(expected));

        KvTransaction writer = await database.Transactions.BeginAsync();
        int written = (await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(
            writer, dbname, "UPDATE stock SET s_cost = 1 WHERE s_part = 400", null))).ModifiedRows;
        await database.Transactions.CommitAsync(writer);

        Assert.That(written, Is.EqualTo(4));
        await database.Transactions.CommitAsync(reader);
    }

    /// <summary>
    /// A body binds once and is planned for each run. The five parts give five runs of the body: the first
    /// stores its join order, and the other four take it from the plan cache.
    /// </summary>
    [Test]
    public async Task JoinInACorrelatedSubquery_TakesItsJoinOrderFromThePlanCache()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        long hits = executor.PlanCache.Hits;

        KvTransaction reader = await database.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(
            reader, dbname, "SELECT p_id, (SELECT min(s_cost) " + Body + ") AS m FROM part", null));
        Assert.That(Render(await cursor.ToListAsync()), Is.EqualTo("1|11 ; 2|20 ; 3|30 ; 4|41 ; 900|"));
        await database.Transactions.CommitAsync(reader);

        Assert.That(executor.PlanCache.Hits - hits, Is.EqualTo(4));
    }
}
