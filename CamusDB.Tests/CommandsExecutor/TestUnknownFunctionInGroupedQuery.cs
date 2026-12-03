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
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A call to a function that does not exist fails with <see cref="CamusDBErrorCodes.InvalidAstStmt"/>
/// (Function not found) in a grouped query too. Before, the grouping rule ran first: the call is not an
/// aggregate and is not a group key, so the statement failed with "Non-aggregate projection must appear in
/// GROUP BY", and the user was told to fix a GROUP BY that was correct. PostgreSQL resolves every function
/// name before it applies the grouping rule, and gives "function string_agg(...) does not exist" here.
///
/// <para><c>GROUP BY ROLLUP (k)</c> and <c>GROUP BY CUBE (k)</c> parse as a call, so they failed with the
/// same grouping message. They now fail with <see cref="CamusDBErrorCodes.FeatureNotSupported"/> and a
/// message that names the form.</para>
///
/// <para>The tables: <c>p(id, name)</c> = (1, 'ada'), (2, 'bob'); <c>o(id, player_id, qty)</c> = (1, 1, 3),
/// (2, 1, 4), (3, 2, 1).</para>
/// </summary>
[TestFixture]
internal sealed class TestUnknownFunctionInGroupedQuery : BaseTest
{
    private async Task<(string dbname, DatabaseDescriptor database, CommandExecutor executor)> CreateTables()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Commit(database, executor, dbname, "CREATE TABLE p (id INT64 PRIMARY KEY, name STRING)", ddl: true);
        await Commit(database, executor, dbname, "INSERT INTO p (id, name) VALUES (1, 'ada'), (2, 'bob')");
        await Commit(database, executor, dbname, "CREATE TABLE o (id INT64 PRIMARY KEY, player_id INT64, qty INT64)", ddl: true);
        await Commit(database, executor, dbname, "INSERT INTO o (id, player_id, qty) VALUES (1, 1, 3), (2, 1, 4), (3, 2, 1)");

        return (dbname, database, executor);
    }

    private static async Task Commit(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql, bool ddl = false)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();

        if (ddl)
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));
        else
            _ = await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

        await database.Transactions.CommitAsync(tx);
    }

    /// <summary>
    /// The <c>k</c> and <c>s</c> cells of each row of <paramref name="sql"/>, joined with <c> ; </c>, or the code
    /// and message of the error.
    /// </summary>
    private static async Task<string> Query(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
            List<QueryResultRow> rows = await cursor.ToListAsync();

            return string.Join(" ; ", rows.Select(r => r.Row["k"].LongValue + "|" + r.Row["s"].LongValue));
        }
        catch (CamusDBException e)
        {
            return e.Code + ": " + e.Message;
        }
        finally
        {
            await database.Transactions.RollbackAsync(tx);
        }
    }

    [TestCase("SELECT player_id, string_agg(CAST(id AS STRING), ',') FROM o GROUP BY player_id", "string_agg", TestName = "SelectList_StringAgg")]
    [TestCase("SELECT player_id, array_agg(id) FROM o GROUP BY player_id", "array_agg", TestName = "SelectList_ArrayAgg")]
    [TestCase("SELECT player_id, GROUP_CONCAT(id) FROM o GROUP BY player_id", "group_concat", TestName = "SelectList_GroupConcat")]
    [TestCase("SELECT player_id, nosuchfn(id) FROM o GROUP BY player_id", "nosuchfn", TestName = "SelectList_PlainUnknown")]
    [TestCase("SELECT player_id, nosuchfn(id) + 1 AS x FROM o GROUP BY player_id", "nosuchfn", TestName = "SelectList_InsideAnExpression")]
    [TestCase("SELECT player_id, SUM(qty) + nosuchfn(id) AS x FROM o GROUP BY player_id", "nosuchfn", TestName = "SelectList_BesideAnAggregate")]
    [TestCase("SELECT player_id, SUM(nosuchfn(qty)) FROM o GROUP BY player_id", "nosuchfn", TestName = "SelectList_InsideAnAggregate")]
    [TestCase("SELECT player_id, COUNT(*) FROM o GROUP BY player_id HAVING nosuchfn(qty) > 0", "nosuchfn", TestName = "Having_OverAColumn")]
    [TestCase("SELECT player_id, COUNT(*) FROM o GROUP BY player_id HAVING string_agg(CAST(id AS STRING), ',') = '1,2'", "string_agg", TestName = "Having_UnknownAggregate")]
    [TestCase("SELECT player_id FROM o GROUP BY nosuchfn(player_id)", "nosuchfn", TestName = "GroupKey_Unknown")]
    [TestCase("SELECT player_id, COUNT(*) FROM o GROUP BY player_id ORDER BY nosuchfn(qty)", "nosuchfn", TestName = "OrderBy_Unknown")]
    [TestCase("SELECT p.id FROM p WHERE EXISTS (SELECT o.player_id FROM o WHERE o.player_id = p.id GROUP BY o.player_id HAVING nosuchfn(o.qty) > 0)", "nosuchfn", TestName = "ExistsBody_Having")]
    [TestCase("SELECT p.id, (SELECT array_agg(o.id) FROM o WHERE o.player_id = p.id GROUP BY o.player_id) AS ids FROM p", "array_agg", TestName = "CorrelatedScalarBody_SelectList")]
    [TestCase("SELECT id FROM p WHERE id IN (SELECT player_id FROM o GROUP BY player_id HAVING nosuchfn(qty) > 0)", "nosuchfn", TestName = "UncorrelatedInBody_Having")]
    public async Task AnUnknownFunction_FailsAsFunctionNotFound(string sql, string name)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        Assert.AreEqual(
            CamusDBErrorCodes.InvalidAstStmt + ": Function not found '" + name + "'",
            await Query(database, executor, dbname, sql));
    }

    /// <summary>
    /// The same calls without GROUP BY failed with Function not found before, and still do.
    /// </summary>
    [TestCase("SELECT string_agg(CAST(id AS STRING), ',') FROM o", "string_agg")]
    [TestCase("SELECT array_agg(id) FROM o", "array_agg")]
    public async Task AnUnknownFunctionWithoutGroupBy_StillFailsAsFunctionNotFound(string sql, string name)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        Assert.AreEqual(
            CamusDBErrorCodes.InvalidAstStmt + ": Function not found '" + name + "'",
            await Query(database, executor, dbname, sql));
    }

    [TestCase("SELECT player_id, SUM(qty) FROM o GROUP BY ROLLUP (player_id)", "ROLLUP")]
    [TestCase("SELECT player_id, SUM(qty) FROM o GROUP BY rollup(player_id)", "ROLLUP")]
    [TestCase("SELECT player_id, SUM(qty) FROM o GROUP BY CUBE (player_id)", "CUBE")]
    public async Task AGroupingSetForm_FailsAsNotSupported(string sql, string form)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        Assert.AreEqual(
            CamusDBErrorCodes.FeatureNotSupported + ": GROUP BY " + form + " is not supported",
            await Query(database, executor, dbname, sql));
    }

    /// <summary>A grouping fault with no unknown function keeps its present message.</summary>
    [TestCase("SELECT player_id, qty FROM o GROUP BY player_id", "Non-aggregate projection must appear in GROUP BY")]
    [TestCase("SELECT player_id, abs(qty) FROM o GROUP BY player_id", "Non-aggregate projection must appear in GROUP BY")]
    [TestCase("SELECT player_id, SUM(qty) + qty AS x FROM o GROUP BY player_id", "Column 'qty' must appear in the GROUP BY clause or be used in an aggregate function")]
    public async Task AGroupingFault_KeepsItsMessage(string sql, string message)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput + ": " + message, await Query(database, executor, dbname, sql));
    }

    /// <summary>A correct grouped query with built-in functions in each clause still runs.</summary>
    [Test]
    public async Task ACorrectGroupedQuery_StillRuns()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        Assert.AreEqual(
            "1|7 ; 2|1",
            await Query(database, executor, dbname,
                "SELECT abs(player_id) AS k, SUM(abs(qty)) AS s FROM o GROUP BY abs(player_id) HAVING abs(SUM(qty)) > 0 ORDER BY abs(player_id)"));
    }

    /// <summary>
    /// <c>GROUPING SETS</c> is two words, so the parser refuses it as a syntax error before any grouping rule
    /// runs, and <c>GROUPING(k)</c> is an unknown function. Neither gets the grouping message.
    /// </summary>
    [Test]
    public async Task GroupingSetsAndGrouping_DoNotGetTheGroupingMessage()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateTables();

        StringAssert.StartsWith(
            CamusDBErrorCodes.SqlSyntaxError + ": ",
            await Query(database, executor, dbname, "SELECT player_id, SUM(qty) FROM o GROUP BY GROUPING SETS ((player_id), ())"));

        Assert.AreEqual(
            CamusDBErrorCodes.InvalidAstStmt + ": Function not found 'grouping'",
            await Query(database, executor, dbname, "SELECT player_id, GROUPING(player_id) FROM o GROUP BY player_id"));
    }
}
