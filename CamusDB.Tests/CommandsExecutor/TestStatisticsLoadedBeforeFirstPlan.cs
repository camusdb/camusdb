/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Statistics;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The first plan on a table after a restart uses the statistics persisted before the restart. The
/// restart is a second engine over the same Kahuna node: it has an empty statistics cache and an empty
/// table descriptor cache, as a new process has.
///
/// <para>The table holds rows where 70% have <c>rarity = 'common'</c>. With statistics, the planner sees
/// that an index scan on <c>rarity</c> reads most of the table and picks a table scan. Without them it
/// uses its default selectivity and picks the index.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestStatisticsLoadedBeforeFirstPlan : BaseTest
{
    private const int RowCount = 2_000;

    private const string Query = "SELECT id, kind FROM items WHERE rarity = 'common'";

    private static async Task ExecDdl(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task ExecNonQuery(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        _ = await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> ExecQuery(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(tx);
        return rows;
    }

    /// <summary>
    /// The plan of <see cref="Query"/> as <c>node(detail)</c> rows joined with <c> | </c>. Planned in a
    /// read-only transaction: a Serializable read-write SELECT keeps an index scan with an equality
    /// prefix whatever the statistics say, so only a read without predicate locks shows the choice.
    /// </summary>
    private static async Task<string> Plan(CommandExecutor executor, DatabaseDescriptor database, string dbname)
    {
        KvTransaction tx = await database.Transactions.BeginAsync(transactionMode: CamusTransactionMode.ReadOnly);
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: tx, database: dbname, sql: "EXPLAIN " + Query, parameters: null));
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(tx);
        return string.Join(" | ", rows.Select(r =>
        {
            string node = r.Row["node"].StrValue ?? "";
            string detail = r.Row.TryGetValue("detail", out ColumnValue? dv) ? dv?.StrValue ?? "" : "";
            return detail.Length == 0 ? node : $"{node}({detail})";
        }));
    }

    private static bool UsesRarityIndex(string plan) => plan.Contains("items_rarity", StringComparison.Ordinal);

    /// <summary>
    /// Creates <c>items</c> with an index on <c>rarity</c>, fills it, runs ANALYZE, and closes the
    /// database, which flushes the statistics. Returns the plan seen with the statistics loaded.
    /// </summary>
    private async Task<(string dbname, string analyzedPlan)> CreateAnalyzedTable()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await ExecDdl(executor, database, dbname, "CREATE TABLE items (id int64 PRIMARY KEY, kind string, rarity string)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX items_rarity ON items (rarity)");

        StringBuilder values = new();
        for (int i = 0; i < RowCount; i++)
        {
            if (values.Length > 0)
                values.Append(", ");

            int bucket = i % 10;
            string rarity = bucket < 7 ? "common" : bucket < 9 ? "rare" : "epic";
            values.Append(string.Create(CultureInfo.InvariantCulture, $"({i + 1}, 'kind{i % 13}', '{rarity}')"));
        }

        await ExecNonQuery(executor, database, dbname, $"INSERT INTO items (id, kind, rarity) VALUES {values}");
        _ = await ExecQuery(executor, database, dbname, "ANALYZE items");

        string analyzedPlan = await Plan(executor, database, dbname);
        Assert.IsFalse(UsesRarityIndex(analyzedPlan),
            $"with statistics, 70% of the rows match and the planner must not pick the index: {analyzedPlan}");

        await executor.CloseDatabase(new CloseDatabaseTicket(dbname));

        return (dbname, analyzedPlan);
    }

    /// <summary>A new engine over the same node, standing in for the process after a restart.</summary>
    private async Task<(DatabaseDescriptor database, CommandExecutor executor)> Restart(string dbname, Task? loadGate = null)
    {
        CommandExecutor executor = CreateCommandExecutor();
        executor.Statistics.LoadGateForTesting = loadGate;
        TrackDatabase(dbname, executor);
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        return (database, executor);
    }

    [Test]
    public async Task FirstPlanAfterRestartUsesPersistedStatistics()
    {
        (string dbname, string analyzedPlan) = await CreateAnalyzedTable();

        (DatabaseDescriptor database, CommandExecutor executor) = await Restart(dbname);

        string firstPlan = await Plan(executor, database, dbname);
        Assert.AreEqual(analyzedPlan, firstPlan, "the first plan after a restart must use the persisted statistics");

        string secondPlan = await Plan(executor, database, dbname);
        Assert.AreEqual(analyzedPlan, secondPlan);
    }

    /// <summary>
    /// A load that does not finish does not hold the query: the query plans with the defaults while the
    /// load is still blocked. When the load ends, the plan cached by the first query is replaced, and the
    /// next query uses the statistics.
    /// </summary>
    [Test]
    public async Task SlowLoadDoesNotHoldTheFirstQuery()
    {
        (string dbname, string analyzedPlan) = await CreateAnalyzedTable();

        TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        (DatabaseDescriptor database, CommandExecutor executor) = await Restart(dbname, gate.Task);

        Stopwatch elapsed = Stopwatch.StartNew();
        string firstPlan = await Plan(executor, database, dbname);
        elapsed.Stop();

        Assert.IsFalse(gate.Task.IsCompleted);
        Assert.IsTrue(UsesRarityIndex(firstPlan), $"without statistics the planner picks the index: {firstPlan}");
        Assert.Less(elapsed.ElapsedMilliseconds, 2_000, "a blocked load must not hold the query past the wait limit");

        gate.SetResult();

        Assert.AreEqual(analyzedPlan, await PlanOnceLoaded(executor, database, dbname, analyzedPlan),
            "once the load ends, the plan cached without statistics must be replaced");
    }

    /// <summary>
    /// A failed load does not hold the query, and the load is tried again after the retry interval.
    /// </summary>
    [Test]
    public async Task FailedLoadDoesNotHoldTheFirstQuery()
    {
        (string dbname, string analyzedPlan) = await CreateAnalyzedTable();

        (DatabaseDescriptor database, CommandExecutor executor) =
            await Restart(dbname, Task.FromException(new InvalidOperationException("stats read failed")));

        Stopwatch elapsed = Stopwatch.StartNew();
        string firstPlan = await Plan(executor, database, dbname);
        elapsed.Stop();

        Assert.IsTrue(UsesRarityIndex(firstPlan), $"without statistics the planner picks the index: {firstPlan}");
        Assert.Less(elapsed.ElapsedMilliseconds, 2_000, "a failed load must not hold the query");

        executor.Statistics.LoadGateForTesting = null;

        Assert.AreEqual(analyzedPlan, await PlanOnceLoaded(executor, database, dbname, analyzedPlan),
            "a failed load must be tried again");
    }

    /// <summary>Plans the query until the plan equals <paramref name="expected"/>, for up to 10 seconds.</summary>
    private static async Task<string> PlanOnceLoaded(CommandExecutor executor, DatabaseDescriptor database, string dbname, string expected)
    {
        Stopwatch sw = Stopwatch.StartNew();
        string plan = "";
        while (sw.Elapsed < TimeSpan.FromSeconds(10))
        {
            plan = await Plan(executor, database, dbname);
            if (plan == expected)
                return plan;

            await Task.Delay(100);
        }

        return plan;
    }
}
