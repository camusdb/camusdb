/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Tests.CommandsExecutor;
using CamusDB.Tests.Diagnostics;

namespace CamusDB.Tests.Dashboard;

/// <summary>
/// The dashboard's top-statements endpoint against engines that record statement statistics. The view
/// ranks by total time and shows a share of it, so the order, the row cap and the total are what these
/// tests pin, together with the three states a reader must be able to tell apart: never recorded,
/// recording stopped, and table full.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestDashboardStatementStats : BaseTest
{
    private const int RowCap = 200;

    private CamusDBOptions Recording => Options with { StatementStatsEnabled = true };

    private DashboardController Dashboard(CommandExecutor executor, CamusDBOptions options, Principal? principal = null)
    {
        DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = IPAddress.Loopback;
        http.Request.Host = new HostString("localhost:5095");
        if (principal is not null)
            http.Items["camus.principal"] = principal;

        return new DashboardController(executor, new HttpTransactionCoordinator(executor), logger, options, TestNode!,
            new ForegroundRequestGauge(), new PreparedStatementRegistry(options), NodeStatsTestFactory.Create(executor, TestNode!))
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };
    }

    private async Task<DashboardStatementStatsResponse> ReadAsync(CommandExecutor executor, CamusDBOptions options)
    {
        JsonResult result = (JsonResult)await Dashboard(executor, options).GetStatementStats();
        Assert.IsNull(result.StatusCode, "200");
        return (DashboardStatementStatsResponse)result.Value!;
    }

    private async Task<(string Db, CommandExecutor Executor)> SetupAsync(CamusDBOptions options)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(options);

        KvTransaction ddl = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, db, "CREATE TABLE robots (id INT64 PRIMARY KEY, name STRING NOT NULL)", null));
        await database.Transactions.CommitAsync(ddl);

        KvTransaction insert = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(insert, db,
            "INSERT INTO robots (id, name) VALUES " + string.Join(", ", Enumerable.Range(1, 20).Select(i => $"({i}, 'robot{i}')")), null));
        await database.Transactions.CommitAsync(insert);

        return (db, executor);
    }

    private static async Task<List<QueryResultRow>> QueryAsync(CommandExecutor executor, string db, string sql)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(db.Length == 0 ? null! : KvTransaction.CreateReadOnly(), db, sql, null));

        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);

        return rows;
    }

    /// <summary>A statement whose only difference from the others is an output name, which is part of its shape.</summary>
    private static Task RunDistinctShapeAsync(CommandExecutor executor, string db, int number) =>
        QueryAsync(executor, db, $"SELECT name AS n{number} FROM robots WHERE id = 1");

    [Test]
    public async Task AKnownWorkloadIsCountedPerShapeAndOrderedByTotalTime()
    {
        CamusDBOptions options = Recording;
        (string db, CommandExecutor executor) = await SetupAsync(options);

        for (int i = 1; i <= 12; i++)
            await QueryAsync(executor, db, $"SELECT name FROM robots WHERE id = {i}");

        for (int i = 0; i < 3; i++)
            await QueryAsync(executor, db, "SELECT * FROM robots WHERE name LIKE 'robot1%'");

        DashboardStatementStatsResponse body = await ReadAsync(executor, options);

        Assert.IsTrue(body.RecordingEnabled);
        Assert.AreEqual(options.StatementStatsMaxShapes, body.Capacity);
        Assert.AreEqual(3, body.Shapes, "the insert and the two selects");
        Assert.AreEqual(3, body.Rows.Count);
        Assert.AreEqual(0, body.Omitted);
        Assert.AreEqual(0, body.UncountedExecutions);

        DashboardStatementStatsRow byId = body.Rows.Single(row => row.Sql.StartsWith("SELECT name FROM", StringComparison.Ordinal));
        Assert.AreEqual(12, byId.Calls);
        Assert.AreEqual("select", byId.Kind);
        Assert.AreEqual(db, byId.Database);
        Assert.AreEqual(12, byId.RowsReturned);
        Assert.AreEqual(0, byId.FullScans);
        Assert.AreEqual(byId.TotalMs / 12, byId.MeanMs, 0.0001);
        Assert.IsFalse(byId.Truncated);

        DashboardStatementStatsRow scan = body.Rows.Single(row => row.Sql.Contains("LIKE", StringComparison.Ordinal));
        Assert.AreEqual(3, scan.Calls);
        Assert.AreEqual(3, scan.FullScans);
        Assert.AreEqual(60, scan.RowsRead);

        for (int i = 1; i < body.Rows.Count; i++)
            Assert.GreaterOrEqual(body.Rows[i - 1].TotalMs, body.Rows[i].TotalMs, "highest total first");

        Assert.AreEqual(body.Rows.Sum(row => row.TotalMs), body.TotalMs, 0.0001);
    }

    /// <summary>
    /// Above the cap, the rows kept are the ones with the highest total time, and the total still covers
    /// the rows that were dropped. The statement's own order is by coefficient of variation, so a cap
    /// applied before the sort would keep the wrong rows.
    /// </summary>
    [Test]
    public async Task TheCapKeepsTheHighestTotalsAndTheTotalCoversEveryShape()
    {
        CamusDBOptions options = Recording;
        (string db, CommandExecutor executor) = await SetupAsync(options);

        for (int i = 0; i < RowCap + 9; i++)
            await RunDistinctShapeAsync(executor, db, i);

        DashboardStatementStatsResponse body = await ReadAsync(executor, options);
        List<double> all = (await QueryAsync(executor, "", "SHOW STATEMENT STATS"))
            .Select(row => row.Row["total_ms"].FloatValue).OrderByDescending(ms => ms).ToList();

        Assert.AreEqual(RowCap + 10, all.Count, "the distinct selects and the insert");
        Assert.AreEqual(all.Count, body.Shapes);
        Assert.AreEqual(RowCap, body.Rows.Count);
        Assert.AreEqual(10, body.Omitted);
        Assert.AreEqual(all.Sum(), body.TotalMs, 0.0001);
        CollectionAssert.AreEqual(all.Take(RowCap).ToList(), body.Rows.Select(row => row.TotalMs).ToList());
    }

    [Test]
    public async Task NeverRecordedIsReportedAsOffWithNoRows()
    {
        (string db, CommandExecutor executor) = await SetupAsync(Options);
        await QueryAsync(executor, db, "SELECT * FROM robots");

        DashboardStatementStatsResponse body = await ReadAsync(executor, Options);

        Assert.AreEqual("ok", body.Status);
        Assert.IsFalse(body.RecordingEnabled);
        Assert.IsEmpty(body.Rows);
        Assert.AreEqual(0, body.TotalMs);
        Assert.IsNull(body.UncountedExecutions);
    }

    /// <summary>Turning the setting off on a running engine keeps the totals, and the endpoint still serves them.</summary>
    [Test]
    public async Task TotalsTakenBeforeRecordingStoppedAreStillServed()
    {
        (string db, CommandExecutor executor) = await SetupAsync(Recording);
        await QueryAsync(executor, db, "SELECT name FROM robots WHERE id = 1");

        CamusDBOptions stopped = Recording with { StatementStatsEnabled = false };
        executor.ApplyOptions(stopped);
        await QueryAsync(executor, db, "SELECT name FROM robots WHERE id = 2");

        DashboardStatementStatsResponse body = await ReadAsync(executor, stopped);

        Assert.IsFalse(body.RecordingEnabled);
        Assert.AreEqual(1, body.Rows.Single(row => row.Kind == "select").Calls, "the statement after the change is not counted");
    }

    /// <summary>
    /// The counter moves once per refused execution. Three executions of one refused shape are three,
    /// which is why the field counts executions and not shapes.
    /// </summary>
    [Test]
    public async Task AFullTableReportsTheExecutionsItDidNotCount()
    {
        // Two slots, held by two shapes that ran twice a moment ago. Neither can be evicted.
        CamusDBOptions options = Recording with { StatementStatsMaxShapes = 2 };
        (string db, CommandExecutor executor) = await SetupAsync(options);

        for (int i = 0; i < 2; i++)
        {
            await RunDistinctShapeAsync(executor, db, 1);
            await RunDistinctShapeAsync(executor, db, 2);
        }

        for (int i = 0; i < 3; i++)
            await RunDistinctShapeAsync(executor, db, 3);

        DashboardStatementStatsResponse body = await ReadAsync(executor, options);

        Assert.AreEqual(2, body.Shapes);
        Assert.AreEqual(2, body.Capacity);
        Assert.AreEqual(3, body.UncountedExecutions);
    }

    /// <summary>With engine metrics off the counter cannot be read, and the answer is null and never 0.</summary>
    [Test]
    public async Task TheUncountedExecutionsAreNullWhenEngineMetricsAreOff()
    {
        CamusDBOptions options = Recording with { StatementStatsMaxShapes = 2, EngineMetricsEnabled = false };
        (string db, CommandExecutor executor) = await SetupAsync(options);

        for (int i = 1; i <= 3; i++)
            await RunDistinctShapeAsync(executor, db, i);

        DashboardStatementStatsResponse body = await ReadAsync(executor, options);

        Assert.AreEqual(2, body.Shapes);
        Assert.IsNull(body.UncountedExecutions);
    }

    [Test]
    public async Task LongSampleTextIsCutAndFlagged()
    {
        CamusDBOptions options = Recording;
        (string db, CommandExecutor executor) = await SetupAsync(options);

        string wide = string.Join(" OR ", Enumerable.Range(0, 60).Select(i => $"name = 'padding value {i}'"));
        await QueryAsync(executor, db, $"SELECT * FROM robots WHERE {wide}");

        DashboardStatementStatsRow row = (await ReadAsync(executor, options)).Rows.Single(r => r.Kind == "select");

        Assert.AreEqual(300, row.Sql.Length);
        Assert.IsTrue(row.Truncated);
    }

    [Test]
    public async Task PollingAddsNothingToTheStatistics()
    {
        CamusDBOptions options = Recording;
        (string db, CommandExecutor executor) = await SetupAsync(options);
        await QueryAsync(executor, db, "SELECT * FROM robots");

        DashboardStatementStatsResponse first = await ReadAsync(executor, options);
        for (int i = 0; i < 5; i++)
            await ReadAsync(executor, options);
        DashboardStatementStatsResponse last = await ReadAsync(executor, options);

        Assert.AreEqual(first.Shapes, last.Shapes);
        Assert.AreEqual(first.TotalMs, last.TotalMs);
        CollectionAssert.AreEqual(first.Rows, last.Rows);
    }

    /// <summary>The sample text holds another user's literals, so the statement's superuser bar must reach the endpoint.</summary>
    [Test]
    public async Task ANonSuperuserIsRefused()
    {
        CamusDBOptions guarded = Recording with { AuthenticationEnabled = true };
        (string _, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase(guarded);

        JsonResult refused = (JsonResult)await Dashboard(executor, guarded,
            new Principal("dash_reader", isSuperuser: false, grants: [])).GetStatementStats();

        Assert.AreEqual(StatusCodes.Status403Forbidden, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, ((DashboardFailureResponse)refused.Value!).Code);
    }
}
