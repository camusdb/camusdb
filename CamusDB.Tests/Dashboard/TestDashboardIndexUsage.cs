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
/// The dashboard's index-usage endpoint. An operator can drop an index because of the row's
/// <see cref="DashboardIndexUsageRow.NoReads"/> flag, so most of these tests are about when the flag
/// must stay off. The rest pin the order, the cap, and that a refused caller opens no database.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestDashboardIndexUsage : BaseTest
{
    private const int RowCap = 200;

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

    private async Task<DashboardIndexUsageResponse> ReadAsync(CommandExecutor executor, string db, CamusDBOptions options)
    {
        JsonResult result = (JsonResult)await Dashboard(executor, options).GetIndexUsage(db);
        Assert.IsNull(result.StatusCode, "200");
        return (DashboardIndexUsageResponse)result.Value!;
    }

    private static async Task DdlAsync(CommandExecutor executor, DatabaseDescriptor database, string db, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task WriteAsync(CommandExecutor executor, DatabaseDescriptor database, string db, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task QueryAsync(CommandExecutor executor, string db, string sql)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), db, sql, null));

        await foreach (QueryResultRow _ in cursor) { }
    }

    /// <summary>
    /// A parent and a child table with twenty child rows. The child has a plain index, a unique index,
    /// and the index the engine built for the foreign key.
    /// </summary>
    private async Task<(string Db, DatabaseDescriptor Database, CommandExecutor Executor)> SetupAsync(CamusDBOptions options)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(options);

        await DdlAsync(executor, database, db, "CREATE TABLE makers (id INT64 PRIMARY KEY)");
        await DdlAsync(executor, database, db,
            "CREATE TABLE robots (id INT64 PRIMARY KEY, maker INT64, serial INT64, year INT64, " +
            "CONSTRAINT robots_maker FOREIGN KEY (maker) REFERENCES makers (id))");
        await DdlAsync(executor, database, db, "CREATE UNIQUE INDEX serial_idx ON robots (serial)");
        await DdlAsync(executor, database, db, "CREATE INDEX year_idx ON robots (year)");

        await WriteAsync(executor, database, db, "INSERT INTO makers (id) VALUES (1)");
        await WriteAsync(executor, database, db, "INSERT INTO robots (id, maker, serial, year) VALUES " +
            string.Join(", ", Enumerable.Range(1, 20).Select(i => $"({i}, 1, {i}, {2000 + i})")));

        return (db, database, executor);
    }

    private static DashboardIndexUsageRow Row(DashboardIndexUsageResponse body, string table, string index) =>
        body.Rows.Single(row => row.Table == table && row.Index == index);

    [Test]
    public async Task AnIndexThatOnlyTakesWritesComesFirstAndIsFlagged()
    {
        (string db, _, CommandExecutor executor) = await SetupAsync(Options);

        DashboardIndexUsageResponse body = await ReadAsync(executor, db, Options);

        Assert.AreEqual(db, body.Database);
        Assert.IsTrue(body.CountingEnabled);
        Assert.AreEqual(1, body.WithoutReads);
        Assert.AreEqual(body.Rows.Count, body.Indexes);
        Assert.AreEqual(0, body.Omitted);

        DashboardIndexUsageRow first = body.Rows[0];
        Assert.AreEqual(("robots", "year_idx"), (first.Table, first.Index));
        Assert.IsTrue(first.NoReads);
        Assert.AreEqual(0, first.Reads);
        Assert.AreEqual(20, first.Writes);
        Assert.IsNull(first.LastReadAt);
        Assert.IsNotEmpty(first.TrackedSince);

        List<long> rest = body.Rows.Skip(1).Select(row => row.Writes).ToList();
        CollectionAssert.AreEqual(rest.OrderByDescending(writes => writes).ToList(), rest, "then by writes");
    }

    /// <summary>
    /// The foreign key's own index has the counts of an unread index: writes, and no read of either
    /// kind. SQL cannot drop it alone, so it is not flagged. A unique index and the primary key enforce
    /// a constraint.
    /// </summary>
    [Test]
    public async Task IndexesThatEnforceAConstraintOrBelongToTheEngineAreNotFlagged()
    {
        (string db, _, CommandExecutor executor) = await SetupAsync(Options);

        DashboardIndexUsageResponse body = await ReadAsync(executor, db, Options);

        DashboardIndexUsageRow foreignKey = body.Rows.Single(row => row.Index.StartsWith("~fk_", StringComparison.Ordinal));
        Assert.AreEqual((0, 0, 20), (foreignKey.Reads, foreignKey.ConstraintReads, foreignKey.Writes));
        Assert.IsFalse(foreignKey.Unique);
        Assert.IsFalse(foreignKey.NoReads);

        DashboardIndexUsageRow serial = Row(body, "robots", "serial_idx");
        Assert.IsTrue(serial.Unique);
        Assert.IsFalse(serial.NoReads);

        DashboardIndexUsageRow primary = Row(body, "robots", "~pk");
        Assert.IsTrue(primary.Unique);
        Assert.IsFalse(primary.NoReads);
    }

    [Test]
    public async Task OneReadThroughTheIndexClearsTheFlag()
    {
        (string db, _, CommandExecutor executor) = await SetupAsync(Options);
        await QueryAsync(executor, db, "SELECT * FROM robots@{FORCE_INDEX=year_idx} WHERE year = 2003");

        DashboardIndexUsageResponse body = await ReadAsync(executor, db, Options);
        DashboardIndexUsageRow year = Row(body, "robots", "year_idx");

        Assert.AreEqual(1, year.Reads);
        Assert.IsNotNull(year.LastReadAt);
        Assert.IsFalse(year.NoReads);
        Assert.AreEqual(0, body.WithoutReads);
    }

    /// <summary>
    /// With counting off, a read is not counted, so "no reads" would be a claim the counts cannot
    /// support. The counts stay, and no row is flagged.
    /// </summary>
    [Test]
    public async Task NothingIsFlaggedWhileCountingIsOff()
    {
        (string db, _, CommandExecutor executor) = await SetupAsync(Options);

        CamusDBOptions stopped = Options with { IndexUsageEnabled = false };
        executor.ApplyOptions(stopped);
        await QueryAsync(executor, db, "SELECT * FROM robots@{FORCE_INDEX=year_idx} WHERE year = 2003");

        DashboardIndexUsageResponse body = await ReadAsync(executor, db, stopped);
        DashboardIndexUsageRow year = Row(body, "robots", "year_idx");

        Assert.IsFalse(body.CountingEnabled);
        Assert.AreEqual((0, 20), (year.Reads, year.Writes), "the read was not counted and the writes were kept");
        Assert.IsFalse(year.NoReads);
        Assert.AreEqual(0, body.WithoutReads);
    }

    /// <summary>Above the cap, the flagged index and the ones with the most writes are kept.</summary>
    [Test]
    public async Task TheCapKeepsTheFlaggedIndexAndCountsTheRest()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(Options);

        // Each table brings its primary key, and none of them has a write.
        for (int i = 0; i < RowCap; i++)
            await DdlAsync(executor, database, db, $"CREATE TABLE filler{i} (id INT64 PRIMARY KEY)");

        DashboardIndexUsageResponse body = await ReadAsync(executor, db, Options);

        Assert.AreEqual(RowCap, body.Rows.Count);
        Assert.AreEqual(body.Indexes - RowCap, body.Omitted);
        Assert.AreEqual(5, body.Omitted, "the two tables of the setup have five indexes");
        Assert.AreEqual("year_idx", body.Rows[0].Index);
        Assert.IsTrue(body.Rows.Take(5).All(row => !row.Table.StartsWith("filler", StringComparison.Ordinal)));
    }

    [Test]
    public async Task AMissingDatabaseAnswersTheEnginesOwnError()
    {
        (_, _, CommandExecutor executor) = await CreateDatabase();

        JsonResult result = (JsonResult)await Dashboard(executor, Options).GetIndexUsage("no_such_database");

        Assert.AreEqual(StatusCodes.Status404NotFound, result.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, ((DashboardFailureResponse)result.Value!).Code);
    }

    /// <summary>
    /// The privilege check comes before the open, so a refused request leaves the database out of
    /// memory. A caller with a grant on the database is told that the counts need a superuser. A caller
    /// with none gets the answer of a name that does not exist.
    /// </summary>
    [Test]
    public async Task ANonSuperuserIsRefusedBeforeTheDatabaseOpens()
    {
        CamusDBOptions guarded = Options with { AuthenticationEnabled = true };
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(guarded);

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        Assert.IsFalse(executor.IsDatabaseResident(database.Id), "closed before the request");

        Principal reader = new("dash_reader", isSuperuser: false, grants:
        [
            new GrantRecord
            {
                User = "dash_reader",
                Scope = new GrantScope { Kind = GrantScopeKind.Database, DatabaseId = database.Id },
                Privileges = Privilege.All,
            },
        ]);
        Principal stranger = new("dash_stranger", isSuperuser: false, grants: []);

        JsonResult refused = (JsonResult)await Dashboard(executor, guarded, reader).GetIndexUsage(db);
        Assert.AreEqual(StatusCodes.Status403Forbidden, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, ((DashboardFailureResponse)refused.Value!).Code);

        foreach (string name in new[] { db, "no_such_database" })
        {
            JsonResult hidden = (JsonResult)await Dashboard(executor, guarded, stranger).GetIndexUsage(name);
            Assert.AreEqual(StatusCodes.Status404NotFound, hidden.StatusCode, name);
            Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, ((DashboardFailureResponse)hidden.Value!).Code, name);
        }

        Assert.IsFalse(executor.IsDatabaseResident(database.Id), "a refused request must not load the database");
    }
}
