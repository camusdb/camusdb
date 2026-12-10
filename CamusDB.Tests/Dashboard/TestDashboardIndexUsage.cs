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
using CamusDB.Core.Catalogs.Models;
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

    /// <summary>
    /// On a standalone node cluster scope is this node alone. The flags, the order and the sums are those
    /// of node scope, and each row lists the one node.
    /// </summary>
    [Test]
    public async Task ClusterScopeOnAStandaloneNodeFlagsWhatNodeScopeFlags()
    {
        (string db, _, CommandExecutor executor) = await SetupAsync(Options);

        DashboardIndexUsageResponse local = await ReadAsync(executor, db, Options);
        DashboardIndexUsageResponse cluster = (DashboardIndexUsageResponse)
            ((JsonResult)await Dashboard(executor, Options).GetIndexUsage(db, "cluster")).Value!;

        Assert.AreEqual(("node", "cluster"), (local.Scope, cluster.Scope));
        Assert.IsEmpty(local.Nodes);
        Assert.AreEqual(new DashboardIndexUsageNode(local.Node, Counting: true, Error: null), cluster.Nodes.Single());
        Assert.AreEqual(1, cluster.WithoutReads);
        CollectionAssert.AreEqual(local.Rows, cluster.Rows.Select(row => row with { Nodes = null }));
        Assert.IsTrue(cluster.Rows.All(row => row.Nodes!.Single().Node == local.Node));

        CamusDBOptions stopped = Options with { IndexUsageEnabled = false };
        executor.ApplyOptions(stopped);
        DashboardIndexUsageResponse off = (DashboardIndexUsageResponse)
            ((JsonResult)await Dashboard(executor, stopped).GetIndexUsage(db, "cluster")).Value!;
        Assert.IsFalse(off.CountingEnabled);
        Assert.AreEqual(0, off.WithoutReads);

        JsonResult unknown = (JsonResult)await Dashboard(executor, Options).GetIndexUsage(db, "rack");
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ((DashboardFailureResponse)unknown.Value!).Code);
    }

    private static QueryResultRow ClusterRow(string node, long reads, long writes, string? lastRead, string since, bool counting = true, string? error = null)
    {
        ColumnValue Text(string? value) => value is null || error is not null ? ColumnValue.Null : new ColumnValue(ColumnType.String, value);
        ColumnValue Count(long value) => error is not null ? ColumnValue.Null : new ColumnValue(ColumnType.Integer64, value);

        return new QueryResultRow(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
        {
            ["node"] = new ColumnValue(ColumnType.String, node),
            ["table"] = Text("robots"),
            ["index"] = Text("year_idx"),
            ["unique"] = error is null ? ColumnValue.FromBool(false) : ColumnValue.Null,
            ["reads"] = Count(reads),
            ["constraint_reads"] = Count(reads * 2),
            ["entries_read"] = Count(reads * 3),
            ["writes"] = Count(writes),
            ["last_read_at"] = Text(lastRead),
            ["tracked_since"] = Text(since),
            ["counting"] = error is null ? ColumnValue.FromBool(counting) : ColumnValue.Null,
            ["error"] = error is null ? ColumnValue.Null : new ColumnValue(ColumnType.String, error),
        });
    }

    private static DashboardIndexUsageResponse Merge(string[] roster, params QueryResultRow[] rows)
    {
        DashboardIndexUsageResponse response = new();
        DashboardController.MergeClusterIndexUsage(response, rows, roster);
        return response;
    }

    /// <summary>
    /// Counts add up, the newest read wins, and the start is the latest one: before it, at least one node
    /// was not counting, so the sums do not cover that time.
    /// </summary>
    [Test]
    public void NodesMergeIntoSumsTheNewestReadAndTheLatestStart()
    {
        DashboardIndexUsageRow row = Merge(["n1", "n2", "n3"],
            ClusterRow("n1", reads: 0, writes: 4, lastRead: null, "2026-12-01T00:00:00.000Z"),
            ClusterRow("n2", reads: 10, writes: 40, "2026-12-05T10:00:00.000Z", "2026-12-03T00:00:00.000Z"),
            ClusterRow("n3", reads: 100, writes: 400, "2026-12-04T10:00:00.000Z", "2026-12-02T00:00:00.000Z")).Rows.Single();

        Assert.AreEqual((110, 220, 330, 444), (row.Reads, row.ConstraintReads, row.EntriesRead, row.Writes));
        Assert.AreEqual("2026-12-05T10:00:00.000Z", row.LastReadAt);
        Assert.AreEqual("2026-12-03T00:00:00.000Z", row.TrackedSince);
        Assert.AreEqual(3, row.Nodes!.Count);
        Assert.IsFalse(row.NoReads);
    }

    /// <summary>
    /// The flag needs every roster member. A member the statement did not ask, because this node's peer
    /// list does not have it yet, gives no row and no error row, and it still keeps the flag off.
    /// </summary>
    [Test]
    public void AnIndexIsFlaggedOnlyWhenEveryRosterMemberAnsweredAndCounts()
    {
        const string since = "2026-12-01T00:00:00.000Z";
        QueryResultRow n1 = ClusterRow("n1", reads: 0, writes: 20, lastRead: null, since);
        QueryResultRow n2 = ClusterRow("n2", reads: 0, writes: 0, lastRead: null, since);

        DashboardIndexUsageResponse full = Merge(["n1", "n2"], n1, n2);
        Assert.IsTrue(full.Rows.Single().NoReads);
        Assert.IsTrue(full.CountingEnabled);

        DashboardIndexUsageResponse joined = Merge(["n1", "n2", "n3"], n1, n2);
        Assert.IsFalse(joined.Rows.Single().NoReads);
        Assert.IsTrue(joined.CountingEnabled);
        DashboardIndexUsageNode notAsked = joined.Nodes.Single(node => node.Error is not null);
        Assert.AreEqual("n3", notAsked.Node);
        Assert.IsNull(notAsked.Counting);

        DashboardIndexUsageResponse down = Merge(["n1", "n2"], ClusterRow("n2", 0, 0, null, since, error: "No answer within 2000 ms"), n1);
        Assert.IsFalse(down.Rows.Single().NoReads);
        Assert.AreEqual(2, down.Nodes.Count, "a member with an error row is listed once");
        Assert.AreEqual(1, down.Rows.Single().Nodes!.Count);

        DashboardIndexUsageResponse off = Merge(["n1", "n2"], n1, ClusterRow("n2", 0, 0, null, since, counting: false));
        Assert.IsFalse(off.Rows.Single().NoReads);
        Assert.IsFalse(off.CountingEnabled);

        // A database without an index has no row of a node that answered, so no member is called missing.
        Assert.IsEmpty(Merge(["n1", "n2"]).Nodes);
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

        foreach (string scope in new[] { "node", "cluster" })
        {
            JsonResult refused = (JsonResult)await Dashboard(executor, guarded, reader).GetIndexUsage(db, scope);
            Assert.AreEqual(StatusCodes.Status403Forbidden, refused.StatusCode, scope);
            Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, ((DashboardFailureResponse)refused.Value!).Code, scope);

            foreach (string name in new[] { db, "no_such_database" })
            {
                JsonResult hidden = (JsonResult)await Dashboard(executor, guarded, stranger).GetIndexUsage(name, scope);
                Assert.AreEqual(StatusCodes.Status404NotFound, hidden.StatusCode, $"{name}, {scope}");
                Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, ((DashboardFailureResponse)hidden.Value!).Code, $"{name}, {scope}");
            }
        }

        Assert.IsFalse(executor.IsDatabaseResident(database.Id), "a refused request must not load the database");
    }

    /// <summary>
    /// A holder of MONITOR reads the counts in both scopes, also with no grant on the database: the
    /// counts describe the node's workload, which MONITOR is the grant for.
    /// </summary>
    [Test]
    public async Task AMonitorAccountReadsBothScopesWithoutAGrantOnTheDatabase()
    {
        CamusDBOptions guarded = Options with { AuthenticationEnabled = true };
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(guarded);

        // With authentication on, every statement needs a user: the table is made by a superuser.
        Principal root = new("root", isSuperuser: true, grants: []);
        foreach (string sql in new[] { "CREATE TABLE robots (id INT64 PRIMARY KEY, year INT64)", "CREATE INDEX year_idx ON robots (year)" })
        {
            KvTransaction ddl = await database.Transactions.BeginAsync();
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, db, sql, null, root));
            await database.Transactions.CommitAsync(ddl);
        }

        KvTransaction write = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(write, db, "INSERT INTO robots (id, year) VALUES (1, 2001), (2, 2002)", null, root));
        await database.Transactions.CommitAsync(write);

        Principal monitor = new("dash_monitor", isSuperuser: false, grants:
        [
            new GrantRecord
            {
                User = "dash_monitor",
                Scope = new GrantScope { Kind = GrantScopeKind.Global, DatabaseId = "" },
                Privileges = Privilege.Monitor,
            },
        ]);

        foreach (string scope in new[] { "node", "cluster" })
        {
            JsonResult served = (JsonResult)await Dashboard(executor, guarded, monitor).GetIndexUsage(db, scope);
            DashboardIndexUsageResponse response = (DashboardIndexUsageResponse)served.Value!;
            Assert.AreEqual(scope, response.Scope);
            Assert.That(response.Rows.Single(r => r.Index == "year_idx").NoReads, Is.True, scope);
        }
    }
}
