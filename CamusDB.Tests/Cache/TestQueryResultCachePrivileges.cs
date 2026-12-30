/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Auth;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cache;

/// <summary>
/// An entry of the result cache is shared by every user, and a hit does no bind, which is where a run checks the
/// privileges. These tests check that a hit asks for the same privileges as a run, with the same error.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCachePrivileges : ResultCacheStatementTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        AuthenticationEnabled = true,
        AccessTokenServerKey = "test-key-padded-to-meet-the-32-byte-secret-floor",
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-pw",
    };

    private CommandExecutor executor = null!;

    private DatabaseDescriptor database = null!;

    private string dbname = null!;

    private Principal root = null!;

    private async Task<Principal> Login(string user, string password = "pw") =>
        await executor.ResolvePrincipalAsync((await executor.LoginAsync(user, password)).Token);

    /// <summary>Runs a statement of the authentication catalog. <c>$</c> stands for the database.</summary>
    private Task Server(string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: "", sql: sql.Replace("$", dbname), parameters: null, principal: root));

    private async Task DdlAs(Principal user, string sql) =>
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(await database.Transactions.BeginAsync(), dbname, sql, null, user));

    private async Task<(int Rows, QueryCacheStatus Status)> SelectAs(Principal user, string sql)
    {
        CacheMetadataHolder meta = new();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(database.Transactions.BeginReadOnly(), dbname, sql, null, user), meta);

        return (await cursor.CountAsync(), meta.Status);
    }

    /// <summary>
    /// Checks that <paramref name="user"/> gets the error of a run from an entry that exists, and that
    /// <paramref name="other"/> still gets the entry.
    /// </summary>
    private async Task AssertRefusedAsInARun(Principal user, Principal other, string sql)
    {
        CamusDBException run = Assert.ThrowsAsync<CamusDBException>(() => SelectAs(user, sql.Replace(" {cache=c}", "")), sql)!;
        Assert.That(run.Code, Is.EqualTo(CamusDBErrorCodes.InsufficientPrivilege));

        Assert.That((await SelectAs(other, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit), "the entry is there: " + sql);

        CamusDBException cached = Assert.ThrowsAsync<CamusDBException>(() => SelectAs(user, sql), sql)!;
        Assert.That((cached.Code, cached.Message), Is.EqualTo((run.Code, run.Message)), sql);
    }

    /// <summary>
    /// The tables orders and refunds, the view <c>joined</c> over the two of them that <c>owner</c> has, and the view
    /// <c>again</c> of <c>second</c> over that view.
    /// </summary>
    [SetUp]
    public async Task CreateUsersAndViews()
    {
        executor = CreateCommandExecutor();
        dbname = "cachegrants" + Guid.NewGuid().ToString("n");
        await executor.CreateDatabase(new CreateDatabaseTicket(name: dbname, ifNotExists: false));
        TrackDatabase(dbname, executor);
        database = await executor.OpenDatabase(dbname);

        await executor.EnsureBootstrapSuperuserAsync(Options.BootstrapSuperuser, Options.BootstrapSuperuserPassword);
        root = await Login("root", "root-pw");

        await DdlAs(root, "CREATE TABLE orders (id STRING NOT NULL PRIMARY KEY, amount INT64 NOT NULL)");
        await DdlAs(root, "CREATE TABLE refunds (id STRING NOT NULL PRIMARY KEY, order_id STRING NOT NULL)");

        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, "INSERT INTO orders (id, amount) VALUES ('a', 1), ('b', 2)", null, root));
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, "INSERT INTO refunds (id, order_id) VALUES ('r1', 'b')", null, root));
        await database.Transactions.CommitAsync(tx);

        foreach (string user in (string[])["owner", "second", "reader"])
            await Server($"CREATE USER {user} IDENTIFIED BY 'pw'");

        await Server("GRANT CREATE TABLE ON $.* TO owner");
        await Server("GRANT SELECT ON $.orders TO owner");
        await Server("GRANT SELECT ON $.refunds TO owner");
        await DdlAs(await Login("owner"), "CREATE VIEW joined AS SELECT o.id, r.id AS r FROM orders o JOIN refunds r ON r.order_id = o.id");

        await Server("GRANT CREATE TABLE ON $.* TO second");
        await Server("GRANT SELECT ON $.joined TO second");
        await DdlAs(await Login("second"), "CREATE VIEW again AS SELECT id FROM joined");
    }

    [TestCase("SELECT o.id FROM orders o {cache=c} JOIN refunds r ON r.order_id = o.id", TestName = "ALostTable_OfAJoin")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id IN (SELECT order_id FROM refunds)", TestName = "ALostTable_OfASubquery")]
    [TestCase("SELECT id FROM orders o {cache=c} WHERE amount = 9 OR EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = o.id)", TestName = "ALostTable_OfASubqueryOfEachRow")]
    [TestCase("SELECT id, (SELECT COUNT(*) FROM refunds) AS n FROM orders {cache=c}", TestName = "ALostTable_OfTheSelectList")]
    [TestCase("SELECT d.order_id FROM (SELECT order_id FROM refunds {cache=c}) AS d JOIN orders o ON o.id = d.order_id", TestName = "ALostTable_OfADerivedTable")]
    [TestCase("WITH w AS (SELECT order_id FROM refunds {cache=c}) SELECT order_id FROM w", TestName = "ALostTable_OfACte")]
    [TestCase("SELECT id FROM orders {cache=c} UNION SELECT id FROM refunds", TestName = "ALostTable_OfABranchOfAUnion")]
    [TestCase("SELECT o.id, l.id AS r FROM orders o {cache=c}, LATERAL (SELECT r.id FROM refunds r WHERE r.order_id = o.id) AS l", TestName = "ALostTable_OfALateralTable")]
    [TestCase("SELECT j.id FROM joined j {cache=c} JOIN refunds r ON r.id = j.r", TestName = "ALostTable_ThatAViewReadsToo")]
    public async Task AUserWhoLosesOneTable_GetsNoHit(string sql)
    {
        await Server("GRANT SELECT ON $.orders TO reader");
        await Server("GRANT SELECT ON $.refunds TO reader");
        await Server("GRANT SELECT ON $.joined TO reader");
        Principal reader = await Login("reader");

        Assert.That((await SelectAs(reader, sql)).Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That((await SelectAs(reader, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Server("REVOKE SELECT ON $.refunds FROM reader");
        await AssertRefusedAsInARun(await Login("reader"), root, sql);
    }

    /// <summary>The reader has no privilege on the tables behind the view, for a run and for a hit.</summary>
    [TestCase("SELECT id FROM joined {cache=c}", "joined", TestName = "AReaderOfAView")]
    [TestCase("SELECT id FROM again {cache=c}", "again", TestName = "AReaderOfAViewOnAView")]
    public async Task AReaderOfTheViewOnly_GetsTheHit_UntilTheViewIsLost(string sql, string view)
    {
        // A user with no grant at all in a database is told that the database does not exist.
        await Server("GRANT CREATE TABLE ON $.* TO reader");
        await Server($"GRANT SELECT ON $.{view} TO reader");
        Principal reader = await Login("reader");

        Assert.That((await SelectAs(root, sql)).Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That(await SelectAs(reader, sql), Is.EqualTo((1, QueryCacheStatus.Hit)));

        await Server($"REVOKE SELECT ON $.{view} FROM reader");
        await AssertRefusedAsInARun(await Login("reader"), root, sql);
    }

    /// <summary>
    /// The body of a view has the rights of its owner. The loss of one of them ends the hits for everybody, a
    /// superuser included.
    /// </summary>
    [TestCase("SELECT id FROM joined {cache=c}", "REVOKE SELECT ON $.refunds FROM owner", TestName = "TheOwnerOfAViewLosesATable")]
    [TestCase("SELECT id FROM again {cache=c}", "REVOKE SELECT ON $.joined FROM second", TestName = "TheOwnerOfAnOuterViewLosesTheInnerView")]
    [TestCase("SELECT id FROM again {cache=c}", "REVOKE SELECT ON $.refunds FROM owner", TestName = "TheOwnerOfAnInnerViewLosesATable")]
    public async Task AnOwnerWhoLosesAPrivilege_EndsTheHitsOfTheView(string sql, string revoke)
    {
        Assert.That((await SelectAs(root, sql)).Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That((await SelectAs(root, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Server(revoke);

        CamusDBException run = Assert.ThrowsAsync<CamusDBException>(() => SelectAs(root, sql.Replace(" {cache=c}", "")))!;
        CamusDBException cached = Assert.ThrowsAsync<CamusDBException>(() => SelectAs(root, sql))!;
        Assert.That((cached.Code, cached.Message), Is.EqualTo((run.Code, run.Message)));
        Assert.That(Cache.EntryCount, Is.EqualTo(1), "a grant change leaves the entry in the cache");
    }
}
