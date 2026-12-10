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
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Extensions;

namespace CamusDB.Tests.InlineFunctions;

/// <summary>
/// The engine, the database and the users of the <c>EXECUTE</c> tests. The database has the extension
/// <c>good</c>, the inline function <c>plus_one</c> and the inline procedure <c>note</c>. The user
/// <c>author</c> owns the two, and the user <c>app</c> can read, write and create tables and has no grant on a
/// routine.
///
/// <para>A <see cref="Principal"/> holds the grants of the time it was resolved, as a login does, so a test
/// logs a user in again to see a grant to that user. A change for <c>PUBLIC</c> needs no new login.</para>
/// </summary>
internal abstract class ExecutePrivilegeTestBase : ExtensionTestBase
{
    protected const string PlusOne = "FUNCTION plus_one(n INT64) RETURNS INT64 LANGUAGE csharp AS $$ return n + 1; $$";

    protected const string Note =
        "PROCEDURE note(line STRING) LANGUAGE csharp AS $$ await Sql.Set(\"l\", line).ExecuteAsync(\"INSERT INTO log (line) VALUES (@l)\"); $$";

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        InlineFunctionsEnabled = true,
        InlineProceduresEnabled = true,
        InlineTriggersEnabled = true,
        AuthenticationEnabled = true,
        AccessTokenServerKey = "test-key-padded-to-meet-the-32-byte-secret-floor",
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-pw",
        ExtensionAssemblies = [FixturePath("Fixture.Good"), FixturePath("Fixture.Rich")],
    };

    /// <summary>An engine with a result cache, which the shared fixture leaves out.</summary>
    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options) =>
        new(new CommandValidator(options), new CatalogsManager(logger), logger, options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false,
            cache: new QueryResultCache(options, sweepIntervalMs: -1));

    protected sealed record Site(CommandExecutor Executor, string Database, Principal Root, Principal Author, Principal App);

    protected static async Task<Principal> Login(CommandExecutor ex, string user, string password = "pw")
        => await ex.ResolvePrincipalAsync((await ex.LoginAsync(user, password)).Token);

    /// <summary>Runs a statement of the authentication catalog in no database, and returns its warning.</summary>
    protected static async Task<string?> Server(CommandExecutor ex, string sql, Principal? p)
        => (await ex.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: "", sql: sql, parameters: null, principal: p))).Warning;

    protected static async Task<string?> Ddl(CommandExecutor ex, string db, string sql, Principal? p)
    {
        DatabaseDescriptor d = await ex.OpenDatabase(db);
        KvTransaction tx = await d.Transactions.BeginAsync();

        try
        {
            ExecuteDDLSQLResult result = await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null, p));
            await d.Transactions.CommitAsync(tx);
            return result.Warning;
        }
        finally
        {
            await d.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    protected static async Task Dml(CommandExecutor ex, string db, string sql, Principal? p)
    {
        DatabaseDescriptor d = await ex.OpenDatabase(db);
        KvTransaction tx = await d.Transactions.BeginAsync();

        try
        {
            await ex.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null, p));
            await d.Transactions.CommitAsync(tx);
        }
        finally
        {
            await d.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    protected static async Task<List<QueryResultRow>> Query(CommandExecutor ex, string db, string sql, Principal? p)
    {
        DatabaseDescriptor d = await ex.OpenDatabase(db);
        KvTransaction tx = await d.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await ex.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null, p));
            List<QueryResultRow> rows = await cursor.ToListAsync();
            await d.Transactions.CommitAsync(tx);
            return rows;
        }
        finally
        {
            await d.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>Runs a read outside a transaction, the only kind that the result cache serves, and returns what the cache did.</summary>
    protected static async Task<QueryCacheStatus> CachedQuery(CommandExecutor ex, string db, string sql, Principal p)
    {
        CacheMetadataHolder cache = new();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await ex.ExecuteSQLQuery(
            new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), db, sql, null, p), cache);

        Assert.AreEqual(1, (await cursor.ToListAsync()).Count, sql);
        return cache.Status;
    }

    /// <summary>The value of a SELECT of one INT64 column over one row.</summary>
    protected static async Task<long> Long(CommandExecutor ex, string db, string sql, Principal? p) =>
        (await Query(ex, db, sql, p)).Single().Row.Values.Single().LongValue;

    /// <summary>The rows of a <c>SHOW GRANTS</c>, as <c>user | object | privileges</c> with the database name replaced by <c>db</c>.</summary>
    protected static async Task<string[]> Grants(CommandExecutor ex, string db, string sql, Principal? p) =>
        (await Query(ex, db, sql, p))
            .Select(r => $"{r.Row["user"].StrValue} | {r.Row["object"].StrValue!.Replace(db, "db")} | {r.Row["privileges"].StrValue}")
            .ToArray();

    protected static async Task<string[]> Lines(Site site) =>
        (await Query(site.Executor, site.Database, "SELECT line FROM log", site.Root)).Select(r => r.Row["line"].StrValue!).Order(StringComparer.Ordinal).ToArray();

    protected static CamusDBException Fails(Func<Task> action, string? because = null) =>
        Assert.ThrowsAsync<CamusDBException>(async () => await action(), because)!;

    /// <summary>Checks that <paramref name="action"/> is refused for a missing EXECUTE privilege, and returns the message.</summary>
    protected static string Refused(Func<Task> action, string? because = null)
    {
        CamusDBException refused = Fails(action, because);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, refused.Code, $"{because}: {refused.Message}");
        StringAssert.Contains("EXECUTE", refused.Message, because);
        return refused.Message;
    }

    protected async Task<Site> Start(CamusDBOptions? options = null)
    {
        CommandExecutor ex = options is null ? CreateCommandExecutor() : CreateCommandExecutor(options);
        string db = "exec" + Guid.NewGuid().ToString("n");
        await ex.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, ex);

        await ex.EnsureBootstrapSuperuserAsync(Options.BootstrapSuperuser, Options.BootstrapSuperuserPassword);
        Principal root = await Login(ex, "root", "root-pw");

        await Ddl(ex, db, "CREATE TABLE items (id INT64 PRIMARY KEY, n INT64, name STRING)", root);
        await Ddl(ex, db, "CREATE TABLE log (id OID PRIMARY KEY DEFAULT (gen_id()), line STRING)", root);
        await Dml(ex, db, "INSERT INTO items (id, n, name) VALUES (1, 10, 'a'), (2, 20, 'b')", root);

        await Server(ex, "CREATE USER author IDENTIFIED BY 'pw'", root);
        await Server(ex, $"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, CREATE TABLE, ALTER ON {db}.* TO author", root);
        await Server(ex, "CREATE USER app IDENTIFIED BY 'pw'", root);
        await Server(ex, $"GRANT ALL PRIVILEGES ON {db}.* TO app", root);

        Principal author = await Login(ex, "author");
        await Ddl(ex, db, "CREATE EXTENSION good", root);
        await Ddl(ex, db, "CREATE " + PlusOne, author);
        await Ddl(ex, db, "CREATE " + Note, author);

        return new Site(ex, db, root, author, await Login(ex, "app"));
    }
}
