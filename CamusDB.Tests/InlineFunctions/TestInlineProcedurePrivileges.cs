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
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Extensions;

namespace CamusDB.Tests.InlineFunctions;

/// <summary>
/// Who can define, change and call an inline procedure, and whose rights its SQL runs with, with
/// authentication on. <c>CREATE PROCEDURE</c> needs the <c>CREATE</c> privilege. The owner and superusers
/// replace, drop and call it, and <c>GRANT EXECUTE</c> lets another user call it. The SQL of the body has the owner's rights for every caller, so a superuser's
/// call lends the body nothing. <c>OWNER TO</c> another user needs a superuser, because the body then runs
/// with the rights of that user. An owner who is gone fails the call closed.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestInlineProcedurePrivileges : ExtensionTestBase
{
    private const string Note =
        "PROCEDURE note(line STRING) LANGUAGE csharp AS $$ await Sql.Set(\"l\", line).ExecuteAsync(\"INSERT INTO log (line) VALUES (@l)\"); $$";

    /// <summary>A body that writes the table that only a superuser can write.</summary>
    private const string Steal =
        "PROCEDURE steal() LANGUAGE csharp AS $$ await Sql.ExecuteAsync(\"UPDATE secrets SET v = 'stolen' WHERE id = 1\"); $$";

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        InlineFunctionsEnabled = true,
        InlineProceduresEnabled = true,
        AuthenticationEnabled = true,
        AccessTokenServerKey = "test-key-padded-to-meet-the-32-byte-secret-floor",
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-pw",
    };

    private static async Task<Principal> Login(CommandExecutor ex, string u, string p = "pw")
        => await ex.ResolvePrincipalAsync((await ex.LoginAsync(u, p)).Token);

    private static Task ServerDdl(CommandExecutor ex, string sql, Principal? p)
        => ex.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: "", sql: sql, parameters: null, principal: p));

    private static async Task Ddl(CommandExecutor ex, string db, string sql, Principal? p)
    {
        DatabaseDescriptor d = await ex.OpenDatabase(db);
        KvTransaction tx = await d.Transactions.BeginAsync();

        try
        {
            await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null, p));
            await d.Transactions.CommitAsync(tx);
        }
        finally
        {
            await d.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task Dml(CommandExecutor ex, string db, string sql, Principal? p)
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

    private static async Task<List<QueryResultRow>> Query(CommandExecutor ex, string db, string sql, Principal? p)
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

    private static async Task<string[]> Lines(CommandExecutor ex, string db, Principal root) =>
        (await Query(ex, db, "SELECT line FROM log", root)).Select(r => r.Row["line"].StrValue!).Order(StringComparer.Ordinal).ToArray();

    private static async Task<string?> Secret(CommandExecutor ex, string db, Principal root) =>
        (await Query(ex, db, "SELECT v FROM secrets WHERE id = 1", root)).Single().Row["v"].StrValue;

    private static CamusDBException Fails(Func<Task> action) => Assert.ThrowsAsync<CamusDBException>(async () => await action())!;

    private static string Code(Func<Task> action) => Fails(action).Code;

    private async Task<(CommandExecutor Executor, string Database, Principal Root)> Start(CamusDBOptions? options = null)
    {
        CommandExecutor ex = options is null ? CreateCommandExecutor() : CreateCommandExecutor(options);
        string db = "prauth" + Guid.NewGuid().ToString("n");
        await ex.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, ex);

        await ex.EnsureBootstrapSuperuserAsync(Options.BootstrapSuperuser, Options.BootstrapSuperuserPassword);
        Principal root = await Login(ex, "root", "root-pw");

        await Ddl(ex, db, "CREATE TABLE log (id OID PRIMARY KEY DEFAULT (gen_id()), line STRING)", root);
        await Ddl(ex, db, "CREATE TABLE secrets (id INT64 PRIMARY KEY, v STRING)", root);
        await Dml(ex, db, "INSERT INTO secrets (id, v) VALUES (1, 'kept')", root);
        return (ex, db, root);
    }

    /// <summary>A user with the CREATE privilege on the database and INSERT on the table <c>log</c>.</summary>
    private static async Task<Principal> Author(CommandExecutor ex, string db, Principal root, string name = "author")
    {
        await ServerDdl(ex, $"CREATE USER {name} IDENTIFIED BY 'pw'", root);
        await ServerDdl(ex, $"GRANT CREATE ON {db}.* TO {name}", root);
        await ServerDdl(ex, $"GRANT INSERT ON {db}.log TO {name}", root);
        return await Login(ex, name);
    }

    /// <summary>A user who can read and write every table and who holds no CREATE privilege.</summary>
    private static async Task<Principal> Other(CommandExecutor ex, string db, Principal root)
    {
        await ServerDdl(ex, "CREATE USER other IDENTIFIED BY 'pw'", root);
        await ServerDdl(ex, $"GRANT SELECT, INSERT, UPDATE ON {db}.* TO other", root);
        return await Login(ex, "other");
    }

    [Test]
    public async Task Create_NeedsTheCreatePrivilege_AndRecordsTheOwner()
    {
        (CommandExecutor ex, string db, Principal root) = await Start();
        Principal other = await Other(ex, db, root);
        Principal author = await Author(ex, db, root);

        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Ddl(ex, db, "CREATE " + Note, other)));
        await Ddl(ex, db, "CREATE " + Note, author);

        InlineProcedureDefinition record = (await ex.OpenDatabase(db)).Schema.Procedures["note"];
        Assert.AreEqual("author", record.Owner);
        Assert.AreEqual(author.UserId, record.OwnerId);
    }

    [Test]
    public async Task OnlyTheOwnerAndSuperusers_CanCall()
    {
        (CommandExecutor ex, string db, Principal root) = await Start();
        Principal author = await Author(ex, db, root);
        Principal other = await Other(ex, db, root);
        await Ddl(ex, db, "CREATE " + Note, author);

        await Dml(ex, db, "CALL note('author')", author);
        await Dml(ex, db, "CALL note('root')", root);

        CamusDBException refused = Fails(() => Dml(ex, db, "CALL note('other')", other));
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, refused.Code);
        StringAssert.Contains(".note'", refused.Message);

        // The refusal comes before the arguments: an argument with an error does not change it.
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Dml(ex, db, "CALL note(1 / 0, 2)", other)));
        Assert.AreEqual(CamusDBErrorCodes.ProcedureNotFound, Code(() => Dml(ex, db, "CALL nope()", other)));

        CollectionAssert.AreEqual(new[] { "author", "root" }, await Lines(ex, db, root));
    }

    [Test]
    public async Task TheSqlRunsAsTheOwner_SoASuperusersCallLendsNoRights()
    {
        (CommandExecutor ex, string db, Principal root) = await Start();
        Principal author = await Author(ex, db, root);
        await Ddl(ex, db, "CREATE " + Steal, author);

        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Dml(ex, db, "CALL steal()", author)));
        CamusDBException refused = Fails(() => Dml(ex, db, "CALL steal()", root));
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, refused.Code,
            "a body that a user wrote does not get the rights of the superuser who calls it");
        StringAssert.StartsWith("Procedure 'steal' runs its SQL as its owner 'author', and that SQL was refused: Missing ", refused.Message);
        Assert.AreEqual("kept", await Secret(ex, db, root));

        // The right that counts is the owner's, as it is now.
        await ServerDdl(ex, $"GRANT SELECT, UPDATE ON {db}.secrets TO author", root);
        await Dml(ex, db, "CALL steal()", root);
        Assert.AreEqual("stolen", await Secret(ex, db, root));
    }

    [Test]
    public async Task CurrentUser_InTheSqlOfTheBody_IsTheOwner()
    {
        (CommandExecutor ex, string db, Principal root) = await Start();
        await Ddl(ex, db, "CREATE PROCEDURE who() LANGUAGE csharp AS $$ await Sql.ExecuteAsync(\"INSERT INTO log (line) VALUES (current_user())\"); $$",
            await Author(ex, db, root));

        await Dml(ex, db, "CALL who()", root);
        CollectionAssert.AreEqual(new[] { "author" }, await Lines(ex, db, root));
    }

    [Test]
    public async Task ABranch_HasTheProcedures_AndTheirOwnersNeedAGrantThere()
    {
        (CommandExecutor ex, string db, Principal root) = await Start();
        Principal author = await Author(ex, db, root);
        await Ddl(ex, db, "CREATE " + Note, author);

        string branch = "b" + db;
        await ServerDdl(ex, $"CREATE DATABASE {branch} BRANCH FROM {db}", root);
        TrackDatabase(branch, ex);

        // The owner has no grant on the branch. The caller sees the branch, so the error names the owner.
        CamusDBException refused = Fails(() => Dml(ex, branch, "CALL note('x')", root));
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, refused.Code, refused.Message);
        StringAssert.StartsWith($"Procedure 'note' runs its SQL as its owner 'author', who has no privilege on database '{branch}'", refused.Message);

        await ServerDdl(ex, $"GRANT INSERT ON {branch}.log TO author", root);
        author = await Login(ex, "author"); // a principal holds the grants of the time it was resolved
        await Dml(ex, branch, "CALL note('branch')", author);

        CollectionAssert.AreEqual(new[] { "branch" }, await Lines(ex, branch, root));
        Assert.IsEmpty(await Lines(ex, db, root), "the call in the branch does not write the source");

        await Ddl(ex, branch, "DROP PROCEDURE note", author);
        await Dml(ex, db, "CALL note('source')", author);
    }

    [Test]
    public async Task ReplaceDropAndOwnerTo_NeedTheOwnerOrASuperuser()
    {
        (CommandExecutor ex, string db, Principal root) = await Start();
        Principal author = await Author(ex, db, root);
        Principal second = await Author(ex, db, root, "second");
        await Ddl(ex, db, "CREATE " + Note, author);

        // The CREATE privilege alone does not change a procedure of another user.
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Ddl(ex, db, "CREATE OR REPLACE " + Note, second)));
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Ddl(ex, db, "DROP PROCEDURE note", second)));
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Ddl(ex, db, "ALTER PROCEDURE note OWNER TO second", second)));
        Assert.AreEqual(0, (await ex.OpenDatabase(db)).Schema.Procedures["note"].Generation);

        // The owner replaces it, and a superuser who replaces it does not become the owner.
        await Ddl(ex, db, "CREATE OR REPLACE " + Note, author);
        await Ddl(ex, db, "CREATE OR REPLACE " + Note, root);
        InlineProcedureDefinition record = (await ex.OpenDatabase(db)).Schema.Procedures["note"];
        Assert.AreEqual(2, record.Generation);
        Assert.AreEqual(author.UserId, record.OwnerId);

        await Ddl(ex, db, "DROP PROCEDURE note", author);
        await Ddl(ex, db, "CREATE " + Note, author);
        await Ddl(ex, db, "DROP PROCEDURE note", root);
    }

    [Test]
    public async Task OwnerToAnotherUser_NeedsASuperuser_BecauseTheBodyThenHasThatUsersRights()
    {
        (CommandExecutor ex, string db, Principal root) = await Start();
        Principal author = await Author(ex, db, root);
        await Author(ex, db, root, "second");
        await Ddl(ex, db, "CREATE " + Steal, author);

        // With this statement an author could give the body the rights of a superuser and wait for a call.
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Ddl(ex, db, "ALTER PROCEDURE steal OWNER TO root", author)));
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Ddl(ex, db, "ALTER PROCEDURE steal OWNER TO second", author)));
        await Ddl(ex, db, "ALTER PROCEDURE steal OWNER TO author", author);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Dml(ex, db, "CALL steal()", root)));

        Assert.AreEqual(CamusDBErrorCodes.UserDoesNotExist, Code(() => Ddl(ex, db, "ALTER PROCEDURE steal OWNER TO nobody", root)));
        Assert.AreEqual(CamusDBErrorCodes.ProcedureNotFound, Code(() => Ddl(ex, db, "ALTER PROCEDURE nope OWNER TO second", root)));

        await Ddl(ex, db, "ALTER PROCEDURE steal OWNER TO second", root);
        InlineProcedureDefinition record = (await ex.OpenDatabase(db)).Schema.Procedures["steal"];
        Assert.AreEqual("second", record.Owner);
        Assert.AreEqual(0, record.Generation, "the body did not change");

        // The change takes effect at the next call, and a reload keeps it.
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Dml(ex, db, "CALL steal()", author)), "the old owner lost it");
        Assert.AreEqual("second", (await CreateCommandExecutor().OpenDatabase(db)).Schema.Procedures["steal"].Owner);

        await Ddl(ex, db, "ALTER PROCEDURE steal OWNER TO root", root);
        await Dml(ex, db, "CALL steal()", root);
        Assert.AreEqual("stolen", await Secret(ex, db, root), "a superuser gave the body superuser rights");
    }

    [Test]
    public async Task AnOwnerWhoIsGone_FailsTheCallClosed()
    {
        (CommandExecutor ex, string db, Principal root) = await Start();
        await Ddl(ex, db, "CREATE " + Note, await Author(ex, db, root));
        await ServerDdl(ex, "DROP USER author", root);

        // A new account under the old name is another account, with another id.
        Principal sameName = await Author(ex, db, root);

        CamusDBException missing = Fails(() => Dml(ex, db, "CALL note('x')", root));
        Assert.AreEqual(CamusDBErrorCodes.ProcedureOwnerMissing, missing.Code);
        Assert.AreEqual(403, CamusDBErrorCodes.GetHttpStatus(missing.Code));
        StringAssert.Contains("'author'", missing.Message);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Dml(ex, db, "CALL note('x')", sameName)));
        Assert.IsEmpty(await Lines(ex, db, root));

        await Ddl(ex, db, "ALTER PROCEDURE note OWNER TO author", root);
        await Dml(ex, db, "CALL note('back')", sameName);
        CollectionAssert.AreEqual(new[] { "back" }, await Lines(ex, db, root));
    }

    [Test]
    public async Task AProcedureWithNoOwner_RunsItsCode_AndEachOfItsSqlStatementsIsRefused()
    {
        (_, string db, _) = await Start();

        // An engine on the same storage with authentication off, which then restarts with it on.
        CommandExecutor off = CreateCommandExecutor(Options with { AuthenticationEnabled = false });
        await Ddl(off, db, "CREATE " + Note, null);
        await Ddl(off, db, "CREATE PROCEDURE check_it(n INT64) LANGUAGE csharp AS $$ if (n < 0) throw new ArgumentException(\"negative\"); $$", null);
        await Dml(off, db, "CALL note('no auth')", null);

        CommandExecutor ex = CreateCommandExecutor();
        Principal root = await Login(ex, "root", "root-pw");

        CamusDBException refused = Fails(() => Dml(ex, db, "CALL note('x')", root));
        Assert.AreEqual(CamusDBErrorCodes.ProcedureOwnerMissing, refused.Code);
        StringAssert.Contains("ALTER PROCEDURE note OWNER TO", refused.Message);

        await Dml(ex, db, "CALL check_it(1)", root);
        Assert.AreEqual(CamusDBErrorCodes.ProcedureFailed, Code(() => Dml(ex, db, "CALL check_it(-1)", root)));

        Principal author = await Author(ex, db, root);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Code(() => Dml(ex, db, "CALL check_it(1)", author)), "no user owns it");

        await Ddl(ex, db, "ALTER PROCEDURE note OWNER TO author", root);
        await Dml(ex, db, "CALL note('owned')", author);
        CollectionAssert.AreEqual(new[] { "no auth", "owned" }, await Lines(ex, db, root));
    }

    [Test]
    public async Task AProcedureOfAnExtension_NeedsAGrantOnTheExtension()
    {
        (CommandExecutor ex, string db, Principal root) = await Start(WithExtensions("Fixture.Good"));
        await Ddl(ex, db, "CREATE EXTENSION good", root);
        Principal author = await Author(ex, db, root);

        CamusDBException refused = Fails(() => Dml(ex, db, "CALL fx_noop()", author));
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, refused.Code);
        StringAssert.Contains("extension", refused.Message);
        StringAssert.Contains(".good'", refused.Message);
        await Dml(ex, db, "CALL fx_noop()", root);

        await ServerDdl(ex, $"GRANT EXECUTE ON EXTENSION {db}.good TO author", root);
        await Dml(ex, db, "CALL fx_noop()", await Login(ex, "author"));
    }

    [Test]
    public async Task TheShowStatements_NeedWhatTheFunctionOnesNeed()
    {
        (CommandExecutor ex, string db, Principal root) = await Start();
        Principal author = await Author(ex, db, root);
        await Ddl(ex, db, "CREATE " + Note, author);
        await Ddl(ex, db, "CREATE FUNCTION f() RETURNS INT64 LANGUAGE csharp AS $$ return 1; $$", author);
        await ServerDdl(ex, "CREATE USER nobody IDENTIFIED BY 'pw'", root);
        Principal nobody = await Login(ex, "nobody");

        foreach (Principal user in new[] { root, author, nobody })
        {
            foreach ((string function, string procedure) in new[] { ("SHOW FUNCTIONS", "SHOW PROCEDURES"), ("SHOW CREATE FUNCTION f", "SHOW CREATE PROCEDURE note") })
                Assert.AreEqual(await Outcome(function, user), await Outcome(procedure, user), $"{procedure} as {user.UserName}");
        }

        Assert.AreEqual("author", (await Query(ex, db, "SHOW PROCEDURES", root)).Single().Row["owner"].StrValue);

        async Task<string> Outcome(string sql, Principal user)
        {
            try
            {
                return (await Query(ex, db, sql, user)).Count + " row(s)";
            }
            catch (CamusDBException refused)
            {
                return refused.Code;
            }
        }
    }
}
