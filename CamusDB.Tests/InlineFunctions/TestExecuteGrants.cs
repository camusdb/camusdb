/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.InlineFunctions;

/// <summary>
/// <c>GRANT</c> and <c>REVOKE EXECUTE</c> as statements: who may run them, what they refuse, what
/// <c>SHOW GRANTS</c> shows, what a warning tells, and what a grant stays with. A grant stays with one
/// function: a replace, an update and a new owner keep it, and a drop and a new create do not.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestExecuteGrants : ExecutePrivilegeTestBase
{
    [Test]
    public async Task TheOwnerAndSuperusers_MayGrant_AndAnExtensionNeedsASuperuser()
    {
        (CommandExecutor ex, string db, Principal root, _, Principal app) = await Start();

        foreach (string sql in new[]
                 {
                     "GRANT EXECUTE ON FUNCTION plus_one TO app", "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC",
                     "GRANT EXECUTE ON PROCEDURE note TO app", "GRANT EXECUTE ON PROCEDURE note TO PUBLIC",
                 })
        {
            string message = Refused(() => Ddl(ex, db, sql, app), sql);
            StringAssert.Contains("Only a superuser or the owner", message);

            // A name that does not exist gets the same answer, so the statement cannot probe for one.
            string missing = sql.Replace("plus_one", "nope").Replace("note", "nope");
            Assert.AreEqual(message.Replace("plus_one", "nope").Replace("note", "nope"), Refused(() => Ddl(ex, db, missing, app), missing));
        }

        // EXECUTE itself does not let a user pass it on.
        await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO app", root);
        app = await Login(ex, "app");
        Refused(() => Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO PUBLIC", app));

        Principal author = await Login(ex, "author");
        StringAssert.Contains("Only a superuser may", Refused(() => Ddl(ex, db, "GRANT EXECUTE ON EXTENSION good TO app", author)));
        await Ddl(ex, db, "GRANT EXECUTE ON EXTENSION good TO app", root);

        // The former owner loses the right to grant with the ownership.
        await Ddl(ex, db, "ALTER FUNCTION plus_one OWNER TO app", root);
        Refused(() => Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO PUBLIC", author));
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", app);
    }

    [Test]
    public async Task AUserWithNoGrantOnTheDatabase_IsToldThatItDoesNotExist()
    {
        (CommandExecutor ex, string db, Principal root, _, _) = await Start();
        await Server(ex, "CREATE USER stranger IDENTIFIED BY 'pw'", root);
        Principal stranger = await Login(ex, "stranger");

        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, Fails(() => Server(ex, $"GRANT EXECUTE ON FUNCTION {db}.plus_one TO stranger", stranger)).Code);
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, Fails(() => Server(ex, "GRANT EXECUTE ON FUNCTION nodb.plus_one TO stranger", stranger)).Code);
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, Fails(() => Query(ex, db, "SHOW GRANTS FOR PUBLIC", stranger)).Code);
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, Fails(() => Query(ex, db, "SELECT plus_one(1)", stranger)).Code);

        // A grant on one routine is a grant on the database, or the user could not reach the routine.
        await Server(ex, $"GRANT EXECUTE ON FUNCTION {db}.plus_one TO stranger", root);
        stranger = await Login(ex, "stranger");
        Assert.AreEqual(2, await Long(ex, db, "SELECT plus_one(1)", stranger));
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Fails(() => Query(ex, db, "SELECT n FROM items", stranger)).Code);
        CollectionAssert.DoesNotContain((await Query(ex, db, "SHOW DATABASES", stranger)).Select(r => r.Row.Values.First().StrValue).Where(n => n != db), "nodb");
    }

    [Test]
    public async Task ShowGrants_ListsTheGrantsOfAUserAndOfPublic()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();

        CollectionAssert.AreEqual(
            new[] { "public | EXTENSION db.good | EXECUTE (functions only)", "public | FUNCTION db.plus_one | EXECUTE" },
            await Grants(ex, db, "SHOW GRANTS FOR PUBLIC", app), "what every user has before any GRANT");

        await Ddl(ex, db, "GRANT EXECUTE ON EXTENSION good TO app", root);
        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author);
        await Ddl(ex, db, "GRANT execute ON procedure note TO app", author);
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO public", author);
        await Ddl(ex, db, "GRANT EXECUTE ON EXTENSION good TO PUBLIC", root);

        string[] ofApp =
        [
            "app | EXTENSION db.good | EXECUTE", "app | FUNCTION db.plus_one | EXECUTE", "app | PROCEDURE db.note | EXECUTE",
            "app | db.* | ALL PRIVILEGES",
        ];

        CollectionAssert.AreEquivalent(ofApp, await Grants(ex, db, "SHOW GRANTS FOR app", root));
        CollectionAssert.AreEquivalent(ofApp, (await Grants(ex, db, "SHOW GRANTS FOR *", root)).Where(row => row.StartsWith("app", StringComparison.Ordinal)));
        CollectionAssert.AreEquivalent(ofApp, await Grants(ex, db, "SHOW GRANTS", await Login(ex, "app")));

        CollectionAssert.AreEqual(
            new[] { "public | EXTENSION db.good | EXECUTE", "public | PROCEDURE db.note | EXECUTE" },
            await Grants(ex, db, "SHOW GRANTS FOR PUBLIC", app));

        StringAssert.Contains("run it in a database",
            Fails(async () => await ex.ExecuteSQLQuery(new ExecuteSQLTicket(null!, "", "SHOW GRANTS FOR PUBLIC", null, root))).Message);
    }

    [Test]
    public async Task ARevoke_WarnsAboutWhatTheUserStillHas()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start();

        string? warning = await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM app", author);
        Assert.AreEqual(
            $"REVOKE removed nothing: app has no EXECUTE grant on FUNCTION {db}.plus_one. " +
            $"PUBLIC still has EXECUTE on FUNCTION {db}.plus_one, so every user can call it; " +
            $"REVOKE EXECUTE ON FUNCTION {db}.plus_one FROM PUBLIC removes that.", warning);

        // The statement that the warning names.
        Assert.IsNull(await Server(ex, $"REVOKE EXECUTE ON FUNCTION {db}.plus_one FROM PUBLIC", root));
        Assert.AreEqual($"REVOKE removed nothing: PUBLIC has no EXECUTE on FUNCTION {db}.plus_one.",
            await Server(ex, $"REVOKE EXECUTE ON FUNCTION {db}.plus_one FROM PUBLIC", root));

        Assert.AreEqual($"REVOKE removed nothing: PUBLIC has no EXECUTE on PROCEDURE {db}.note.",
            await Ddl(ex, db, "REVOKE EXECUTE ON PROCEDURE note FROM PUBLIC", author), "a procedure is closed by default");

        StringAssert.Contains("author owns the function and can still call it", await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM author", root));
        StringAssert.Contains("root is a superuser", await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM root", root));
        StringAssert.Contains("for its functions", await Ddl(ex, db, "REVOKE EXECUTE ON EXTENSION good FROM app", root));
    }

    // A CHECK constraint and a trigger keep running the code after a REVOKE, for every writer of their table. The
    // REVOKE names them, for PUBLIC and for a user.
    [Test]
    public async Task ARevoke_NamesTheObjectsThatStillCallTheRoutine()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start();

        await Ddl(ex, db, "CREATE TABLE scored (id INT64 PRIMARY KEY, n INT64 DEFAULT (plus_one(1)), CONSTRAINT positive CHECK (plus_one(n) > 0))", author);
        await Ddl(ex, db, "CREATE TRIGGER upper ON items BEFORE INSERT EXTERNAL NAME 'CamusDB.Fixtures.Good.UppercaseTrigger'", root);

        string? fromPublic = await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        Assert.IsNotNull(fromPublic);
        StringAssert.StartsWith($"These objects call FUNCTION {db}.plus_one and still run it for users without EXECUTE: ", fromPublic);
        StringAssert.Contains("CHECK constraint positive on table scored", fromPublic);
        StringAssert.DoesNotContain("scored.n", fromPublic, "CREATE TABLE computed the default once and stored the value");
        StringAssert.Contains("Drop or change an object to stop it.", fromPublic);

        string? fromUser = await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM app", author);
        StringAssert.StartsWith($"REVOKE removed nothing: app has no EXECUTE grant on FUNCTION {db}.plus_one. These objects call", fromUser);
        StringAssert.Contains("CHECK constraint positive on table scored", fromUser);

        // A trigger of an extension fires for every writer of its table after the extension is revoked.
        string? extension = await Ddl(ex, db, "REVOKE EXECUTE ON EXTENSION good FROM PUBLIC", root);
        StringAssert.Contains($"These objects call EXTENSION {db}.good", extension);
        StringAssert.Contains("trigger upper on table items", extension);

        // A procedure has no stored callers.
        Assert.AreEqual($"REVOKE removed nothing: PUBLIC has no EXECUTE on PROCEDURE {db}.note.",
            await Ddl(ex, db, "REVOKE EXECUTE ON PROCEDURE note FROM PUBLIC", author));
    }

    // The SQL of an inline procedure runs with its owner's rights. A procedure that a superuser owns and that every
    // user may call lends superuser rights to every user, for what its body does.
    [Test]
    public async Task AGrantToPublic_OfAProcedureThatASuperuserOwns_Warns()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start();

        Assert.IsNull(await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO PUBLIC", author), "the owner is no superuser");
        await Ddl(ex, db, "REVOKE EXECUTE ON PROCEDURE note FROM PUBLIC", author);

        await Ddl(ex, db, "ALTER PROCEDURE note OWNER TO root", root);

        string? warning = await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO PUBLIC", root);
        Assert.IsNotNull(warning);
        StringAssert.Contains("Procedure 'note' runs its SQL with the rights of its owner 'root', a superuser, and every user can now call it", warning);
        StringAssert.Contains("ALTER PROCEDURE note OWNER TO", warning);

        Assert.IsNull(await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO PUBLIC", root), "a GRANT that changes nothing does not warn again");
        Assert.IsNull(await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO app", root), "a grant to a named user is deliberate");
    }

    [Test]
    public async Task WrongForms_AreRefused_WithTheReason()
    {
        (CommandExecutor ex, string db, Principal root, _, _) = await Start();

        void Check(string code, string part, string sql)
        {
            CamusDBException refused = Fails(() => Ddl(ex, db, sql, root), sql);
            Assert.AreEqual(code, refused.Code, $"{sql}: {refused.Message}");
            StringAssert.Contains(part, refused.Message, sql);
        }

        foreach (string scope in new[] { "*.*", $"{db}.*", $"{db}.items" })
        {
            Check(CamusDBErrorCodes.InvalidPrivilege, "ON EXTENSION, ON FUNCTION or ON PROCEDURE", $"GRANT EXECUTE ON {scope} TO app");
            Check(CamusDBErrorCodes.InvalidPrivilege, "ON EXTENSION, ON FUNCTION or ON PROCEDURE", $"REVOKE SELECT, EXECUTE ON {scope} FROM app");
        }

        Check(CamusDBErrorCodes.InvalidPrivilege, "EXECUTE is the only privilege", "GRANT SELECT ON FUNCTION plus_one TO app");
        Check(CamusDBErrorCodes.InvalidPrivilege, "EXECUTE is the only privilege", "GRANT ALL PRIVILEGES ON FUNCTION plus_one TO app");
        Check(CamusDBErrorCodes.InvalidPrivilege, "EXECUTE is the only privilege", "GRANT SELECT, EXECUTE ON PROCEDURE note TO PUBLIC");

        Check(CamusDBErrorCodes.SqlSyntaxError, "EXTENSION <name>, FUNCTION <name> and PROCEDURE <name>", "GRANT EXECUTE ON SCHEMA x TO app");
        Check(CamusDBErrorCodes.InvalidInput, "Invalid function name", "GRANT EXECUTE ON FUNCTION a.b.c TO app");

        Check(CamusDBErrorCodes.FunctionNotFound, "'nope'", "GRANT EXECUTE ON FUNCTION nope TO app");
        Check(CamusDBErrorCodes.FunctionNotFound, "'note'", "GRANT EXECUTE ON FUNCTION note TO app");
        Check(CamusDBErrorCodes.ProcedureNotFound, "'plus_one'", "GRANT EXECUTE ON PROCEDURE plus_one TO PUBLIC");
        Check(CamusDBErrorCodes.ExtensionNotInstalled, "'rich'", "GRANT EXECUTE ON EXTENSION rich TO app");
        Check(CamusDBErrorCodes.DatabaseDoesntExist, "nodb", "GRANT EXECUTE ON FUNCTION nodb.plus_one TO app");
        Check(CamusDBErrorCodes.UserDoesNotExist, "nobody", "GRANT EXECUTE ON FUNCTION plus_one TO nobody");

        // A member of an extension names its extension.
        Check(CamusDBErrorCodes.InvalidInput, $"ON EXTENSION {db}.good", "GRANT EXECUTE ON FUNCTION fx_add TO app");
        Check(CamusDBErrorCodes.InvalidInput, $"ON EXTENSION {db}.good", "REVOKE EXECUTE ON PROCEDURE fx_noop FROM PUBLIC");

        // Outside a database the name needs its database.
        StringAssert.Contains("need a database", Fails(() => Server(ex, "GRANT EXECUTE ON FUNCTION plus_one TO app", root)).Message);

        // PUBLIC is every user, for EXECUTE only, and no account.
        foreach (string name in new[] { "public", "PUBLIC" })
            StringAssert.Contains("stands for every user", Fails(() => Server(ex, $"CREATE USER {name} IDENTIFIED BY 'pw'", root)).Message);

        Check(CamusDBErrorCodes.UserDoesNotExist, "PUBLIC", $"GRANT SELECT ON {db}.items TO PUBLIC");
    }

    [Test]
    public async Task TheWords_StayUsableAsNames()
    {
        (CommandExecutor ex, string db, Principal root, _, _) = await Start();

        foreach (string name in new[] { "execute", "function", "procedure", "extension" })
            await Ddl(ex, db, $"CREATE TABLE {name} (id INT64 PRIMARY KEY, {name} INT64)", root);

        await Server(ex, $"GRANT SELECT ON {db}.function TO app", root);
        CollectionAssert.Contains(await Grants(ex, db, "SHOW GRANTS FOR app", root), "app | db.function | SELECT");
    }

    [Test]
    public async Task AllPrivilegesOnADatabase_GivesNoExecute()
    {
        (CommandExecutor ex, string db, Principal root, _, Principal app) = await Start();

        Assert.IsTrue(app.HasPrivilege(Privilege.Select, (await ex.OpenDatabase(db)).Id, tableId: null));
        Refused(() => Dml(ex, db, "CALL note('x')", app));

        await Server(ex, "GRANT ALL PRIVILEGES ON *.* TO app", root);
        Refused(async () => await Dml(ex, db, "CALL note('x')", await Login(ex, "app")));
    }

    [Test]
    public async Task AReplaceAnUpdateAndANewOwner_KeepTheGrants()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author);
        await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO PUBLIC", author);
        await Ddl(ex, db, "REVOKE EXECUTE ON EXTENSION good FROM PUBLIC", root);
        await Server(ex, "CREATE USER guest IDENTIFIED BY 'pw'", root);
        await Server(ex, $"GRANT SELECT ON {db}.items TO guest", root);
        Principal guest = await Login(ex, "guest");
        app = await Login(ex, "app");

        await Ddl(ex, db, "CREATE OR REPLACE " + PlusOne.Replace("n + 1", "n + 2"), author);
        await Ddl(ex, db, "CREATE OR REPLACE " + Note, author);
        await Ddl(ex, db, "ALTER FUNCTION plus_one OWNER TO root", root);
        await Ddl(ex, db, "ALTER PROCEDURE note OWNER TO root", root);
        await Ddl(ex, db, "ALTER EXTENSION good UPDATE", root);

        Assert.AreEqual(3, await Long(ex, db, "SELECT plus_one(1)", app));
        Refused(() => Query(ex, db, "SELECT plus_one(1)", guest));
        Refused(() => Query(ex, db, "SELECT plus_one(1)", author), "the former owner has no grant");
        await Dml(ex, db, "CALL note('x')", guest);
        Refused(() => Query(ex, db, "SELECT fx_add(1, 2)", guest));
    }

    [Test]
    public async Task AFunctionThatIsDroppedAndCreatedAgain_HasNoGrants()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start();
        await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO app", author);
        await Ddl(ex, db, "GRANT EXECUTE ON EXTENSION good TO app", root);
        Principal app = await Login(ex, "app");
        await Dml(ex, db, "CALL note('old')", app);
        await Dml(ex, db, "CALL fx_noop()", app);

        await Ddl(ex, db, "DROP PROCEDURE note", author);
        await Ddl(ex, db, "CREATE " + Note, author);
        await Ddl(ex, db, "DROP EXTENSION good", root);
        await Ddl(ex, db, "CREATE EXTENSION good", root);

        Refused(() => Dml(ex, db, "CALL note('new')", app), "the grant was on the procedure that is gone");
        Refused(() => Dml(ex, db, "CALL fx_noop()", app));

        // The default comes back with the new record too.
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        await Ddl(ex, db, "DROP FUNCTION plus_one", author);
        await Ddl(ex, db, "CREATE " + PlusOne, author);
        Assert.AreEqual(2, await Long(ex, db, "SELECT plus_one(1)", app));
    }

    /// <summary>
    /// A grant on a function that was dropped gives nothing, and it does not make the database visible either.
    /// <c>SHOW GRANTS</c> marks it, so that nobody copies it to the new function of the name. A <c>REVOKE</c> of a
    /// superuser by the name removes it.
    /// </summary>
    [Test]
    public async Task AGrantOnADroppedFunction_OpensNoDatabase_AndARevokeByNameRemovesIt()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start();
        const string Dropped = "stranger | FUNCTION db.plus_one | EXECUTE (routine dropped)";

        await Server(ex, "CREATE USER stranger IDENTIFIED BY 'pw'", root);
        await Server(ex, $"GRANT EXECUTE ON FUNCTION {db}.plus_one TO stranger", root);
        Principal stranger = await Login(ex, "stranger");
        Assert.AreEqual(2, await Long(ex, db, "SELECT plus_one(1)", stranger));
        CollectionAssert.Contains(await DatabasesOf(stranger), db);

        await Ddl(ex, db, "DROP FUNCTION plus_one", author);
        await Ddl(ex, db, "CREATE " + PlusOne, author);
        stranger = await Login(ex, "stranger");

        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, Fails(() => Query(ex, db, "SELECT plus_one(1)", stranger)).Code,
            "the new function is open to PUBLIC, but the old grant does not make the database visible");
        CollectionAssert.DoesNotContain(await DatabasesOf(stranger), db);
        CollectionAssert.AreEqual(new[] { Dropped }, await Grants(ex, db, "SHOW GRANTS FOR stranger", root));
        CollectionAssert.Contains(await Grants(ex, db, "SHOW GRANTS FOR *", root), Dropped);

        // The owner of the new function is not the owner of the old one.
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM stranger", author);
        CollectionAssert.AreEqual(new[] { Dropped }, await Grants(ex, db, "SHOW GRANTS FOR stranger", root));

        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM stranger", root);
        CollectionAssert.IsEmpty(await Grants(ex, db, "SHOW GRANTS FOR stranger", root));

        // With no function of the name, the grants on the dropped ones are what the statement removes.
        await Server(ex, $"GRANT EXECUTE ON FUNCTION {db}.plus_one TO stranger", root);
        await Ddl(ex, db, "DROP FUNCTION plus_one", author);
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM stranger", root);
        CollectionAssert.IsEmpty(await Grants(ex, db, "SHOW GRANTS FOR stranger", root));
        Assert.AreEqual(CamusDBErrorCodes.FunctionNotFound, Fails(() => Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM stranger", root)).Code);

        async Task<string[]> DatabasesOf(Principal principal) =>
            [.. (await Query(ex, db, "SHOW DATABASES", principal)).Select(row => row.Row["database"].StrValue!)];
    }

    /// <summary>
    /// A grant of the owner does not commit after <c>OWNER TO</c> gave the function to another user. In a DDL
    /// transaction the transfer holds the owner fence until the transaction ends. A grant of the former owner, which
    /// its check of the schema let through, waits for the fence and fails when the transfer commits. A transfer
    /// that rolls back changes nothing, and the fence follows the owner back.
    /// </summary>
    [Test]
    public async Task AGrantOfTheFormerOwner_DoesNotCommitAfterTheTransfer()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start(Options with { TransactionalDdlEnabled = true });
        DatabaseDescriptor database = await ex.OpenDatabase(db);

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "ALTER FUNCTION plus_one OWNER TO root", null, root));

        // The author still owns the function in the shared schema, so only the fence stops this grant.
        Task<string?> grant = Task.Run(() => Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author));
        await Task.Delay(100);
        Assert.IsFalse(grant.IsCompleted, "the grant waits for the transfer");
        await database.Transactions.CommitAsync(tx);

        CamusDBException refused = Fails(() => grant);
        Assert.That(refused.Code, Is.EqualTo(CamusDBErrorCodes.InsufficientPrivilege).Or.EqualTo(CamusDBErrorCodes.TransactionMustRetry), refused.Message);
        CollectionAssert.IsEmpty(await PlusOneGrantsOfApp());
        Refused(() => Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author));

        // A transfer that rolls back writes no fence.
        await Ddl(ex, db, "ALTER FUNCTION plus_one OWNER TO author", root);
        tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "ALTER FUNCTION plus_one OWNER TO root", null, root));
        await database.Transactions.RollbackAsync(tx);

        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author);
        CollectionAssert.AreEqual(new[] { "app | FUNCTION db.plus_one | EXECUTE" }, await PlusOneGrantsOfApp());

        async Task<string[]> PlusOneGrantsOfApp() =>
            [.. (await Grants(ex, db, "SHOW GRANTS FOR app", root)).Where(line => line.Contains("plus_one", StringComparison.Ordinal))];
    }

    /// <summary>
    /// An account named <c>public</c>, which an older release let a user create, keeps the new meaning of
    /// <c>PUBLIC</c> off until an operator moves it. A routine grant for <c>PUBLIC</c> is refused, and
    /// <c>SHOW GRANTS FOR public</c> lists the grants of the account. After <c>DROP USER</c> the new meaning is on.
    /// </summary>
    [Test]
    public async Task AnAccountNamedPublic_KeepsTheNewMeaningOff_UntilItIsMoved()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start();
        const string Open = "public | FUNCTION db.plus_one | EXECUTE";

        AuthCatalog older = await AuthCatalog.OpenAsync(TestNode!, Options, isClusterMode: false);
        await older.CreateUserAsync("public", credential: null, ifNotExists: false);
        await Server(ex, $"GRANT SELECT ON {db}.items TO public", root);

        StringAssert.Contains("ambiguous", Fails(() => Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author)).Message);
        CollectionAssert.AreEqual(new[] { "public | db.items | SELECT" }, await Grants(ex, db, "SHOW GRANTS FOR public", root));

        await Server(ex, "DROP USER public", root);
        CollectionAssert.Contains(await Grants(ex, db, "SHOW GRANTS FOR PUBLIC", root), Open);
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        CollectionAssert.DoesNotContain(await Grants(ex, db, "SHOW GRANTS FOR PUBLIC", root), Open);
    }

    [Test]
    public async Task DropUser_RemovesTheGrants_AndANewUserOfThatNameHasNone()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start();
        await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO app", author);
        await Server(ex, "DROP USER app", root);
        await Server(ex, "CREATE USER app IDENTIFIED BY 'pw'", root);
        await Server(ex, $"GRANT SELECT ON {db}.items TO app", root);

        CollectionAssert.AreEqual(new[] { "app | db.items | SELECT" }, await Grants(ex, db, "SHOW GRANTS FOR app", root));
        Refused(async () => await Dml(ex, db, "CALL note('x')", await Login(ex, "app")));
    }

    [Test]
    public async Task TheGrants_SurviveARestart()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start();
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author);
        await Ddl(ex, db, "REVOKE EXECUTE ON EXTENSION good FROM PUBLIC", root);
        await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO PUBLIC", author);
        string[] before = await Grants(ex, db, "SHOW GRANTS FOR app", root);

        // A new engine on the same storage reads the schema and the authentication catalog again.
        CommandExecutor restarted = CreateCommandExecutor();
        Schema schema = (await restarted.OpenDatabase(db)).Schema;
        Assert.AreEqual(false, schema.Functions["plus_one"].PublicExecute);
        Assert.AreEqual(false, schema.Extensions["good"].PublicExecute);
        Assert.AreEqual(true, schema.Procedures["note"].PublicExecute);

        root = await Login(restarted, "root", "root-pw");
        CollectionAssert.AreEquivalent(before, await Grants(restarted, db, "SHOW GRANTS FOR app", root));
        CollectionAssert.AreEqual(new[] { "public | PROCEDURE db.note | EXECUTE" }, await Grants(restarted, db, "SHOW GRANTS FOR PUBLIC", root));
        Assert.AreEqual(2, await Long(restarted, db, "SELECT plus_one(1)", await Login(restarted, "app")));
        Refused(async () => await Query(restarted, db, "SELECT fx_add(1, 2)", await Login(restarted, "app")));
    }

    [Test]
    public async Task ABranch_KeepsWhatPublicMayDo_AndAUserNeedsAGrantThere()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start();
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author);

        string branch = "b" + db;
        await Server(ex, $"CREATE DATABASE {branch} BRANCH FROM {db}", root);
        TrackDatabase(branch, ex);
        await Server(ex, $"GRANT SELECT ON {branch}.* TO app", root);

        Refused(async () => await Query(ex, branch, "SELECT plus_one(1)", await Login(ex, "app")), "a function that was closed is closed in the branch");
        await Server(ex, $"GRANT EXECUTE ON FUNCTION {branch}.plus_one TO app", root);
        Assert.AreEqual(2, await Long(ex, branch, "SELECT plus_one(1)", await Login(ex, "app")));

        await Ddl(ex, branch, "GRANT EXECUTE ON FUNCTION plus_one TO PUBLIC", root);
        Assert.AreEqual(false, (await ex.OpenDatabase(db)).Schema.Functions["plus_one"].PublicExecute, "the source does not change with the branch");
    }

    [Test]
    public async Task WithTransactionalDdl_AChangeForPublic_EndsWithItsTransaction()
    {
        (CommandExecutor ex, string db, _, Principal author, Principal app) = await Start(Options with { TransactionalDdlEnabled = true });

        // Outside a transaction.
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        Refused(() => Query(ex, db, "SELECT plus_one(1)", app));

        await InTransaction(commit: false);
        Assert.IsFalse((await ex.OpenDatabase(db)).Schema.Functions.ContainsKey("secret"));

        await InTransaction(commit: true);
        Refused(() => Query(ex, db, "SELECT secret()", app), "no other user could call it, not even for a moment");
        Assert.AreEqual(7, await Long(ex, db, "SELECT secret()", author));

        async Task InTransaction(bool commit)
        {
            DatabaseDescriptor d = await ex.OpenDatabase(db);
            KvTransaction tx = await d.Transactions.BeginAsync();
            tx.MarkSessionOwned();

            await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "CREATE FUNCTION secret() RETURNS INT64 LANGUAGE csharp AS $$ return 7; $$", null, author));
            await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "REVOKE EXECUTE ON FUNCTION secret FROM PUBLIC", null, author));

            if (commit)
                await d.Transactions.CommitAsync(tx);
            else
                await d.Transactions.RollbackAsync(tx);
        }
    }

    /// <summary>
    /// The forms that a restore of a dump runs in one transaction: a procedure that gets its owner and then a
    /// grant for <c>PUBLIC</c>, and an extension that is installed closed. The owner fence of the procedure is a
    /// part of the same transaction.
    /// </summary>
    [Test]
    public async Task WithTransactionalDdl_ARestoredProcedureAndExtension_CommitInOneTransaction()
    {
        (CommandExecutor ex, string db, Principal root, _, Principal app) = await Start(Options with { TransactionalDdlEnabled = true });
        await Ddl(ex, db, "DROP EXTENSION good", root);

        DatabaseDescriptor database = await ex.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();

        foreach (string sql in new[]
        {
            "CREATE " + Note.Replace("PROCEDURE note", "PROCEDURE restored"),
            "ALTER PROCEDURE restored OWNER TO author",
            "GRANT EXECUTE ON PROCEDURE restored TO PUBLIC",
            "CREATE EXTENSION good",
            "REVOKE EXECUTE ON EXTENSION good FROM PUBLIC",
        })
            await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null, root));

        Assert.IsFalse((await ex.OpenDatabase(db)).Schema.Procedures.ContainsKey("restored"), "nothing is visible before the commit");
        await database.Transactions.CommitAsync(tx);

        await Dml(ex, db, "CALL restored('from app')", app);
        CollectionAssert.Contains(await Lines(new Site(ex, db, root, root, app)), "from app");
        Assert.AreEqual("author", (await ex.OpenDatabase(db)).Schema.Procedures["restored"].Owner);
        Refused(() => Query(ex, db, "SELECT fx_add(1, 2)", app), "the extension was installed closed");
    }

    [Test]
    public async Task WithAuthenticationOff_TheStatementsWork_AndNothingIsChecked()
    {
        (CommandExecutor ex, string db, _, _, _) = await Start();
        CommandExecutor off = CreateCommandExecutor(Options with { AuthenticationEnabled = false });

        await Ddl(off, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", null);
        await Ddl(off, db, "GRANT EXECUTE ON PROCEDURE note TO app", null);
        Assert.AreEqual(2, await Long(off, db, "SELECT plus_one(1)", null));

        // They hold on an engine that checks.
        CommandExecutor on = CreateCommandExecutor();
        Principal app = await Login(on, "app");
        Refused(() => Query(on, db, "SELECT plus_one(1)", app));
        await Dml(on, db, "CALL note('granted while authentication was off')", app);
    }
}
