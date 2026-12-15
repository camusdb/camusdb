/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using System;
using System.Threading.Tasks;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The privileges of the schema edition statements, with authentication on. <c>BEGIN EDITION</c> and
/// <c>ALTER EDITION … SET</c> need <c>ALTER</c> on the database, and <c>COMPLETE</c> and <c>ROLLBACK</c> need
/// <c>ALTER</c> and <c>DROP</c> on it. A grant on one table does not satisfy them, because an edition acts on the
/// whole database. The statements inside a block keep their own checks.
///
/// <para>The tests run each statement as a user that is not a superuser, through the entry points a client uses:
/// the block in an explicit transaction, and the lifecycle statements with the context database of the client or
/// none.</para>
/// </summary>
[NonParallelizable]
internal abstract class SchemaEditionPrivilegeScenarios : BaseTest
{
    protected abstract bool ClusterMode { get; }

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options) =>
        new(new CommandValidator(options), new CatalogsManager(logger), logger, options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: ClusterMode);

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        AuthenticationEnabled = true,
        AccessTokenServerKey = "test-key-padded-to-meet-the-32-byte-secret-floor",
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-pw",
    };

    private static async Task<Principal> Login(CommandExecutor ex, string user, string password)
        => await ex.ResolvePrincipalAsync((await ex.LoginAsync(user, password)).Token);

    private static Task ServerDdl(CommandExecutor ex, string sql, Principal principal)
        => ex.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: "", sql: sql, parameters: null, principal: principal));

    private static async Task Ddl(CommandExecutor ex, string db, string sql, Principal principal)
    {
        DatabaseDescriptor descriptor = await ex.OpenDatabase(db);
        KvTransaction tx = await descriptor.Transactions.BeginAsync();
        await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null, principal));
        await descriptor.Transactions.CommitAsync(tx);
    }

    private static async Task Write(CommandExecutor ex, string db, string sql, Principal principal)
    {
        DatabaseDescriptor descriptor = await ex.OpenDatabase(db);
        KvTransaction tx = await descriptor.Transactions.BeginAsync();
        await ex.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null, principal));
        await descriptor.Transactions.CommitAsync(tx);
    }

    /// <summary>
    /// Runs <paramref name="statements"/> as an edition block of <paramref name="principal"/>, and commits it in the
    /// authorization scope that the HTTP middleware publishes for <c>/commit-transaction</c>: the principal of the
    /// request and no declared privilege. The fill of the block runs in that commit.
    /// </summary>
    private static async Task Block(CommandExecutor ex, string db, Principal principal, params string[] statements)
    {
        DatabaseDescriptor database = await ex.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();

        try
        {
            await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "BEGIN EDITION 'v1'", null, principal));

            foreach (string sql in statements)
                await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null, principal));

            AuthorizationContext.Current = new AuthorizationScope(principal, RequiredPrivilege: null);
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>Runs a lifecycle statement as <paramref name="principal"/> with <paramref name="context"/> as the context database.</summary>
    private static Task<ExecuteDDLSQLResult> Lifecycle(CommandExecutor ex, string context, string sql, Principal principal)
        => ex.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: context, sql: sql, parameters: null, principal: principal));

    private static void AssertCode(string code, Func<Task> act)
    {
        CamusDBException exception = Assert.ThrowsAsync<CamusDBException>(async () => await act())!;
        Assert.AreEqual(code, exception.Code, exception.Message);
    }

    private static async Task<EditionState?> StateOf(CommandExecutor ex, string db)
        => (await ex.OpenDatabase(db)).SharedSchema.Editions?.Find("v1")?.State;

    private async Task<(string Db, CommandExecutor Ex, Principal Root)> Setup()
    {
        CommandExecutor ex = CreateCommandExecutor();
        string db = "edpriv" + Guid.NewGuid().ToString("n");
        await ex.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, ex);

        await ex.EnsureBootstrapSuperuserAsync(Options.BootstrapSuperuser, Options.BootstrapSuperuserPassword);
        Principal root = await Login(ex, "root", "root-pw");

        await Ddl(ex, db, "CREATE TABLE orders (id int64 PRIMARY KEY NOT NULL, total int64 NOT NULL, note STRING NULL)", root);
        await Ddl(ex, db, "CREATE TABLE legacy (id int64 PRIMARY KEY NOT NULL)", root);
        await Write(ex, db, "INSERT INTO orders (id, total, note) VALUES (1, 10, 'a')", root);
        return (db, ex, root);
    }

    private static async Task<Principal> UserWith(CommandExecutor ex, Principal root, string user, params string[] grants)
    {
        await ServerDdl(ex, $"CREATE USER {user} IDENTIFIED BY 'pw'", root);

        foreach (string grant in grants)
            await ServerDdl(ex, $"GRANT {grant} TO {user}", root);

        return await Login(ex, user, "pw");
    }

    /// <summary>
    /// A migration whose block fills a column at the commit, renames a column, creates a table and drops one.
    /// The completion then drops the retired table, and the rollback drops the created one.
    /// </summary>
    private static readonly string[] Migration =
    [
        "ALTER TABLE orders ADD COLUMN region STRING NOT NULL USING ('eu')",
        "ALTER TABLE orders RENAME COLUMN note TO remark",
        "CREATE TABLE regions (id int64 PRIMARY KEY NOT NULL, name STRING NULL)",
        "DROP TABLE legacy",
    ];

    [Test]
    public async Task DeployUser_WithDatabaseGrants_RunsTheMigrationToItsCompletion()
    {
        (string db, CommandExecutor ex, Principal root) = await Setup();
        Principal deployer = await UserWith(ex, root, "deployer", $"ALTER, DROP, CREATE TABLE ON {db}.*");

        await Block(ex, db, deployer, Migration);
        Assert.AreEqual(EditionState.Active, await StateOf(ex, db));

        // The lifecycle statements name their database, so they run with no context database too.
        await Lifecycle(ex, "", $"ALTER DATABASE {db} ALTER EDITION 'v1' SET (DEADLINE = '1 day')", deployer);
        await Lifecycle(ex, "", $"ALTER DATABASE {db} COMPLETE EDITION 'v1'", deployer);

        Assert.AreEqual(EditionState.Current, await StateOf(ex, db));
        DatabaseDescriptor database = await ex.OpenDatabase(db);
        Assert.IsFalse(database.SharedSchema.Tables.ContainsKey("legacy"), "the completion drops the retired table");
        Assert.IsTrue(database.SharedSchema.Tables.ContainsKey("regions"));
    }

    [Test]
    public async Task DeployUser_WithDatabaseGrants_RollsTheMigrationBack()
    {
        (string db, CommandExecutor ex, Principal root) = await Setup();
        Principal deployer = await UserWith(ex, root, "deployer", $"ALTER, DROP, CREATE TABLE ON {db}.*");

        await Block(ex, db, deployer, Migration);
        await Lifecycle(ex, db, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'", deployer);

        Assert.AreEqual(EditionState.RolledBack, await StateOf(ex, db));
        DatabaseDescriptor database = await ex.OpenDatabase(db);
        Assert.IsFalse(database.SharedSchema.Tables.ContainsKey("regions"), "the rollback drops the table the edition created");
        Assert.IsTrue(database.SharedSchema.Tables.ContainsKey("legacy"), "the rollback gives the dropped table back");
    }

    [Test]
    public async Task Superuser_RollsBackAMigrationThatCreatedATable()
    {
        (string db, CommandExecutor ex, Principal root) = await Setup();

        await Block(ex, db, root, Migration);
        await Lifecycle(ex, db, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'", root);

        Assert.AreEqual(EditionState.RolledBack, await StateOf(ex, db));
    }

    [Test]
    public async Task GrantsOnOneTable_AreRefused_ForEachEditionStatement()
    {
        (string db, CommandExecutor ex, Principal root) = await Setup();
        Principal tableUser = await UserWith(ex, root, "tableuser", $"ALTER, DROP ON {db}.orders");

        AssertCode(CamusDBErrorCodes.InsufficientPrivilege,
            () => Block(ex, db, tableUser, "ALTER TABLE orders RENAME COLUMN note TO remark"));
        Assert.IsNull(await StateOf(ex, db), "a refused BEGIN EDITION publishes nothing");

        await Block(ex, db, root, "ALTER TABLE orders RENAME COLUMN note TO remark");

        AssertCode(CamusDBErrorCodes.InsufficientPrivilege,
            () => Lifecycle(ex, db, $"ALTER DATABASE {db} ALTER EDITION 'v1' SET (DEADLINE = '1 day')", tableUser));
        AssertCode(CamusDBErrorCodes.InsufficientPrivilege,
            () => Lifecycle(ex, db, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'", tableUser));
        AssertCode(CamusDBErrorCodes.InsufficientPrivilege,
            () => Lifecycle(ex, db, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'", tableUser));

        Assert.AreEqual(EditionState.Active, await StateOf(ex, db));
    }

    [Test]
    public async Task AlterWithoutDrop_StartsTheMigrationAndMovesTheDeadline_ButEndsItOnlyWithDropFromASecondGrant()
    {
        (string db, CommandExecutor ex, Principal root) = await Setup();
        Principal alterer = await UserWith(ex, root, "alterer", $"ALTER ON {db}.*");

        await Block(ex, db, alterer, "ALTER TABLE orders RENAME COLUMN note TO remark");
        await Lifecycle(ex, db, $"ALTER DATABASE {db} ALTER EDITION 'v1' SET (DEADLINE = '1 day')", alterer);

        AssertCode(CamusDBErrorCodes.InsufficientPrivilege,
            () => Lifecycle(ex, db, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'", alterer));
        AssertCode(CamusDBErrorCodes.InsufficientPrivilege,
            () => Lifecycle(ex, db, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'", alterer));
        Assert.AreEqual(EditionState.Active, await StateOf(ex, db));

        // DROP arrives in a GRANT of its own. The two privileges are checked one at a time, so it counts.
        await ServerDdl(ex, $"GRANT DROP ON {db}.* TO alterer", root);
        alterer = await Login(ex, "alterer", "pw");

        await Lifecycle(ex, db, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'", alterer);
        Assert.AreEqual(EditionState.Current, await StateOf(ex, db));
    }

    [Test]
    public async Task GlobalGrant_Satisfies_TheDatabaseScope()
    {
        (string db, CommandExecutor ex, Principal root) = await Setup();
        Principal operatorUser = await UserWith(ex, root, "operator", "ALTER, DROP ON *.*");

        await Block(ex, db, operatorUser, "ALTER TABLE orders RENAME COLUMN note TO remark");
        await Lifecycle(ex, db, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'", operatorUser);

        Assert.AreEqual(EditionState.Current, await StateOf(ex, db));
    }

    [Test]
    public async Task StatementsInTheBlock_KeepTheirOwnChecks()
    {
        (string db, CommandExecutor ex, Principal root) = await Setup();
        Principal alterer = await UserWith(ex, root, "alterer", $"ALTER ON {db}.*");

        // ALTER on the database opens the block, and CREATE TABLE in it still needs CREATE TABLE.
        AssertCode(CamusDBErrorCodes.InsufficientPrivilege,
            () => Block(ex, db, alterer, "CREATE TABLE regions (id int64 PRIMARY KEY NOT NULL, name STRING NULL)"));

        Assert.IsNull(await StateOf(ex, db), "the failed statement rolls the block back");
    }

    [Test]
    public async Task ADatabaseTheCallerCannotSee_IsAnsweredAsOneThatDoesNotExist()
    {
        (string db, CommandExecutor ex, Principal root) = await Setup();
        await Block(ex, db, root, "ALTER TABLE orders RENAME COLUMN note TO remark");

        // The caller holds every edition privilege, on another database only. The context database is that one,
        // and the statement names the first.
        string other = "edpriv" + Guid.NewGuid().ToString("n");
        await ex.CreateDatabase(new CreateDatabaseTicket(name: other, ifNotExists: false));
        TrackDatabase(other, ex);

        Principal stranger = await UserWith(ex, root, "stranger", $"ALTER, DROP, CREATE TABLE ON {other}.*");

        CamusDBException unknown = Assert.ThrowsAsync<CamusDBException>(
            async () => await Lifecycle(ex, other, "ALTER DATABASE nosuchdb COMPLETE EDITION 'v1'", stranger))!;

        foreach (string sql in new[]
        {
            $"ALTER DATABASE {db} COMPLETE EDITION 'v1'",
            $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'",
            $"ALTER DATABASE {db} ALTER EDITION 'v1' SET (DEADLINE = '1 day')",
        })
        {
            CamusDBException hidden = Assert.ThrowsAsync<CamusDBException>(async () => await Lifecycle(ex, other, sql, stranger))!;
            Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, hidden.Code, sql);
            Assert.AreEqual(unknown.Code, hidden.Code, "the same answer as a name that is not registered");
            Assert.AreEqual(unknown.Message.Replace("nosuchdb", db), hidden.Message);
        }

        AssertCode(CamusDBErrorCodes.DatabaseDoesntExist,
            () => Block(ex, db, stranger, "ALTER TABLE orders RENAME COLUMN remark TO memo"));

        Assert.AreEqual(EditionState.Active, await StateOf(ex, db));
    }
}

/// <summary><see cref="SchemaEditionPrivilegeScenarios"/> on a standalone engine.</summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSchemaEditionPrivileges : SchemaEditionPrivilegeScenarios
{
    protected override bool ClusterMode => false;
}

/// <summary><see cref="SchemaEditionPrivilegeScenarios"/> on a cluster-mode engine: each step goes through the schema log.</summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSchemaEditionPrivilegesCluster : SchemaEditionPrivilegeScenarios
{
    protected override bool ClusterMode => true;
}
