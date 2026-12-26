/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Auth;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Tests.Storage;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The bootstrap of a start with authentication on, over the catalog that an earlier start left. Only the
/// bootstrap can create a superuser, so a node that skips it while no account is a superuser cannot be
/// administered. Each engine built over the fixture's node loads the catalog from storage, as a start does.
/// </summary>
[TestFixture]
// Serial: boots an embedded Kahuna node per test, like the other authentication fixtures.
[NonParallelizable]
internal sealed class TestBootstrapSuperuser : BaseTest
{
    private readonly ConcurrentQueue<(LogLevel Level, string Text)> log = new();

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        AuthenticationEnabled = true,
        AccessTokenServerKey = "bootstrap-test-key-padded-to-the-32-byte-floor",
    };

    [SetUp]
    public void ClearLog() => log.Clear();

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        RecordingLogger recording = new(log);
        return new(new CommandValidator(options), new CatalogsManager(recording), recording, options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
    }

    /// <summary>Keeps the level and the text of every line, so a test reads what an operator would.</summary>
    private sealed class RecordingLogger(ConcurrentQueue<(LogLevel, string)> lines) : ILogger<ICamusDB>
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            lines.Enqueue((logLevel, formatter(state, exception)));
    }

    /// <summary>
    /// Runs one action the first time that a scan of the authentication keyspace ends, and one the first
    /// time that a user key is about to be locked. A test commits the change of another node there.
    /// </summary>
    private sealed class InterruptingKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        public Func<Task>? AfterScan;
        public Func<Task>? BeforeUserLock;

        public override async IAsyncEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)> LocateAndScanRange(
            HLCTimestamp txId, string prefix, string? startKey, bool startInclusive, string? endKey,
            bool endInclusive, int pageSize, HLCTimestamp readTimestamp, KeyValueDurability durability,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct, string coordinatorKey = "",
            TransactionOperationId operationId = default, KeyValueScanObservationSink? observations = null,
            KeyValueReadMode readMode = KeyValueReadMode.Default)
        {
            await foreach ((string Key, ReadOnlyKeyValueEntry Entry) item in base.LocateAndScanRange(
                txId, prefix, startKey, startInclusive, endKey, endInclusive, pageSize, readTimestamp, durability, ct,
                coordinatorKey, operationId, observations, readMode))
                yield return item;

            if (Interlocked.Exchange(ref AfterScan, null) is { } action)
                await action();
        }

        public override async Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireExclusiveLock(
            HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability,
            CancellationToken cancellationToken, string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            if (key.Contains("auth/user:", StringComparison.Ordinal) && Interlocked.Exchange(ref BeforeUserLock, null) is { } action)
                await action();

            return await base.LocateAndTryAcquireExclusiveLock(
                transactionId, key, expiresMs, durability, cancellationToken, coordinatorKey, operationId);
        }
    }

    private CamusDBOptions AuthenticationOff => Options with { AuthenticationEnabled = false };

    private static Task<ExecuteDDLSQLResult> Run(CommandExecutor executor, string sql, Principal? principal = null) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: "", sql: sql, parameters: null, principal: principal));

    private static async Task<Principal> Login(CommandExecutor executor, string user, string password) =>
        await executor.ResolvePrincipalAsync((await executor.LoginAsync(user, password)).Token);

    private static string StartRefused(CommandExecutor executor, string user, string password)
    {
        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(
            async () => await executor.EnsureBootstrapSuperuserAsync(user, password))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidConfig, refused.Code, refused.Message);
        return refused.Message;
    }

    private string[] Lines(LogLevel level, string text) =>
        [.. log.Where(line => line.Level == level && line.Text.Contains(text, StringComparison.OrdinalIgnoreCase)).Select(line => line.Text)];

    private Credential Password(string password) => PasswordHasher.Hash(password, Options.PasswordHashIterations);

    [Test]
    public async Task AUserCreatedWhileAuthenticationWasOff_DoesNotPreventTheBootstrap()
    {
        await Run(CreateCommandExecutor(AuthenticationOff), "CREATE USER early_user IDENTIFIED BY 'early-pw'");

        CommandExecutor secured = CreateCommandExecutor(Options);
        await secured.EnsureBootstrapSuperuserAsync("admin", "admin-pw");

        Assert.AreEqual(1, Lines(LogLevel.Information, "Bootstrap superuser 'admin' created").Length);
        Assert.IsEmpty(Lines(LogLevel.Warning, "CAMUSDB_BOOTSTRAP"));

        Principal admin = await Login(secured, "admin", "admin-pw");
        Assert.IsTrue(admin.IsSuperuser);
        await Run(secured, "CREATE USER later_user IDENTIFIED BY 'later-pw'", admin);

        Assert.IsFalse((await Login(secured, "early_user", "early-pw")).IsSuperuser, "the bootstrap must not promote an account");
    }

    [TestCase("app")]
    [TestCase("APP")]
    public async Task AnOrdinaryAccountWithTheBootstrapName_RefusesTheStart_AndKeepsItsPassword(string bootstrapName)
    {
        CommandExecutor open = CreateCommandExecutor(AuthenticationOff);
        await Run(open, "CREATE USER app IDENTIFIED BY 'app-pw'");

        CommandExecutor secured = CreateCommandExecutor(Options);
        string message = StartRefused(secured, bootstrapName, "admin-pw");
        StringAssert.Contains($"'{bootstrapName}' belongs to an account that is not a superuser", message);
        StringAssert.Contains("CAMUSDB_BOOTSTRAP_USER", message);

        Assert.IsFalse((await Login(secured, "app", "app-pw")).IsSuperuser);

        // The two recoveries that the message names.
        await CreateCommandExecutor(Options).EnsureBootstrapSuperuserAsync("admin", "admin-pw");
        await Run(open, "DROP USER admin");
        await Run(open, "DROP USER app");

        CommandExecutor recovered = CreateCommandExecutor(Options);
        await recovered.EnsureBootstrapSuperuserAsync(bootstrapName, "admin-pw");
        Assert.IsTrue((await Login(recovered, "app", "admin-pw")).IsSuperuser);
    }

    [TestCase("", "")]
    [TestCase("admin", "")]
    [TestCase("", "admin-pw")]
    public async Task NoSuperuserAndNoBootstrapValues_RefusesTheStart_AndNamesTheAccounts(string user, string password)
    {
        CommandExecutor open = CreateCommandExecutor(AuthenticationOff);
        await Run(open, "CREATE USER billing IDENTIFIED BY 'pw'");
        await Run(open, "CREATE USER app IDENTIFIED BY 'pw'");

        string message = StartRefused(CreateCommandExecutor(Options), user, password);

        StringAssert.Contains("no account is a superuser (accounts: 'app', 'billing')", message);
        StringAssert.Contains("CAMUSDB_BOOTSTRAP_USER", message);
        StringAssert.Contains("CAMUSDB_BOOTSTRAP_PASSWORD", message);
    }

    [Test]
    public async Task TheStartupError_NamesAtMostTenAccounts()
    {
        AuthCatalog catalog = await AuthCatalog.OpenAsync(TestNode!, Options);

        for (int i = 0; i < 12; i++)
            await catalog.CreateUserAsync($"user_{i:00}", credential: null, ifNotExists: false);

        string message = StartRefused(CreateCommandExecutor(Options), "", "");

        StringAssert.Contains("'user_09' and 2 more)", message);
        StringAssert.DoesNotContain("user_10", message);
    }

    [Test]
    public async Task ALaterStartWithBootstrapValues_WarnsOnce_AndKeepsTheSuperuser()
    {
        await CreateCommandExecutor(Options).EnsureBootstrapSuperuserAsync("admin", "first-pw");
        Assert.IsEmpty(Lines(LogLevel.Warning, "CAMUSDB_BOOTSTRAP"));

        CommandExecutor later = CreateCommandExecutor(Options);
        await later.EnsureBootstrapSuperuserAsync("other", "second-pw");

        Assert.AreEqual(1, Lines(LogLevel.Warning, "CAMUSDB_BOOTSTRAP_PASSWORD are ignored").Length);
        Assert.IsTrue((await Login(later, "admin", "first-pw")).IsSuperuser);
        Assert.ThrowsAsync<CamusDBException>(async () => await later.LoginAsync("other", "second-pw"));
    }

    [Test]
    public async Task ALaterStartWithoutBootstrapValues_StartsWithNoWarning()
    {
        await CreateCommandExecutor(Options).EnsureBootstrapSuperuserAsync("admin", "admin-pw");
        await CreateCommandExecutor(Options).EnsureBootstrapSuperuserAsync("", "");

        Assert.IsEmpty(Lines(LogLevel.Warning, "CAMUSDB_BOOTSTRAP"));
    }

    [Test]
    public async Task CreateUser_WarnsOnlyWhileAuthenticationIsOff()
    {
        CommandExecutor open = CreateCommandExecutor(AuthenticationOff);
        StringAssert.Contains("'app' has no effect", (await Run(open, "CREATE USER app IDENTIFIED BY 'pw'")).Warning);

        ExecuteNonSQLResult nonQuery = await open.ExecuteNonSQLQuery(new ExecuteSQLTicket(
            txnState: null!, database: "", sql: "CREATE USER IF NOT EXISTS app IDENTIFIED BY 'pw'", parameters: null));
        StringAssert.Contains("'app' has no effect", nonQuery.Warning);

        CommandExecutor secured = CreateCommandExecutor(Options);
        await secured.EnsureBootstrapSuperuserAsync("admin", "admin-pw");
        Principal admin = await Login(secured, "admin", "admin-pw");
        Assert.IsNull((await Run(secured, "CREATE USER other IDENTIFIED BY 'pw'", admin)).Warning);
    }

    /// <summary>
    /// Another node creates a superuser of another name after this node checked for one and before it
    /// writes. The two nodes write different user keys, so only the generation shows the conflict.
    /// </summary>
    [Test]
    public async Task ASuperuserThatAnotherNodeCreatesAfterTheCheck_IsTheOnlyOne()
    {
        AuthCatalog other = await AuthCatalog.OpenAsync(TestNode!, Options, isClusterMode: true);
        InterruptingKahuna store = new(TestNode!.Kahuna);
        AuthCatalog catalog = await AuthCatalog.OpenForTestingAsync(TestNode!, store, Options, isClusterMode: true);

        store.BeforeUserLock = async () =>
            Assert.AreEqual(BootstrapSuperuserOutcome.Created, await other.TryBootstrapSuperuserAsync("first", Password("pw")));

        Assert.AreEqual(BootstrapSuperuserOutcome.SuperuserExists, await catalog.TryBootstrapSuperuserAsync("second", Password("pw")));
        Assert.IsNull(store.BeforeUserLock, "the change of the other node did not run");

        AuthCatalog cold = await AuthCatalog.OpenAsync(TestNode!, Options);
        CollectionAssert.AreEqual(new[] { "first" }, (await cold.ListUsersAsync()).Select(user => user.Name));
    }

    /// <summary>
    /// Another node creates an ordinary account after the check. That change moves the generation too, and
    /// the bootstrap must try again and succeed.
    /// </summary>
    [Test]
    public async Task AnAccountThatAnotherNodeCreatesAfterTheCheck_DoesNotStopTheBootstrap()
    {
        AuthCatalog other = await AuthCatalog.OpenAsync(TestNode!, Options, isClusterMode: true);
        InterruptingKahuna store = new(TestNode!.Kahuna);
        AuthCatalog catalog = await AuthCatalog.OpenForTestingAsync(TestNode!, store, Options, isClusterMode: true);

        store.BeforeUserLock = () => other.CreateUserAsync("app", credential: null, ifNotExists: false);

        Assert.AreEqual(BootstrapSuperuserOutcome.Created, await catalog.TryBootstrapSuperuserAsync("admin", Password("pw")));
        CollectionAssert.AreEqual(new[] { "admin", "app" }, (await catalog.ListUsersAsync()).Select(user => user.Name));
        Assert.IsTrue((await other.TryGetUserAsync("admin"))!.IsSuperuser);
    }

    [Test]
    public async Task NodesThatStartTogether_CreateOneSuperuser([Values] bool sameName)
    {
        AuthCatalog seed = await AuthCatalog.OpenAsync(TestNode!, Options, isClusterMode: true);
        await seed.CreateUserAsync("app", credential: null, ifNotExists: false);

        AuthCatalog[] nodes = await Task.WhenAll(Enumerable.Range(0, 3).Select(_ => AuthCatalog.OpenAsync(TestNode!, Options, isClusterMode: true)));
        Credential credential = Password("pw");

        BootstrapSuperuserOutcome[] outcomes = await Task.WhenAll(nodes.Select((node, index) =>
            Task.Run(() => node.TryBootstrapSuperuserAsync(sameName ? "admin" : $"admin_{index}", credential))));

        Assert.AreEqual(1, outcomes.Count(outcome => outcome == BootstrapSuperuserOutcome.Created), string.Join(", ", outcomes));
        Assert.AreEqual(2, outcomes.Count(outcome => outcome == BootstrapSuperuserOutcome.SuperuserExists), string.Join(", ", outcomes));

        AuthCatalog cold = await AuthCatalog.OpenAsync(TestNode!, Options);
        Assert.AreEqual(1, (await cold.ListUsersAsync()).Count(user => user.IsSuperuser));
    }

    /// <summary>
    /// Another node creates the superuser while this node loads the catalog. The load must not mark a cache
    /// without that account as current, because the node would then refuse to start.
    /// </summary>
    [Test]
    public async Task ASuperuserThatAnotherNodeCreatesDuringTheLoad_IsVisibleAfterIt()
    {
        AuthCatalog other = await AuthCatalog.OpenAsync(TestNode!, Options, isClusterMode: true);

        InterruptingKahuna store = new(TestNode!.Kahuna)
        {
            AfterScan = async () => await other.TryBootstrapSuperuserAsync("admin", Password("pw"))
        };

        AuthCatalog catalog = await AuthCatalog.OpenForTestingAsync(TestNode!, store, Options, isClusterMode: true);

        Assert.IsNull(store.AfterScan, "the change of the other node did not run");
        CollectionAssert.AreEqual(new[] { "admin" }, (await catalog.ListUsersAsync()).Select(user => user.Name));
    }
}
