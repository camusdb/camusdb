/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Storage;
using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>RENAME DATABASE … WITH (ALIAS = true [, DEADLINE = '…'])</c> keeps the old name as an alias of the database.
/// These tests drive the SQL entry points of one engine: reads and writes through the alias, <c>SHOW DATABASE
/// ALIASES</c>, <c>ALTER DATABASE … DROP ALIAS</c>, a rename back, the reservation of an alias name against a create,
/// a branch and a rename, the refusal of a drop through an alias, the removal of the aliases with their database, the
/// deadline pass, the alias limit, a request for an edition through an alias, and the aliases of a registry that
/// opens again.
/// </summary>
internal sealed class TestDatabaseAliases : BaseTest
{
    private static string NewName() => "al" + Guid.NewGuid().ToString("n");

    /// <summary>Runs a server-level statement through the DDL entry point: no database context, no transaction.</summary>
    private static Task Server(CommandExecutor executor, string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: "", sql: sql, parameters: null));

    private static async Task<CamusDBException> Refused(Func<Task> action)
    {
        CamusDBException? e = Assert.ThrowsAsync<CamusDBException>(async () => await action());
        return e!;
    }

    /// <summary>The database part of a request name, which can end with <c>@edition</c>.</summary>
    private static string DatabasePart(string name) => name.Split('@')[0];

    /// <summary>Runs a write in a transaction, with the database named <paramref name="name"/>.</summary>
    private static async Task WriteAs(CommandExecutor executor, string name, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(DatabasePart(name));
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, name, sql, null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>Runs a query in a transaction, with the database named <paramref name="name"/>.</summary>
    private static async Task<List<Dictionary<string, ColumnValue>>> QueryAs(CommandExecutor executor, string name, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(DatabasePart(name));
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, name, sql, null));

            List<Dictionary<string, ColumnValue>> rows = [];
            await foreach (QueryResultRow row in cursor)
                rows.Add(new Dictionary<string, ColumnValue>(row.Row, StringComparer.OrdinalIgnoreCase));

            await database.Transactions.CommitAsync(tx);
            return rows;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>The rows of <c>SHOW DATABASE ALIASES</c>, keyed by alias.</summary>
    private static async Task<Dictionary<string, Dictionary<string, ColumnValue>>> Aliases(CommandExecutor executor)
    {
        (DatabaseDescriptor? descriptor, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: null!, database: "", sql: "SHOW DATABASE ALIASES", parameters: null));
        Assert.IsNull(descriptor, "SHOW DATABASE ALIASES is a registry statement and opens no database");

        Dictionary<string, Dictionary<string, ColumnValue>> rows = new(StringComparer.OrdinalIgnoreCase);
        await foreach (QueryResultRow row in cursor)
            rows[row.Row["alias"].StrValue!] = new Dictionary<string, ColumnValue>(row.Row, StringComparer.OrdinalIgnoreCase);
        return rows;
    }

    /// <summary>Creates a database with a table <c>items</c> and one row.</summary>
    private async Task<(string Name, DatabaseDescriptor Database, CommandExecutor Executor)> CreateItemsAsync()
    {
        CommandExecutor executor = CreateCommandExecutor();
        string name = NewName();
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: name, ifNotExists: false));
        TrackDatabase(name, executor);

        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            txnState: null!, database: name, sql: "CREATE TABLE items (id int64 PRIMARY KEY, name string NULL)", parameters: null));
        await WriteAs(executor, name, "INSERT INTO items (id, name) VALUES (1, 'one')");

        return (name, database, executor);
    }

    private async Task<string> RenameWithAliasAsync(CommandExecutor executor, string from, string options = "ALIAS = true")
    {
        string to = NewName();
        await Server(executor, $"ALTER DATABASE {from} RENAME TO {to} WITH ({options})");
        TrackDatabase(to, executor);
        return to;
    }

    private static HLCTimestamp HoursFromNow(double hours) =>
        new(0, DateTimeOffset.UtcNow.AddHours(hours).ToUnixTimeMilliseconds(), 0);

    [Test]
    public async Task RenameWithAlias_TheOldNameReadsAndWritesTheSameDatabase()
    {
        (string old, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        string renamed = await RenameWithAliasAsync(executor, old);

        DatabaseDescriptor throughAlias = await executor.OpenDatabase(old);
        Assert.AreSame(database, throughAlias, "the alias opens the same descriptor");
        Assert.AreEqual(renamed, throughAlias.Name, "the descriptor has the current name, also when the alias opened it");

        await WriteAs(executor, old, "INSERT INTO items (id, name) VALUES (2, 'two')");
        await WriteAs(executor, renamed, "INSERT INTO items (id, name) VALUES (3, 'three')");

        Assert.That((await QueryAs(executor, old, "SELECT id FROM items ORDER BY id")).Select(r => r["id"].LongValue), Is.EqualTo(new long[] { 1, 2, 3 }));
        Assert.That((await QueryAs(executor, renamed, "SELECT id FROM items ORDER BY id")).Select(r => r["id"].LongValue), Is.EqualTo(new long[] { 1, 2, 3 }));

        // A schema change through the alias changes the database.
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: old, sql: "CREATE TABLE more (id int64 PRIMARY KEY)", parameters: null));
        Assert.IsTrue((await executor.OpenDatabase(renamed)).Schema.Tables.ContainsKey("more"));
    }

    [Test]
    public async Task RenameWithoutAlias_TheOldNameIsGone()
    {
        (string old, _, CommandExecutor executor) = await CreateItemsAsync();
        string renamed = NewName();

        await Server(executor, $"RENAME DATABASE {old} TO {renamed}");
        TrackDatabase(renamed, executor);

        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, (await Refused(() => executor.OpenDatabase(old))).Code);
        Assert.IsFalse((await Aliases(executor)).ContainsKey(old));
    }

    [Test]
    public async Task ShowDatabaseAliases_ListsTheAliasUnderTheCurrentName()
    {
        (string old, _, CommandExecutor executor) = await CreateItemsAsync();
        string renamed = await RenameWithAliasAsync(executor, old);
        string later = await RenameWithAliasAsync(executor, renamed, "ALIAS = true, DEADLINE = '2 days'");

        Dictionary<string, Dictionary<string, ColumnValue>> rows = await Aliases(executor);

        // The first alias is listed under the name the database has now, not the name the first rename gave it.
        Assert.AreEqual(later, rows[old]["database"].StrValue);
        Assert.AreEqual("never", rows[old]["deadline"].StrValue);
        Assert.IsNotEmpty(rows[old]["created_at"].StrValue);

        Assert.AreEqual(later, rows[renamed]["database"].StrValue);
        DateTime deadline = DateTime.Parse(rows[renamed]["deadline"].StrValue!, null, System.Globalization.DateTimeStyles.RoundtripKind);
        Assert.That(deadline, Is.EqualTo(DateTime.UtcNow.AddDays(2)).Within(TimeSpan.FromMinutes(5)));
    }

    [Test]
    public async Task DropAlias_TheOldNameStopsResolving()
    {
        (string old, _, CommandExecutor executor) = await CreateItemsAsync();
        string renamed = await RenameWithAliasAsync(executor, old);

        // The no-rows entry point takes the statement too.
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: null!, database: "", sql: $"ALTER DATABASE {renamed} DROP ALIAS {old}", parameters: null));

        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, (await Refused(() => executor.OpenDatabase(old))).Code);
        Assert.IsFalse((await Aliases(executor)).ContainsKey(old));
        Assert.AreEqual(1, (await QueryAs(executor, renamed, "SELECT id FROM items")).Count);

        // The name is free again.
        await executor.CreateDatabase(new CreateDatabaseTicket(name: old, ifNotExists: false));
        TrackDatabase(old, executor);
    }

    [Test]
    public async Task DropAlias_OfAnAliasTheDatabaseDoesNotHave_IsRefused()
    {
        (string first, _, CommandExecutor executor) = await CreateItemsAsync();
        string firstRenamed = await RenameWithAliasAsync(executor, first);

        string second = NewName();
        await executor.CreateDatabase(new CreateDatabaseTicket(name: second, ifNotExists: false));
        TrackDatabase(second, executor);

        CamusDBException unknown = await Refused(() => Server(executor, $"ALTER DATABASE {second} DROP ALIAS nosuchalias"));
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, unknown.Code);

        // The alias of another database is not this database's to drop.
        CamusDBException other = await Refused(() => Server(executor, $"ALTER DATABASE {second} DROP ALIAS {first}"));
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, other.Code);
        StringAssert.Contains($"has no alias '{first}'", other.Message);
        Assert.AreEqual(firstRenamed, (await executor.OpenDatabase(first)).Name);

        CamusDBException missing = await Refused(() => Server(executor, $"ALTER DATABASE {NewName()} DROP ALIAS {first}"));
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, missing.Code);
    }

    [Test]
    public async Task RenameBack_RemovesTheAlias()
    {
        (string old, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();
        string renamed = await RenameWithAliasAsync(executor, old);

        await Server(executor, $"RENAME DATABASE {renamed} TO {old}");

        Assert.IsFalse((await Aliases(executor)).ContainsKey(old), "a rename back to an alias makes it a name again");
        Assert.AreEqual(old, (await executor.OpenDatabase(old)).Name);
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, (await Refused(() => executor.OpenDatabase(renamed))).Code);

        // A rename back that keeps an alias swaps them.
        string again = await RenameWithAliasAsync(executor, old);
        await Server(executor, $"RENAME DATABASE {again} TO {old} WITH (ALIAS = true)");

        Dictionary<string, Dictionary<string, ColumnValue>> rows = await Aliases(executor);
        Assert.IsFalse(rows.ContainsKey(old));
        Assert.AreEqual(old, rows[again]["database"].StrValue);
        Assert.AreSame(database, await executor.OpenDatabase(again));
    }

    [Test]
    public async Task CreateDatabase_WithTheNameOfAnAlias_IsRefused()
    {
        (string old, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();
        string renamed = await RenameWithAliasAsync(executor, old);

        CamusDBException e = await Refused(() => executor.CreateDatabase(new CreateDatabaseTicket(name: old, ifNotExists: false)));
        Assert.AreEqual(CamusDBErrorCodes.DatabaseAlreadyExists, e.Code);
        StringAssert.Contains($"alias of database '{renamed}'", e.Message);

        // IF NOT EXISTS finds the renamed database, as a client that still sends the old name expects.
        DatabaseDescriptor opened = await executor.CreateDatabase(new CreateDatabaseTicket(name: old, ifNotExists: true));
        Assert.AreSame(database, opened);
    }

    [Test]
    public async Task CreateBranch_WithTheNameOfAnAlias_IsRefused()
    {
        (string old, _, CommandExecutor executor) = await CreateItemsAsync();
        await RenameWithAliasAsync(executor, old);

        string source = NewName();
        await executor.CreateDatabase(new CreateDatabaseTicket(name: source, ifNotExists: false));
        TrackDatabase(source, executor);

        CamusDBException e = await Refused(() => Server(executor, $"CREATE DATABASE {old} BRANCH FROM {source}"));
        Assert.AreEqual(CamusDBErrorCodes.DatabaseAlreadyExists, e.Code);
    }

    [Test]
    public async Task RenameAnotherDatabase_ToTheNameOfAnAlias_IsRefused()
    {
        (string old, _, CommandExecutor executor) = await CreateItemsAsync();
        string renamed = await RenameWithAliasAsync(executor, old);

        string other = NewName();
        await executor.CreateDatabase(new CreateDatabaseTicket(name: other, ifNotExists: false));
        TrackDatabase(other, executor);

        CamusDBException e = await Refused(() => Server(executor, $"RENAME DATABASE {other} TO {old}"));
        Assert.AreEqual(CamusDBErrorCodes.DatabaseAlreadyExists, e.Code);
        StringAssert.Contains($"'{old}' is an alias of database '{renamed}'", e.Message);

        // The refused rename changed nothing.
        Assert.AreEqual(other, (await executor.OpenDatabase(other)).Name);
        Assert.AreEqual(renamed, (await executor.OpenDatabase(old)).Name);

        // A rename names the database by its name, not by an alias.
        CamusDBException throughAlias = await Refused(() => Server(executor, $"RENAME DATABASE {old} TO {NewName()}"));
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, throughAlias.Code);
    }

    [Test]
    public async Task DropDatabase_ThroughAnAlias_IsRefused_AlsoWithIfExists()
    {
        (string old, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();
        string renamed = await RenameWithAliasAsync(executor, old);

        foreach (string sql in new[] { $"DROP DATABASE {old}", $"DROP DATABASE IF EXISTS {old}" })
        {
            CamusDBException e = await Refused(() => Server(executor, sql));
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, e.Code, sql);
            StringAssert.Contains($"'{old}' is an alias of database '{renamed}'", e.Message, sql);
        }

        Assert.IsFalse(database.IsDropped);
        Assert.AreEqual(1, (await QueryAs(executor, renamed, "SELECT id FROM items")).Count);
    }

    [Test]
    public async Task DropDatabase_RemovesItsAliases_AndFreesTheirNames()
    {
        (string old, _, CommandExecutor executor) = await CreateItemsAsync();
        string middle = await RenameWithAliasAsync(executor, old);
        string renamed = await RenameWithAliasAsync(executor, middle);

        await Server(executor, $"DROP DATABASE {renamed}");

        Dictionary<string, Dictionary<string, ColumnValue>> rows = await Aliases(executor);
        Assert.IsFalse(rows.ContainsKey(old));
        Assert.IsFalse(rows.ContainsKey(middle));

        DatabaseRegistry registry = await executor.GetDatabaseRegistryAsync();
        Assert.IsNull(await registry.TryGetAliasAsync(old));
        Assert.IsNull(await registry.TryGetAliasAsync(middle));

        await executor.CreateDatabase(new CreateDatabaseTicket(name: old, ifNotExists: false));
        TrackDatabase(old, executor);
        Assert.AreEqual(0, (await executor.OpenDatabase(old)).Schema.Tables.Count);
    }

    [Test]
    public async Task DeadlinePass_RemovesOnlyTheAliasesWhoseDeadlinePassed()
    {
        (string first, _, CommandExecutor executor) = await CreateItemsAsync();
        string firstRenamed = await RenameWithAliasAsync(executor, first, "ALIAS = true, DEADLINE = '1 hour'");

        string second = NewName();
        await executor.CreateDatabase(new CreateDatabaseTicket(name: second, ifNotExists: false));
        TrackDatabase(second, executor);
        string secondRenamed = await RenameWithAliasAsync(executor, second);

        Assert.AreEqual(0, await executor.RunDatabaseAliasPassAsync(HoursFromNow(0.5)), "no deadline passed yet");
        Assert.AreEqual(firstRenamed, (await executor.OpenDatabase(first)).Name);

        Assert.AreEqual(1, await executor.RunDatabaseAliasPassAsync(HoursFromNow(2)));

        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, (await Refused(() => executor.OpenDatabase(first))).Code);
        Assert.AreEqual(secondRenamed, (await executor.OpenDatabase(second)).Name, "an alias with no deadline stays");
        Assert.IsFalse((await Aliases(executor)).ContainsKey(first));

        Assert.AreEqual(0, await executor.RunDatabaseAliasPassAsync(HoursFromNow(48)), "a second pass has nothing to remove");
    }

    [Test]
    public async Task CaseOnlyRename_KeepsNoAlias()
    {
        (string old, _, CommandExecutor executor) = await CreateItemsAsync();
        string upper = old.ToUpperInvariant();

        await Server(executor, $"RENAME DATABASE {old} TO {upper} WITH (ALIAS = true)");

        Assert.IsFalse((await Aliases(executor)).ContainsKey(old));
        Assert.AreEqual(upper, (await executor.OpenDatabase(old)).Name);
    }

    [Test]
    public async Task AliasLimit_RefusesOneAliasMore_AndTheRefusedRenameChangesNothing()
    {
        (string name, _, CommandExecutor executor) = await CreateItemsAsync();
        string first = name;

        for (int i = 0; i < DatabaseRegistry.MaxAliasesPerDatabase; i++)
            name = await RenameWithAliasAsync(executor, name);

        string refusedName = NewName();
        CamusDBException e = await Refused(() => Server(executor, $"RENAME DATABASE {name} TO {refusedName} WITH (ALIAS = true)"));
        Assert.AreEqual(CamusDBErrorCodes.SchemaLimitExceeded, e.Code);
        Assert.AreEqual(name, (await executor.OpenDatabase(name)).Name);
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, (await Refused(() => executor.OpenDatabase(refusedName))).Code);

        // A rename with no alias is not limited, and a dropped alias makes room.
        string plain = NewName();
        await Server(executor, $"RENAME DATABASE {name} TO {plain}");
        TrackDatabase(plain, executor);

        await Server(executor, $"ALTER DATABASE {plain} DROP ALIAS {first}");
        await RenameWithAliasAsync(executor, plain);
    }

    [Test]
    public async Task EditionRequest_ThroughAnAlias_SelectsTheEdition()
    {
        (string old, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, old, "BEGIN EDITION 'v1'", null));
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, old, "ALTER TABLE items ADD COLUMN note string NULL", null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        await RenameWithAliasAsync(executor, old);

        await WriteAs(executor, old + "@v1", "INSERT INTO items (id, name, note) VALUES (2, 'two', 'n2')");

        List<Dictionary<string, ColumnValue>> newer = await QueryAs(executor, old + "@v1", "SELECT * FROM items WHERE id = 2");
        Assert.AreEqual("n2", newer.Single()["note"].StrValue);

        List<Dictionary<string, ColumnValue>> older = await QueryAs(executor, old + "@base", "SELECT * FROM items WHERE id = 2");
        Assert.IsFalse(older.Single().ContainsKey("note"), "the previous edition does not see the column, also through the alias");
    }

    [Test]
    public async Task Branch_OfARenamedDatabase_ThroughItsAlias()
    {
        (string old, _, CommandExecutor executor) = await CreateItemsAsync();
        await RenameWithAliasAsync(executor, old);

        string branch = NewName();
        await Server(executor, $"CREATE DATABASE {branch} BRANCH FROM {old}");
        TrackDatabase(branch, executor);

        Assert.AreEqual(1, (await QueryAs(executor, branch, "SELECT id FROM items")).Count);
    }

    [Test]
    public async Task ARegistryThatOpensAgain_LoadsTheAliases()
    {
        (string old, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();
        string renamed = await RenameWithAliasAsync(executor, old, "ALIAS = true, DEADLINE = '3 hours'");

        DatabaseRegistry reopened = await DatabaseRegistry.OpenAsync(TestNode!, Options);
        try
        {
            DatabaseRegistryEntry? entry = await reopened.TryResolveEntryAsync(old);
            Assert.IsNotNull(entry);
            Assert.AreEqual(database.Id, entry!.Id);
            Assert.AreEqual(renamed, entry.Name);

            DatabaseAliasRecord alias = (await reopened.ListAliasesAsync()).Single(a => a.Alias == old);
            Assert.AreEqual(database.Id, alias.DatabaseId);
            Assert.AreEqual(renamed, alias.RenamedTo);
            Assert.IsFalse(alias.Deadline.IsNull());
            Assert.That(alias.Deadline.L - alias.CreatedAt.L, Is.EqualTo((long)TimeSpan.FromHours(3).TotalMilliseconds));
        }
        finally
        {
            await reopened.DisposeAsync();
        }
    }

    /// <summary>
    /// Starts a <c>DROP DATABASE</c> of <paramref name="database"/> and holds it at its DDL gate, after its checks and
    /// its drop intent, until the returned release runs.
    /// </summary>
    private static async Task<(Task Drop, Func<Task> Release)> HeldDropAsync(
        CommandExecutor executor, DatabaseRegistry registry, DatabaseDescriptor database, string name, bool force)
    {
        await database.SchemaDdlSemaphore.WaitAsync();
        Task drop = executor.DropDatabase(new DropDatabaseTicket(name, force: force));

        for (int i = 0; i < 200 && !await registry.DropMarkers.HasDropIntentAsync(database.Id); i++)
            await Task.Delay(10);
        Assert.IsTrue(await registry.DropMarkers.HasDropIntentAsync(database.Id), "the drop reached its DDL gate");

        return (drop, () =>
        {
            database.SchemaDdlSemaphore.Release();
            return Task.CompletedTask;
        });
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task ADropThatARenameOvertakes_IsRefused_AndKeepsTheData(bool force)
    {
        (string name, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();
        DatabaseRegistry registry = await executor.GetDatabaseRegistryAsync();

        (Task drop, Func<Task> release) = await HeldDropAsync(executor, registry, database, name, force);
        string renamed;
        try
        {
            renamed = await RenameWithAliasAsync(executor, name);
        }
        finally
        {
            await release();
        }

        CamusDBException? e = Assert.ThrowsAsync<CamusDBException>(async () => await drop);
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, e!.Code);

        Assert.AreEqual(renamed, await registry.TryResolveNameByIdAsync(database.Id), "the database stays registered");
        Assert.AreEqual(1, (await QueryAs(executor, renamed, "SELECT id FROM items")).Count, "the drop purged nothing");
        Assert.AreEqual(1, (await QueryAs(executor, name, "SELECT id FROM items")).Count, "the alias stays");

        if (!force)
            Assert.IsNull(await registry.Orphans.TryGetDatabaseOrphanAsync(database.Id), "the refused drop removed its orphan record");
    }

    [Test]
    public async Task ADropThatARenameAndACreateOvertake_RemovesNeitherDatabase()
    {
        (string name, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();
        DatabaseRegistry registry = await executor.GetDatabaseRegistryAsync();
        string renamed = NewName();

        (Task drop, Func<Task> release) = await HeldDropAsync(executor, registry, database, name, force: true);
        DatabaseDescriptor other;
        try
        {
            await Server(executor, $"ALTER DATABASE {name} RENAME TO {renamed}");
            TrackDatabase(renamed, executor);
            other = await executor.CreateDatabase(new CreateDatabaseTicket(name: name, ifNotExists: false));
        }
        finally
        {
            await release();
        }

        CamusDBException? e = Assert.ThrowsAsync<CamusDBException>(async () => await drop);
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, e!.Code);

        Assert.AreEqual(other.Id, await registry.TryResolveIdAsync(name), "the database that took the name stays");
        Assert.AreEqual(database.Id, await registry.TryResolveIdAsync(renamed), "the renamed database stays");
        Assert.AreEqual(1, (await QueryAs(executor, renamed, "SELECT id FROM items")).Count, "the drop purged nothing");
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task ABranchThroughAnAlias_ThatGoesAwayDuringTheFork_KeepsItsInheritedRows(bool reassign)
    {
        (string root, _, CommandExecutor executor) = await CreateItemsAsync();
        DatabaseRegistry registry = await executor.GetDatabaseRegistryAsync();

        string source = NewName();
        DatabaseDescriptor sourceDatabase = await executor.CreateDatabase(new CreateDatabaseTicket(source, false, root));
        TrackDatabase(source, executor);
        string renamed = await RenameWithAliasAsync(executor, source);
        Assert.AreEqual(1, registry.Get(renamed)!.Ancestors.Count);

        string branch = NewName();
        await sourceDatabase.SchemaDdlSemaphore.WaitAsync();
        Task<DatabaseDescriptor> creating = executor.CreateDatabase(new CreateDatabaseTicket(branch, false, source));
        try
        {
            await Task.Delay(100);
            Assert.IsFalse(creating.IsCompleted, "the branch waits at the DDL gate of its source");

            // The alias that named the source goes away, and another database can take its name.
            await Server(executor, $"ALTER DATABASE {renamed} DROP ALIAS {source}");
            if (reassign)
                await executor.CreateDatabase(new CreateDatabaseTicket(source, false));
        }
        finally
        {
            sourceDatabase.SchemaDdlSemaphore.Release();
        }

        await creating;
        TrackDatabase(branch, executor);

        DatabaseRegistryEntry child = (await registry.TryResolveEntryAsync(branch))!;
        Assert.AreEqual(2, child.Ancestors.Count, "the branch keeps the parent and the grandparent");
        Assert.AreEqual(sourceDatabase.Id, child.Ancestors[0].DatabaseId);
        Assert.AreEqual(1, (await QueryAs(executor, branch, "SELECT id FROM items")).Count, "the branch reads the row of the root");
    }

    [Test]
    public async Task ADeadlinePastTheYear9999_IsRefused()
    {
        (string name, _, CommandExecutor executor) = await CreateItemsAsync();
        string to = NewName();

        CamusDBException e = await Refused(() => Server(executor, $"RENAME DATABASE {name} TO {to} WITH (ALIAS = true, DEADLINE = '4000000 days')"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, e.Code);
        StringAssert.Contains("DEADLINE is too long", e.Message);

        DatabaseRegistry registry = await executor.GetDatabaseRegistryAsync();
        Assert.IsNotNull(await registry.TryResolveEntryAsync(name), "the refused rename changed nothing");
        Assert.IsNull(await registry.TryResolveEntryAsync(to));
    }

    [Test]
    public async Task ShowDatabaseAliases_RendersAStoredDeadlineOutsideTheDateRange()
    {
        (string name, _, CommandExecutor executor) = await CreateItemsAsync();
        DatabaseRegistry registry = await executor.GetDatabaseRegistryAsync();
        string renamed = NewName();

        // A deadline that the rename statement now refuses, written as an older version could write it.
        const long farDeadlineMs = 300_000_000_000_000;
        await registry.RenameAsync(name, renamed, new DatabaseAliasRecord
        {
            CreatedAt = HoursFromNow(0),
            Deadline = new HLCTimestamp(0, farDeadlineMs, 0),
        });
        TrackDatabase(renamed, executor);

        Dictionary<string, Dictionary<string, ColumnValue>> aliases = await Aliases(executor);
        Assert.AreEqual(farDeadlineMs.ToString(System.Globalization.CultureInfo.InvariantCulture), aliases[name]["deadline"].StrValue);
    }
}

/// <summary>
/// An alias gives no new access: privileges are kept by database id, so a grant made before a rename applies through
/// the new name and through the alias, a database the caller cannot see stays hidden through its alias, and
/// <c>SHOW DATABASE ALIASES</c> lists only the aliases of the databases the caller can see. Only a superuser drops an
/// alias.
/// </summary>
internal sealed class TestDatabaseAliasPrivileges : BaseTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        AuthenticationEnabled = true,
        AccessTokenServerKey = "alias-privilege-test-key-padded-to-32-bytes",
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-pw",
    };

    private static async Task<Principal> Login(CommandExecutor ex, string user, string password)
        => await ex.ResolvePrincipalAsync((await ex.LoginAsync(user, password)).Token);

    private static Task Server(CommandExecutor ex, string sql, Principal p)
        => ex.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: "", sql: sql, parameters: null, principal: p));

    private static async Task<int> CountAs(CommandExecutor ex, string name, Principal p)
    {
        DatabaseDescriptor d = await ex.OpenDatabase(name);
        KvTransaction tx = await d.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await ex.ExecuteSQLQuery(new ExecuteSQLTicket(tx, name, "SELECT id FROM items", null, p));
            int count = 0;
            await foreach (QueryResultRow _ in cursor)
                count++;
            await d.Transactions.CommitAsync(tx);
            return count;
        }
        finally
        {
            await d.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private async Task<string> CreateItemsAsync(CommandExecutor ex, Principal root)
    {
        string name = "alp" + Guid.NewGuid().ToString("n");
        await ex.CreateDatabase(new CreateDatabaseTicket(name: name, ifNotExists: false));
        TrackDatabase(name, ex);

        await ex.ExecuteDDLSQL(new ExecuteSQLTicket(null!, name, "CREATE TABLE items (id int64 PRIMARY KEY)", null, root));

        DatabaseDescriptor d = await ex.OpenDatabase(name);
        KvTransaction tx = await d.Transactions.BeginAsync();
        await ex.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, name, "INSERT INTO items (id) VALUES (1)", null, root));
        await d.Transactions.CommitAsync(tx);
        return name;
    }

    [Test]
    public async Task AnAlias_GivesNoNewAccess()
    {
        CommandExecutor ex = CreateCommandExecutor();
        await ex.EnsureBootstrapSuperuserAsync(Options.BootstrapSuperuser, Options.BootstrapSuperuserPassword);
        Principal root = await Login(ex, "root", "root-pw");

        string granted = await CreateItemsAsync(ex, root);
        string hidden = await CreateItemsAsync(ex, root);

        await Server(ex, "CREATE USER u IDENTIFIED BY 'pw'", root);
        await Server(ex, $"GRANT SELECT ON {granted}.* TO u", root);

        string grantedRenamed = "alp" + Guid.NewGuid().ToString("n");
        string hiddenRenamed = "alp" + Guid.NewGuid().ToString("n");
        await Server(ex, $"RENAME DATABASE {granted} TO {grantedRenamed} WITH (ALIAS = true)", root);
        await Server(ex, $"RENAME DATABASE {hidden} TO {hiddenRenamed} WITH (ALIAS = true)", root);
        TrackDatabase(grantedRenamed, ex);
        TrackDatabase(hiddenRenamed, ex);

        Principal u = await Login(ex, "u", "pw");

        // The grant follows the database id through the rename, under both names.
        Assert.AreEqual(1, await CountAs(ex, granted, u));
        Assert.AreEqual(1, await CountAs(ex, grantedRenamed, u));

        // The hidden database stays hidden through its alias, with the error of a name that is not registered.
        CamusDBException hiddenRead = Assert.ThrowsAsync<CamusDBException>(async () => await CountAs(ex, hidden, u))!;
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, hiddenRead.Code);

        // Only a superuser drops an alias.
        CamusDBException drop = Assert.ThrowsAsync<CamusDBException>(async () => await Server(ex, $"ALTER DATABASE {grantedRenamed} DROP ALIAS {granted}", u))!;
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, drop.Code);

        List<string> seenByUser = await AliasNamesAsync(ex, u);
        List<string> seenByRoot = await AliasNamesAsync(ex, root);

        CollectionAssert.Contains(seenByUser, granted);
        CollectionAssert.DoesNotContain(seenByUser, hidden);
        CollectionAssert.IsSubsetOf(new[] { granted, hidden }, seenByRoot);
    }

    private static async Task<List<string>> AliasNamesAsync(CommandExecutor ex, Principal p)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await ex.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: null!, database: "", sql: "SHOW DATABASE ALIASES", parameters: null, principal: p));

        List<string> names = [];
        await foreach (QueryResultRow row in cursor)
            names.Add(row.Row["alias"].StrValue!);
        return names;
    }
}

/// <summary>
/// Cross-node coherence of the aliases. Two <see cref="DatabaseRegistry"/> instances in cluster mode over one shared
/// node stand in for two cluster nodes: each keeps its own caches, and the registry keys are shared. An alias written,
/// dropped or removed by its deadline on one node changes what the other node resolves after the statement returns,
/// a node with a stale cache cannot register one database under two names or drop a database that another node
/// renamed, and an alias resolves to the current name after renames on both nodes.
/// </summary>
internal sealed class TestDatabaseAliasCoherence : BaseTest
{
    private async Task<(DatabaseRegistry a, DatabaseRegistry b)> TwoNodesAsync()
        => (await DatabaseRegistry.OpenAsync(TestNode!, Options, isClusterMode: true),
            await DatabaseRegistry.OpenAsync(TestNode!, Options, isClusterMode: true));

    private static string NewName() => "alc" + Guid.NewGuid().ToString("n");

    private static DatabaseAliasRecord Alias(double deadlineHours = 0)
    {
        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        return new DatabaseAliasRecord
        {
            CreatedAt = new HLCTimestamp(0, now, 0),
            Deadline = deadlineHours > 0 ? new HLCTimestamp(0, now + (long)TimeSpan.FromHours(deadlineHours).TotalMilliseconds, 0) : HLCTimestamp.Zero,
        };
    }

    private static Task<bool> Leader(System.Threading.CancellationToken _) => Task.FromResult(true);

    private static async Task Dispose(DatabaseRegistry a, DatabaseRegistry b)
    {
        await a.DisposeAsync();
        await b.DisposeAsync();
    }

    [Test]
    public async Task RenameWithAlias_OnOneNode_TheOldNameResolvesToTheSameDatabase_OnAnother()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string old = NewName(), renamed = NewName();
            string id = await a.AllocateIdAsync();
            await a.RegisterAsync(old, id);
            Assert.AreEqual(id, (await b.TryResolveEntryAsync(old))!.Id, "B warms the old name");

            await a.RenameAsync(old, renamed, Alias());

            DatabaseRegistryEntry? throughAlias = await b.TryResolveEntryAsync(old);
            Assert.IsNotNull(throughAlias, "the alias resolves on the node that did not run the rename");
            Assert.AreEqual(id, throughAlias!.Id);
            Assert.AreEqual(renamed, throughAlias.Name, "the alias gives the entry under its current name");

            // A second resolve is a hit of the alias cache with the same answer.
            Assert.AreEqual(renamed, (await b.TryResolveEntryAsync(old))!.Name);
        }
        finally
        {
            await Dispose(a, b);
        }
    }

    [Test]
    public async Task DropAlias_OnOneNode_StopsTheResolution_OnAnotherThatCachedIt()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string old = NewName(), renamed = NewName();
            string id = await a.AllocateIdAsync();
            await a.RegisterAsync(old, id);
            await a.RenameAsync(old, renamed, Alias());

            Assert.AreEqual(id, (await b.TryResolveEntryAsync(old))!.Id, "B caches the alias");

            await a.DropAliasAsync(renamed, old);

            Assert.IsNull(await b.TryResolveEntryAsync(old), "a dropped alias must not resolve from the cache of another node");
            Assert.AreEqual(id, (await b.TryResolveEntryAsync(renamed))!.Id);
        }
        finally
        {
            await Dispose(a, b);
        }
    }

    [Test]
    public async Task ExpiredAlias_RemovedOnOneNode_StopsTheResolution_OnAnother()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string old = NewName(), renamed = NewName();
            string id = await a.AllocateIdAsync();
            await a.RegisterAsync(old, id);
            await a.RenameAsync(old, renamed, Alias(deadlineHours: 1));

            Assert.AreEqual(id, (await b.TryResolveEntryAsync(old))!.Id, "B caches the alias");

            HLCTimestamp later = new(0, DateTimeOffset.UtcNow.AddHours(2).ToUnixTimeMilliseconds(), 0);

            // A former leader removes nothing, while the alias is due.
            int asked = 0;
            Assert.AreEqual(0, await a.RemoveExpiredAliasesAsync(later, _ => Task.FromResult(++asked < 0), default));
            Assert.AreEqual(1, asked, "the pass asks for leadership before the removal");
            Assert.AreEqual(id, (await b.TryResolveEntryAsync(old))!.Id, "the alias stays when the pass is not on the leader");

            Assert.AreEqual(1, await a.RemoveExpiredAliasesAsync(later, Leader, default));

            Assert.IsNull(await b.TryResolveEntryAsync(old));
        }
        finally
        {
            await Dispose(a, b);
        }
    }

    [Test]
    public async Task AnAliasWrittenOnOneNode_RefusesARegistrationOfItsName_OnAnother()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string old = NewName(), renamed = NewName();
            string id = await a.AllocateIdAsync();
            await a.RegisterAsync(old, id);
            await a.RenameAsync(old, renamed, Alias());

            string otherId = await b.AllocateIdAsync();
            CamusDBException? e = Assert.ThrowsAsync<CamusDBException>(async () => await b.RegisterAsync(old, otherId));
            Assert.AreEqual(CamusDBErrorCodes.DatabaseAlreadyExists, e!.Code);
            StringAssert.Contains($"is an alias of database '{renamed}'", e.Message);

            Assert.AreEqual(id, (await a.TryResolveEntryAsync(old))!.Id, "the refused registration left the alias");
        }
        finally
        {
            await Dispose(a, b);
        }
    }

    [Test]
    public async Task ARenameOnANodeWithAStaleCache_IsRefused_AndRegistersNoSecondName()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string old = NewName(), renamed = NewName(), third = NewName();
            string id = await a.AllocateIdAsync();
            await a.RegisterAsync(old, id);
            Assert.IsNotNull(await b.TryResolveEntryAsync(old), "B caches the old name");

            await a.RenameAsync(old, renamed, Alias());

            // B renames through its cached entry, which KV no longer has under the old name.
            CamusDBException? e = Assert.ThrowsAsync<CamusDBException>(async () => await b.RenameAsync(old, third, Alias()));
            Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, e!.Code);

            Assert.IsNull(await a.TryResolveEntryAsync(third), "the refused rename registered no second name");
            Assert.AreEqual(renamed, (await a.TryResolveEntryAsync(old))!.Name, "the alias still names the current name");
            Assert.AreEqual(1, (await a.ScanAllEntriesAsync()).Count(entry => entry.Id == id));
        }
        finally
        {
            await Dispose(a, b);
        }
    }

    [Test]
    public async Task AnUnregisterOnANodeWithAStaleCache_IsRefused()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string old = NewName(), renamed = NewName();
            string id = await a.AllocateIdAsync();
            await a.RegisterAsync(old, id);
            Assert.IsNotNull(await b.TryResolveEntryAsync(old), "B caches the old name");

            await a.RenameAsync(old, renamed);

            CamusDBException? e = Assert.ThrowsAsync<CamusDBException>(async () => await b.UnregisterAsync(old, id));
            Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, e!.Code);

            // Without an id, a name that KV does not register is a no-op, also on a node whose cache still has it.
            await b.UnregisterAsync(old);

            Assert.AreEqual(id, (await a.TryResolveEntryAsync(renamed))!.Id, "the database stays registered under its new name");
        }
        finally
        {
            await Dispose(a, b);
        }
    }

    [Test]
    public async Task RenamesOnTwoNodes_TheFirstAliasResolvesToTheCurrentName()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string first = NewName(), second = NewName(), third = NewName();
            string id = await a.AllocateIdAsync();
            await a.RegisterAsync(first, id);
            await a.RenameAsync(first, second, Alias());

            // A caches the alias and the entry under the second name.
            Assert.AreEqual(second, (await a.TryResolveEntryAsync(first))!.Name);

            // B renames again: B reads the second name before its rename.
            Assert.IsNotNull(await b.TryResolveEntryAsync(second));
            await b.RenameAsync(second, third, Alias());

            DatabaseRegistryEntry? entry = await a.TryResolveEntryAsync(first);
            Assert.IsNotNull(entry);
            Assert.AreEqual(id, entry!.Id);
            Assert.AreEqual(third, entry.Name, "the first alias gives the name of the last rename, not a cached former name");
            Assert.AreEqual(third, (await a.TryResolveEntryAsync(second))!.Name);
        }
        finally
        {
            await Dispose(a, b);
        }
    }

    [Test]
    public async Task ARegistryThatOpensAgain_InClusterMode_LoadsTheAliases()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string old = NewName(), renamed = NewName();
            string id = await a.AllocateIdAsync();
            await a.RegisterAsync(old, id);
            await a.RenameAsync(old, renamed, Alias());
        }
        finally
        {
            await Dispose(a, b);
        }

        DatabaseRegistry restarted = await DatabaseRegistry.OpenAsync(TestNode!, Options, isClusterMode: true);
        try
        {
            IReadOnlyList<DatabaseAliasRecord> aliases = await restarted.ListAliasesAsync();
            Assert.AreEqual(1, aliases.Count);
            Assert.AreEqual(aliases[0].DatabaseId, (await restarted.TryResolveEntryAsync(aliases[0].Alias))!.Id);
        }
        finally
        {
            await restarted.DisposeAsync();
        }
    }

    /// <summary>
    /// Test-only wrapper of the store under one registry: it runs a step of another registry at a set point of a
    /// registry change (after a scan, after a commit, before the write of the generation key), counts the scans, and
    /// can fail the lock of one key. Each step runs once. All other calls go to the embedded store.
    /// </summary>
    private sealed class RegistryGate(IKahuna inner) : DelegatingKahuna(inner)
    {
        public Func<Task>? BeforeGenerationWrite;

        public Func<Task>? AfterScan;

        public Func<Task>? AfterCommit;

        public string? FailLockOn;

        public int Scans;

        public override async Task<KeyValueWriteAnswer> LocateAndTrySetKeyValue(
            HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision,
            KeyValueFlags flags, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken,
            long routedGeneration = 0, string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            if (key.EndsWith("/generation", StringComparison.Ordinal) && Interlocked.Exchange(ref BeforeGenerationWrite, null) is { } step)
                await step();

            return await base.LocateAndTrySetKeyValue(
                transactionId, key, value, compareValue, compareRevision, flags, expiresMs, durability, cancellationToken,
                routedGeneration, coordinatorKey, operationId);
        }

        public override async IAsyncEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)> LocateAndScanRange(
            HLCTimestamp txId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive,
            int pageSize, HLCTimestamp readTimestamp, KeyValueDurability durability,
            [EnumeratorCancellation] CancellationToken ct, string coordinatorKey = "", TransactionOperationId operationId = default,
            KeyValueScanObservationSink? observations = null, KeyValueReadMode readMode = KeyValueReadMode.Default)
        {
            Interlocked.Increment(ref Scans);

            await foreach ((string Key, ReadOnlyKeyValueEntry Entry) row in base.LocateAndScanRange(
                txId, prefix, startKey, startInclusive, endKey, endInclusive, pageSize, readTimestamp, durability, ct,
                coordinatorKey, operationId, observations, readMode))
                yield return row;

            if (Interlocked.Exchange(ref AfterScan, null) is { } step)
                await step();
        }

        public override async Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken)
        {
            TransactionCommitAnswer answer = await base.LocateAndCommitTransaction(handle, cancellationToken);

            if (Interlocked.Exchange(ref AfterCommit, null) is { } step)
                await step();

            return answer;
        }

        public override Task<(KeyValueResponseType, string, KeyValueDurability, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireExclusiveLock(
            HLCTimestamp transactionId, string key, int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken,
            string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            if (FailLockOn is { } failing && key.EndsWith(failing, StringComparison.Ordinal))
                throw new InvalidOperationException($"injected lock failure on '{key}'");

            return base.LocateAndTryAcquireExclusiveLock(transactionId, key, expiresMs, durability, cancellationToken, coordinatorKey, operationId);
        }
    }

    private CamusDBOptions NoLease => Options with { RegistryGenerationLeaseMs = 0 };

    private Task<DatabaseRegistry> GatedNodeAsync(RegistryGate gate, CamusDBOptions? options = null) =>
        DatabaseRegistry.OpenForTestingAsync(TestNode!, gate, options ?? Options, isClusterMode: true);

    [Test]
    public async Task EachRegistryChange_PublishesTheGenerationThatKvHolds()
    {
        await using DatabaseRegistry a = await DatabaseRegistry.OpenAsync(TestNode!, Options, isClusterMode: true);

        async Task AssertCurrent(string change)
        {
            long stored = await a.ReadGenerationForTestingAsync();
            Assert.Greater(stored, 0, change);
            Assert.AreEqual(stored, a.LoadedGenerationForTesting, $"{change}: the node marks its cache current at the generation in KV");
        }

        string old = NewName(), renamed = NewName(), retracted = NewName();
        string id = await a.AllocateIdAsync();

        await a.RegisterAsync(old, id);
        await AssertCurrent("register");

        await a.RenameAsync(old, renamed, Alias(deadlineHours: 1));
        await AssertCurrent("rename with alias");

        await a.SetCommentAsync(renamed, "note");
        await AssertCurrent("comment");

        await a.DropAliasAsync(renamed, old);
        await AssertCurrent("drop alias");

        string retractedId = await a.AllocateIdAsync();
        await a.RegisterAsync(retracted, retractedId);
        await a.RetractRegistrationAsync(retracted, retractedId);
        await AssertCurrent("retract");

        await a.UnregisterAsync(renamed, id);
        await AssertCurrent("unregister");
    }

    [Test]
    public async Task AnUnregisterById_AfterTheNameWentToAnotherDatabase_IsRefused_AndRemovesNothing()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string old = NewName(), renamed = NewName();
            string first = await a.AllocateIdAsync();
            await a.RegisterAsync(old, first);
            Assert.AreEqual(first, await b.TryResolveIdAsync(old), "B caches the old name");

            await a.RenameAsync(old, renamed);
            string second = await a.AllocateIdAsync();
            await a.RegisterAsync(old, second);

            CamusDBException? e = Assert.ThrowsAsync<CamusDBException>(async () => await b.UnregisterAsync(old, first));
            Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, e!.Code);

            Assert.AreEqual(second, await a.TryResolveIdAsync(old), "the database that took the name stays");
            Assert.AreEqual(first, await a.TryResolveIdAsync(renamed), "the renamed database stays");
        }
        finally
        {
            await Dispose(a, b);
        }
    }

    [Test]
    public async Task AnUnregister_OnANodeThatNeverCachedTheName_RemovesTheEntry()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string name = NewName();
            string id = await a.AllocateIdAsync();
            await a.RegisterAsync(name, id);
            Assert.IsNull(b.Get(name), "B opened before the registration and has not cached the name");

            await b.UnregisterAsync(name, id);

            Assert.IsNull(await a.TryResolveEntryAsync(name), "the removal reads KV, not the cache of the node");
            Assert.IsNull(await b.TryResolveEntryAsync(name));
        }
        finally
        {
            await Dispose(a, b);
        }
    }

    [Test]
    public async Task AnAliasGivenToAnotherDatabase_DuringAnUnregister_Stays()
    {
        RegistryGate gate = new(TestNode!.Kahuna);
        await using DatabaseRegistry a = await GatedNodeAsync(gate, NoLease);
        await using DatabaseRegistry b = await DatabaseRegistry.OpenAsync(TestNode!, NoLease, isClusterMode: true);

        string old = NewName(), renamed = NewName(), other = NewName();
        string first = await a.AllocateIdAsync();
        await a.RegisterAsync(old, first);
        await a.RenameAsync(old, renamed, Alias());

        string second = await b.AllocateIdAsync();
        bool ran = false;

        // The unregister lists the aliases of the first database. Before it removes them, another node removes the
        // alias, registers its name for a second database, and keeps it again as an alias of that database.
        gate.AfterScan = async () =>
        {
            ran = true;
            await b.DropAliasAsync(renamed, old);
            await b.RegisterAsync(old, second);
            await b.RenameAsync(old, other, Alias());
        };

        await a.UnregisterAsync(renamed, first);

        Assert.IsTrue(ran, "the other node ran inside the unregister");
        Assert.AreEqual(second, (await b.TryGetAliasAsync(old))?.DatabaseId, "the alias of the second database stays");
        Assert.AreEqual(second, await b.TryResolveIdAsync(old));
        Assert.IsNull(await b.TryResolveEntryAsync(renamed), "the first database is removed");
    }

    [Test]
    public async Task AnAliasRemovedOnAnotherNode_RightAfterTheRenameCommits_DoesNotResolveOnTheRenamer()
    {
        RegistryGate gate = new(TestNode!.Kahuna);
        await using DatabaseRegistry a = await GatedNodeAsync(gate);
        await using DatabaseRegistry b = await DatabaseRegistry.OpenAsync(TestNode!, Options, isClusterMode: true);

        string old = NewName(), renamed = NewName();
        string id = await a.AllocateIdAsync();
        await a.RegisterAsync(old, id);

        bool ran = false;
        gate.AfterCommit = async () =>
        {
            ran = true;
            await b.DropAliasAsync(renamed, old);
        };

        await a.RenameAsync(old, renamed, Alias());

        Assert.IsTrue(ran, "the removal ran between the commit of the rename and its return");
        Assert.IsNull(await b.TryGetAliasAsync(old));
        Assert.IsNull(await a.TryResolveIdAsync(old), "the renamer must not keep the removed alias in its cache");
        Assert.AreEqual(id, await a.TryResolveIdAsync(renamed));
    }

    [Test]
    public async Task AFailedGenerationWrite_FailsTheChange_AndNoNodeKeepsAStaleView()
    {
        RegistryGate gate = new(TestNode!.Kahuna);
        await using DatabaseRegistry a = await GatedNodeAsync(gate);
        await using DatabaseRegistry b = await DatabaseRegistry.OpenAsync(TestNode!, Options, isClusterMode: true);

        string old = NewName(), renamed = NewName();
        string id = await a.AllocateIdAsync();
        await a.RegisterAsync(old, id);
        await a.RenameAsync(old, renamed, Alias());
        Assert.AreEqual(id, await b.TryResolveIdAsync(old), "B caches the alias");

        // The generation moves in the transaction of the change, so a failure to write it fails the change.
        gate.BeforeGenerationWrite = () => throw new InvalidOperationException("generation unavailable");
        Assert.ThrowsAsync<InvalidOperationException>(async () => await a.DropAliasAsync(renamed, old));

        Assert.IsNotNull(await b.TryGetAliasAsync(old), "the failed change left the alias in KV");
        Assert.AreEqual(id, await a.TryResolveIdAsync(old));
        Assert.AreEqual(id, await b.TryResolveIdAsync(old));

        await a.DropAliasAsync(renamed, old);

        Assert.IsNull(await b.TryResolveIdAsync(old), "a committed removal reaches the cache of the other node");
        Assert.IsNull(await a.TryResolveIdAsync(old));
    }

    [Test]
    public async Task AWarmOldName_ThenAChangeOnThisNode_StillStopsResolvingTheRemovedAlias()
    {
        (DatabaseRegistry a, DatabaseRegistry b) = await TwoNodesAsync();
        try
        {
            string old = NewName(), renamed = NewName(), other = NewName();
            string id = await a.AllocateIdAsync();
            await a.RegisterAsync(old, id);
            Assert.AreEqual(id, await b.TryResolveIdAsync(old), "B caches the old name");

            await a.RenameAsync(old, renamed, Alias());
            await a.DropAliasAsync(renamed, old);

            // A change of B comes after changes of A that B has not seen. It must not mark the cache of B current.
            await b.RegisterAsync(other, await b.AllocateIdAsync());

            Assert.IsNull(await b.TryResolveIdAsync(old), "the old name and its removed alias must not resolve");
            Assert.AreEqual(id, await b.TryResolveIdAsync(renamed));
        }
        finally
        {
            await Dispose(a, b);
        }
    }

    [Test]
    public async Task AChangeDuringTheLoadOfTheRegistry_IsSeenAtTheFirstLookup()
    {
        await using DatabaseRegistry a = await DatabaseRegistry.OpenAsync(TestNode!, Options, isClusterMode: true);

        string old = NewName(), renamed = NewName();
        string id = await a.AllocateIdAsync();
        await a.RegisterAsync(old, id);

        RegistryGate gate = new(TestNode!.Kahuna);
        bool ran = false;
        gate.AfterScan = async () =>
        {
            ran = true;
            await a.RenameAsync(old, renamed);
        };

        await using DatabaseRegistry b = await GatedNodeAsync(gate);

        Assert.IsTrue(ran, "the rename committed after the load scan");
        Assert.IsNull(await b.TryResolveEntryAsync(old), "a name that the load cached before a rename must not resolve");
        Assert.AreEqual(id, await b.TryResolveIdAsync(renamed));
    }

    [Test]
    public async Task ARenameBack_OnANodeWithAStaleCache_Succeeds()
    {
        await using DatabaseRegistry a = await DatabaseRegistry.OpenAsync(TestNode!, NoLease, isClusterMode: true);

        string old = NewName(), renamed = NewName();
        string id = await a.AllocateIdAsync();
        await a.RegisterAsync(old, id);

        await using DatabaseRegistry b = await DatabaseRegistry.OpenAsync(TestNode!, NoLease, isClusterMode: true);
        Assert.IsNotNull(b.Get(old), "B loaded the old name");

        await a.RenameAsync(old, renamed, Alias());
        Assert.AreEqual(id, await b.TryResolveIdAsync(renamed));

        // The cache of B still has the old name. The rename back reads KV and is allowed.
        await b.RenameAsync(renamed, old);

        DatabaseRegistryEntry? back = await a.TryResolveEntryAsync(old);
        Assert.AreEqual(id, back!.Id);
        Assert.AreEqual(old, back.Name, "the old name is the name again");
        Assert.IsNull(await a.TryGetAliasAsync(old), "the rename back removed the alias");
        Assert.IsNull(await a.TryResolveEntryAsync(renamed));
    }

    [Test]
    public async Task ARenameToAnAliasOfTheSameDatabase_AtTheLimit_IsAllowed()
    {
        await using DatabaseRegistry a = await DatabaseRegistry.OpenAsync(TestNode!, NoLease, isClusterMode: true);

        string[] names = new string[DatabaseRegistry.MaxAliasesPerDatabase + 1];
        for (int i = 0; i < names.Length; i++)
            names[i] = NewName();

        string id = await a.AllocateIdAsync();
        await a.RegisterAsync(names[0], id);
        for (int i = 0; i < DatabaseRegistry.MaxAliasesPerDatabase; i++)
            await a.RenameAsync(names[i], names[i + 1], Alias());

        Assert.AreEqual(DatabaseRegistry.MaxAliasesPerDatabase, (await a.ListAliasesAsync()).Count);

        // The rename removes the alias it takes and keeps one: the count does not change.
        await a.RenameAsync(names[^1], names[0], Alias());

        IReadOnlyList<DatabaseAliasRecord> aliases = await a.ListAliasesAsync();
        Assert.AreEqual(DatabaseRegistry.MaxAliasesPerDatabase, aliases.Count);
        Assert.IsTrue(aliases.Any(alias => alias.Alias == names[^1]), "the last name is an alias now");
        Assert.AreEqual(names[0], (await a.TryResolveEntryAsync(names[0]))!.Name);
    }

    [Test]
    public async Task ARoundTripRenameDuringARename_CannotPassTheAliasLimit()
    {
        RegistryGate gate = new(TestNode!.Kahuna);
        await using DatabaseRegistry a = await GatedNodeAsync(gate, NoLease);
        await using DatabaseRegistry b = await DatabaseRegistry.OpenAsync(TestNode!, NoLease, isClusterMode: true);

        int last = DatabaseRegistry.MaxAliasesPerDatabase - 1;
        string[] names = new string[last + 2];
        for (int i = 0; i < names.Length; i++)
            names[i] = NewName();
        string temporary = NewName();

        string id = await a.AllocateIdAsync();
        await a.RegisterAsync(names[0], id);
        for (int i = 0; i < last; i++)
            await a.RenameAsync(names[i], names[i + 1], Alias());

        // The rename of A counts the aliases. Another node then renames the database away and back with an alias,
        // which would add one more alias after the count.
        Task? roundTrip = null;
        gate.AfterScan = async () =>
        {
            roundTrip = Task.Run(async () =>
            {
                await b.RenameAsync(names[last], temporary);
                await b.RenameAsync(temporary, names[last], Alias());
            });
            await Task.Delay(200);
        };

        await a.RenameAsync(names[last], names[last + 1], Alias());

        Assert.IsNotNull(roundTrip, "the other node started inside the rename");
        Assert.ThrowsAsync<CamusDBException>(async () => await roundTrip!, "the round trip waits for the lock of the name and then finds it gone");
        Assert.AreEqual(DatabaseRegistry.MaxAliasesPerDatabase, (await a.ListAliasesAsync()).Count);
    }

    [Test]
    public async Task RepeatedLookupsThroughAnAlias_AfterTheNameWentToAnotherDatabase_ScanTheRegistryOnce()
    {
        await using DatabaseRegistry a = await DatabaseRegistry.OpenAsync(TestNode!, NoLease, isClusterMode: true);

        string old = NewName(), renamed = NewName(), latest = NewName();
        string id = await a.AllocateIdAsync();
        await a.RegisterAsync(old, id);
        await a.RenameAsync(old, renamed, Alias());

        RegistryGate gate = new(TestNode!.Kahuna);
        await using DatabaseRegistry b = await GatedNodeAsync(gate, NoLease);
        Assert.AreEqual(renamed, (await b.TryResolveEntryAsync(old))!.Name);

        // The name that B caches for the database goes to another database.
        await a.RenameAsync(renamed, latest);
        await a.RegisterAsync(renamed, await a.AllocateIdAsync());
        Assert.AreEqual(latest, (await b.TryResolveEntryAsync(old))!.Name);

        gate.Scans = 0;
        for (int i = 0; i < 10; i++)
            Assert.AreEqual(latest, (await b.TryResolveEntryAsync(old))!.Name);

        Assert.AreEqual(0, gate.Scans, "a lookup after the first resolves the current name from the cache and one point read");
    }

    [Test]
    public async Task AnExpiryPass_ChecksLeadershipAfterItTakesTheRegistryLock()
    {
        RegistryGate gate = new(TestNode!.Kahuna);
        await using DatabaseRegistry a = await GatedNodeAsync(gate);

        string old = NewName(), renamed = NewName();
        string id = await a.AllocateIdAsync();
        await a.RegisterAsync(old, id);
        await a.RenameAsync(old, renamed, Alias(deadlineHours: 1));

        // A comment write holds the registry lock of A until the test lets it go.
        TaskCompletionSource entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        gate.BeforeGenerationWrite = async () =>
        {
            entered.SetResult();
            await release.Task;
        };
        Task comment = a.SetCommentAsync(renamed, "held");
        await entered.Task;

        bool leader = true;
        int scansBefore = gate.Scans;
        HLCTimestamp later = new(0, DateTimeOffset.UtcNow.AddHours(2).ToUnixTimeMilliseconds(), 0);
        Task<int> pass = a.RemoveExpiredAliasesAsync(later, _ => Task.FromResult(leader), default);

        for (int i = 0; i < 200 && Volatile.Read(ref gate.Scans) == scansBefore; i++)
            await Task.Delay(10);
        await Task.Delay(100);

        // Leadership moves while the pass waits for the lock.
        leader = false;
        release.SetResult();
        await comment;

        Assert.AreEqual(0, await pass, "a pass that lost leadership while it waited removes nothing");
        Assert.IsNotNull(await a.TryGetAliasAsync(old));
    }

    [Test]
    public async Task AFailedAliasRemoval_IsReported_AndThePassRemovesTheOthers()
    {
        RegistryGate gate = new(TestNode!.Kahuna);
        await using DatabaseRegistry a = await GatedNodeAsync(gate);

        string first = NewName(), second = NewName(), current = NewName();
        string id = await a.AllocateIdAsync();
        await a.RegisterAsync(first, id);
        await a.RenameAsync(first, second, Alias(deadlineHours: 1));
        await a.RenameAsync(second, current, Alias(deadlineHours: 1));

        HLCTimestamp later = new(0, DateTimeOffset.UtcNow.AddHours(2).ToUnixTimeMilliseconds(), 0);
        List<string> failed = [];
        gate.FailLockOn = "/alias:" + first;

        Assert.AreEqual(1, await a.RemoveExpiredAliasesAsync(later, Leader, default, (alias, _) => failed.Add(alias.Alias)));

        CollectionAssert.AreEqual(new[] { first }, failed, "the failure is reported with its alias");
        Assert.IsNotNull(await a.TryGetAliasAsync(first), "the failed alias stays for the next pass");
        Assert.IsNull(await a.TryGetAliasAsync(second), "the failure did not stop the pass");

        gate.FailLockOn = null;
        Assert.AreEqual(1, await a.RemoveExpiredAliasesAsync(later, Leader, default));
        Assert.IsNull(await a.TryGetAliasAsync(first));
    }
}
