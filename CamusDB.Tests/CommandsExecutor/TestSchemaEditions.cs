/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

using NUnit.Framework;

using CamusDB.App.Controllers;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The lifecycle of a schema edition through SQL: the block that creates it inside an explicit transaction,
/// its publish at the commit, the rules while it is active, and its completion and rollback. The scenarios run
/// on a standalone engine and on a cluster-mode engine.
/// </summary>
[NonParallelizable]
internal abstract partial class SchemaEditionScenarios : SharedNodeBaseTest
{
    protected abstract bool ClusterMode { get; }

    // These scenarios complete editions right after they use the previous edition. The guard on that
    // (EditionRecentUseMs) has its own tests, which build an engine with it on.
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { TransactionalDdlEnabled = true, CoordinatorJobSweepIntervalMs = 0, EditionRecentUseMs = 0 };

    /// <summary>
    /// Test-only: a query result cache for the next engine that the test creates. The host gives each engine one; these
    /// scenarios run without one, and a test of a cached result sets it before it creates its engine.
    /// </summary>
    private CamusDB.Core.Cache.QueryResultCache? nextEngineResultCache;

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        CommandValidator validator = new(options);
        CatalogsManager catalogsManager = new(logger);
        CamusDB.Core.Cache.QueryResultCache? cache = nextEngineResultCache;
        nextEngineResultCache = null;
        return new(validator, catalogsManager, logger, options,
            sharedNode: SharedNode, registry: sharedRegistry!, isClusterMode: ClusterMode, cache: cache);
    }

    private async Task<(string Db, DatabaseDescriptor Database, CommandExecutor Executor)> CreateSeededAsync()
    {
        CommandExecutor executor = CreateCommandExecutor(Options);
        string db = "ed" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, executor);

        await Ddl(executor, database, "CREATE TABLE orders (id int64 PRIMARY KEY, total int64 NULL)");
        await Ddl(executor, database, "CREATE TABLE notes (id int64 PRIMARY KEY, body string NULL)");
        await Write(executor, database, "INSERT INTO orders (id, total) VALUES (1, 10)");

        return (db, database, executor);
    }

    private static async Task<ExecuteDDLSQLResult> Ddl(CommandExecutor executor, DatabaseDescriptor database, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            ExecuteDDLSQLResult result = await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, sql, null));
            await database.Transactions.CommitAsync(tx);
            return result;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task Write(CommandExecutor executor, DatabaseDescriptor database, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, database.Name, sql, null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<Dictionary<string, ColumnValue>>> Query(CommandExecutor executor, DatabaseDescriptor database, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, database.Name, sql, null));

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

    /// <summary>Runs <paramref name="statements"/> as an edition block in one explicit transaction and commits it.</summary>
    private static async Task Block(CommandExecutor executor, DatabaseDescriptor database, string edition, params string[] statements)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, $"BEGIN EDITION '{edition}'", null));

            foreach (string sql in statements)
                await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, sql, null));

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>Runs a query with the database name <paramref name="name"/>, which can name an edition.</summary>
    private static async Task<List<Dictionary<string, ColumnValue>>> QueryAs(CommandExecutor executor, DatabaseDescriptor database, string name, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, name, sql, null));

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

    private static async Task WriteAs(CommandExecutor executor, DatabaseDescriptor database, string name, string sql)
    {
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

    private static Task<ExecuteDDLSQLResult> Lifecycle(CommandExecutor executor, DatabaseDescriptor database, string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, database.Name, sql, null));

    private static async Task<Dictionary<string, Dictionary<string, ColumnValue>>> Editions(CommandExecutor executor, DatabaseDescriptor database) =>
        (await Query(executor, database, "SHOW EDITIONS")).ToDictionary(row => row["name"].StrValue!, StringComparer.Ordinal);

    /// <summary>The tables that <c>SHOW TABLES</c> lists, for <paramref name="edition"/> or for a request with no edition.</summary>
    private static async Task<List<string>> Tables(CommandExecutor executor, DatabaseDescriptor database, string? edition = null) =>
        (await QueryAs(executor, database, edition is null ? database.Name : database.Name + "@" + edition, "SHOW TABLES"))
            .Select(row => row["tables"].StrValue!).OrderBy(n => n, StringComparer.Ordinal).ToList();

    private static async Task<CamusDBException> Refused(Func<Task> statement)
    {
        try
        {
            await statement();
        }
        catch (CamusDBException ex)
        {
            return ex;
        }

        Assert.Fail("the statement must be refused");
        throw new InvalidOperationException("unreachable");
    }

    [Test]
    public async Task EachEdition_ReadsItsOwnNames()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO purchases",
            "ALTER TABLE purchases RENAME COLUMN total TO amount",
            "DROP TABLE notes",
            "CREATE TABLE ledger (id int64 PRIMARY KEY)");

        // The previous edition: previous names only.
        Assert.AreEqual(10, (await QueryAs(executor, database, db + "@base", "SELECT id, total FROM orders")).Single()["total"].LongValue);
        Assert.That((await QueryAs(executor, database, db + "@base", "SELECT * FROM orders")).Single().Keys, Is.EquivalentTo(new[] { "id", "total" }));
        Assert.IsEmpty(await QueryAs(executor, database, db + "@base", "SELECT * FROM notes"));
        Assert.That((await QueryAs(executor, database, db + "@base", "SHOW TABLES")).Select(r => r["tables"].StrValue).OrderBy(n => n),
            Is.EqualTo(new[] { "notes", "orders" }));
        CamusDBException e = await Refused(() => QueryAs(executor, database, db + "@base", "SELECT * FROM ledger"));
        Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, e.Code);
        e = await Refused(() => QueryAs(executor, database, db + "@base", "SELECT amount FROM orders"));
        Assert.AreEqual(CamusDBErrorCodes.UnknownColumn, e.Code);

        // The new edition: new names only.
        Assert.AreEqual(10, (await QueryAs(executor, database, db + "@v1", "SELECT id, amount FROM purchases")).Single()["amount"].LongValue);
        Assert.That((await QueryAs(executor, database, db + "@v1", "SELECT * FROM purchases")).Single().Keys, Is.EquivalentTo(new[] { "id", "amount" }));
        Assert.That((await QueryAs(executor, database, db + "@v1", "SHOW TABLES")).Select(r => r["tables"].StrValue).OrderBy(n => n),
            Is.EqualTo(new[] { "ledger", "purchases" }));
        e = await Refused(() => QueryAs(executor, database, db + "@v1", "SELECT * FROM orders"));
        Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, e.Code);
        e = await Refused(() => QueryAs(executor, database, db + "@v1", "SELECT * FROM notes"));
        Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, e.Code);

        // No edition: the previous edition first, the new edition on a miss.
        Assert.AreEqual(10, (await QueryAs(executor, database, db, "SELECT total FROM orders")).Single()["total"].LongValue);
        Assert.AreEqual(10, (await QueryAs(executor, database, db, "SELECT amount FROM purchases")).Single()["amount"].LongValue);
        Assert.IsEmpty(await QueryAs(executor, database, db, "SELECT * FROM ledger"));
        Assert.IsEmpty(await QueryAs(executor, database, db, "SELECT * FROM notes"));
    }

    [Test]
    public async Task WritesOfOneEdition_AreReadInTheOther()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;
        await Ddl(executor, database, "ALTER TABLE orders ADD INDEX total_idx (total)");

        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO purchases",
            "ALTER TABLE purchases RENAME COLUMN total TO amount");

        await WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 20)");
        Assert.AreEqual(20, (await QueryAs(executor, database, db + "@v1", "SELECT amount FROM purchases WHERE id = 2")).Single()["amount"].LongValue);

        // The index entry that the previous edition wrote is found through the new column name.
        Assert.AreEqual(2, (await QueryAs(executor, database, db + "@v1", "SELECT id FROM purchases WHERE amount = 20")).Single()["id"].LongValue);
        Assert.AreEqual(2, (await QueryAs(executor, database, db + "@base", "SELECT id FROM orders WHERE total = 20")).Single()["id"].LongValue);

        await WriteAs(executor, database, db + "@v1", "UPDATE purchases SET amount = 25 WHERE id = 2");
        Assert.AreEqual(25, (await QueryAs(executor, database, db + "@base", "SELECT total FROM orders WHERE id = 2")).Single()["total"].LongValue);
        Assert.IsEmpty(await QueryAs(executor, database, db + "@base", "SELECT id FROM orders WHERE total = 20"));
        Assert.AreEqual(2, (await QueryAs(executor, database, db + "@base", "SELECT id FROM orders WHERE total = 25")).Single()["id"].LongValue);

        await WriteAs(executor, database, db, "DELETE FROM orders WHERE id = 1");
        Assert.That((await QueryAs(executor, database, db + "@v1", "SELECT id FROM purchases")).Select(r => r["id"].LongValue), Is.EqualTo(new[] { 2L }));
    }

    [Test]
    public async Task SameSqlText_InTwoEditions_GivesTheResultOfEachEdition()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;
        await Write(executor, database, "INSERT INTO notes (id, body) VALUES (1, 'x')");

        await Block(executor, database, "v1", "ALTER TABLE notes RENAME COLUMN body TO content");

        for (int i = 0; i < 3; i++)
        {
            Assert.That((await QueryAs(executor, database, db + "@base", "SELECT * FROM notes WHERE id = 1")).Single().Keys, Is.EquivalentTo(new[] { "id", "body" }));
            Assert.That((await QueryAs(executor, database, db + "@v1", "SELECT * FROM notes WHERE id = 1")).Single().Keys, Is.EquivalentTo(new[] { "id", "content" }));
            Assert.That((await QueryAs(executor, database, db, "SELECT * FROM notes WHERE id = 1")).Single().Keys, Is.EquivalentTo(new[] { "id", "body" }));
        }

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        // After the completion, a request with no edition reads the new names.
        Assert.That((await QueryAs(executor, database, db, "SELECT * FROM notes WHERE id = 1")).Single().Keys, Is.EquivalentTo(new[] { "id", "content" }));
        Assert.That((await QueryAs(executor, database, db + "@v1", "SELECT * FROM notes WHERE id = 1")).Single().Keys, Is.EquivalentTo(new[] { "id", "content" }));
    }

    [Test]
    public async Task ClosedOrUnknownEdition_IsRefused()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        CamusDBException e = await Refused(() => QueryAs(executor, database, db + "@nope", "SELECT * FROM orders"));
        Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, e.Code);

        // With no migration, the current edition is the shared schema.
        Assert.AreEqual(1, (await QueryAs(executor, database, db + "@base", "SELECT * FROM orders")).Count);

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        e = await Refused(() => QueryAs(executor, database, db + "@base", "SELECT * FROM orders"));
        Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, e.Code);
        Assert.That(e.Message, Does.Contain("Retired").And.Contain("'v1'"));

        await Block(executor, database, "v2", "ALTER TABLE purchases RENAME TO sales");
        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v2'");

        e = await Refused(() => QueryAs(executor, database, db + "@v2", "SELECT * FROM sales"));
        Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, e.Code);
        Assert.That(e.Message, Does.Contain("RolledBack"));

        Assert.AreEqual(1, (await QueryAs(executor, database, db, "SELECT * FROM purchases")).Count);
    }

    [Test]
    public async Task Transaction_KeepsTheEditionOfItsFirstStatement()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        // A statement for another edition fails, and with it the transaction, as any failed statement does.
        KvTransaction mixed = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(mixed, db + "@base", "SELECT * FROM orders", null));
            await foreach (QueryResultRow _ in cursor) { }

            CamusDBException e = await Refused(() =>
                executor.ExecuteSQLQuery(new ExecuteSQLTicket(mixed, db + "@v1", "SELECT * FROM purchases", null)));
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, e.Code);
            Assert.That(e.Message, Does.Contain("needs its own transaction"));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(mixed);
        }

        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db + "@base", "SELECT * FROM orders", null));
            await foreach (QueryResultRow _ in cursor) { }

            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db + "@base", "INSERT INTO orders (id, total) VALUES (3, 30)", null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(30, (await QueryAs(executor, database, db + "@v1", "SELECT total FROM purchases WHERE id = 3")).Single()["total"].LongValue);
    }

    /// <summary>
    /// A transaction with no edition that started while the migration was active reads the previous edition.
    /// After the completion that edition is retired, so the next statement of the transaction is refused with
    /// <see cref="CamusDBErrorCodes.EditionNotSelectable"/>; it does not switch to the new names halfway.
    /// </summary>
    [Test]
    public async Task OpenTransaction_OfThePreviousEdition_IsRefusedAfterTheCompletion()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, "SELECT * FROM orders", null));
            await foreach (QueryResultRow _ in cursor) { }

            await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

            CamusDBException e = await Refused(() =>
                executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, "SELECT * FROM orders", null)));
            Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, e.Code);
            Assert.That(e.Message, Does.Contain("Retired"));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(1, (await Query(executor, database, "SELECT id FROM purchases WHERE id = 1")).Count);
    }

    /// <summary>
    /// A read-write transaction reads through the name a migration then renames, and commits after the edition
    /// block published. Its schema pin checks the table by id, so the rename does not refuse the commit.
    /// </summary>
    [Test]
    public async Task OpenTransaction_ThatReadThroughTheOldName_CommitsAfterTheMigrationStarts()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        KvTransaction reader = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, db, "SELECT * FROM orders WHERE id = 1", null));
            await foreach (QueryResultRow _ in cursor) { }

            await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases").WaitAsync(TimeSpan.FromSeconds(60));

            await database.Transactions.CommitAsync(reader);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }
    }

    /// <summary>
    /// A transaction writes through the name a migration then renames, and reaches its commit after the edition
    /// block published. The publish of a change set fences the writers of every table that it changes, an
    /// edition block too, so the commit is refused with the retryable <see cref="CamusDBErrorCodes.TransactionConflict"/>
    /// and nothing of it lands. A retry in the previous edition commits.
    /// </summary>
    [Test]
    public async Task OpenWriter_ThroughTheOldName_IsRefusedWithARetryableConflict_AndItsRetryCommits()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        KvTransaction writer = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, db, "INSERT INTO orders (id, total) VALUES (7, 70)", null));

            await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases").WaitAsync(TimeSpan.FromSeconds(60));

            CamusDBException e = await Refused(() => database.Transactions.CommitAsync(writer));
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, e.Code);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(writer);
        }

        Assert.IsEmpty(await QueryAs(executor, database, db + "@v1", "SELECT total FROM purchases WHERE id = 7"));

        await WriteAs(executor, database, db, "INSERT INTO orders (id, total) VALUES (7, 70)");
        Assert.AreEqual(70, (await QueryAs(executor, database, db + "@v1", "SELECT total FROM purchases WHERE id = 7")).Single()["total"].LongValue);
    }

    [Test]
    public async Task BeginEdition_OutsideAnExplicitTransaction_IsRefused()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        CamusDBException e = await Refused(() => Ddl(executor, database, "BEGIN EDITION 'v1'"));

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, e.Code);
        Assert.IsNull(database.SharedSchema.Editions);
    }

    [Test]
    public async Task EditionBlock_PublishesAtTheCommit_AndTheEditionIsActive()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string ordersId = database.SharedSchema.Tables["orders"].Id!;
        string totalId = database.SharedSchema.Tables["orders"].Columns!.Single(c => c.Name == "total").Id!;

        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO purchases",
            "ALTER TABLE purchases RENAME COLUMN total TO amount",
            "CREATE TABLE ledger (id int64 PRIMARY KEY)");

        Dictionary<string, Dictionary<string, ColumnValue>> editions = await Editions(executor, database);
        Assert.AreEqual(2, editions.Count);
        Assert.AreEqual("Current", editions["base"]["state"].StrValue);
        Assert.IsTrue(editions["base"]["is_default"].BoolValue);
        Assert.AreEqual("Active", editions["v1"]["state"].StrValue);
        Assert.AreEqual("base", editions["v1"]["parent"].StrValue);
        Assert.IsFalse(editions["v1"]["is_default"].BoolValue);

        Assert.That(await Tables(executor, database, "v1"), Is.EqualTo(new[] { "ledger", "notes", "purchases" }));
        Assert.That(await Tables(executor, database, "base"), Is.EqualTo(new[] { "notes", "orders" }));
        Assert.That(await Tables(executor, database), Is.EqualTo(new[] { "ledger", "notes", "orders", "purchases" }));

        EditionMigration migration = database.SharedSchema.Editions!.Migration!;
        Assert.IsFalse(migration.Recording);
        Assert.AreEqual(ordersId, migration.RenamedRelations.Single().Id);
        Assert.AreEqual("orders", migration.RenamedRelations.Single().PreviousName);
        Assert.AreEqual(totalId, migration.RenamedColumns.Single().ColumnId);
        Assert.AreEqual("total", migration.RenamedColumns.Single().PreviousName);
        Assert.That(migration.IntroducedIds, Is.EqualTo(new[] { database.SharedSchema.Tables["ledger"].Id }));
    }

    [Test]
    public async Task EditionBlock_WithNoSchemaChange_IsRefusedAtTheCommit()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        CamusDBException e = await Refused(() => Block(executor, database, "v1"));

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, e.Code);
        Assert.That((await Editions(executor, database)).Keys, Is.EqualTo(new[] { "base" }));
    }

    [Test]
    public async Task EditionBlock_RolledBack_PublishesNothing()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, "BEGIN EDITION 'v1'", null));
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, "ALTER TABLE orders RENAME TO purchases", null));
        await database.Transactions.RollbackAsync(tx);

        Assert.That((await Editions(executor, database)).Keys, Is.EqualTo(new[] { "base" }));
        Assert.That(await Tables(executor, database), Is.EqualTo(new[] { "notes", "orders" }));

        // The name stays free: nothing of the block was published.
        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");
        Assert.AreEqual("Active", (await Editions(executor, database))["v1"]["state"].StrValue);
    }

    [Test]
    public async Task SecondEdition_WhileOneIsActive_IsRefused()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        CamusDBException e = await Refused(() => Block(executor, database, "v2", "ALTER TABLE notes RENAME TO memos"));

        Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, e.Code);
        Assert.That(await Tables(executor, database, "v1"), Is.EqualTo(new[] { "notes", "purchases" }));
    }

    [Test]
    public async Task EditionName_IsNotUsedAgain()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");
        await Lifecycle(executor, database, $"ALTER DATABASE {database.Name} COMPLETE EDITION 'v1'");

        CamusDBException e = await Refused(() => Block(executor, database, "V1", "ALTER TABLE notes RENAME TO memos"));
        Assert.AreEqual(CamusDBErrorCodes.EditionAlreadyExists, e.Code);

        e = await Refused(() => Block(executor, database, "base", "ALTER TABLE notes RENAME TO memos"));
        Assert.AreEqual(CamusDBErrorCodes.EditionAlreadyExists, e.Code);
    }

    [Test]
    public async Task BlockRefusesAChangeOfARelationBothEditionsSee_AndAcceptsOneOfARelationItCreated()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        CamusDBException e = await Refused(() => Block(executor, database, "v1", "CREATE INDEX orders_total ON orders (total)"));
        Assert.AreEqual(CamusDBErrorCodes.StatementNotAllowedInTransaction, e.Code);

        await Block(executor, database, "v1",
            "CREATE TABLE ledger (id int64 PRIMARY KEY)",
            "ALTER TABLE ledger ADD COLUMN note string NULL");

        Assert.That(database.SharedSchema.Tables["ledger"].Columns!.Select(c => c.Name), Has.Member("note"));
    }

    /// <summary>
    /// A block changes the schema only: a row write in it is refused, also on a table that the block created.
    /// The refusal fails the statement and with it the block, as any failed statement does. A read in the
    /// block is allowed, and the block then commits.
    /// </summary>
    [Test]
    public async Task RowWritesInTheBlock_AreRefused_AndReadsAreAllowed()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        foreach (string sql in new[]
        {
            "INSERT INTO orders (id, total) VALUES (9, 90)",
            "INSERT INTO ledger (id) VALUES (1)",
            "UPDATE orders SET total = 11 WHERE id = 1",
            "DELETE FROM orders WHERE id = 1",
        })
        {
            KvTransaction refused = await database.Transactions.BeginAsync();
            refused.MarkSessionOwned();
            try
            {
                await executor.ExecuteDDLSQL(new ExecuteSQLTicket(refused, database.Name, "BEGIN EDITION 'v1'", null));
                await executor.ExecuteDDLSQL(new ExecuteSQLTicket(refused, database.Name, "CREATE TABLE ledger (id int64 PRIMARY KEY)", null));

                CamusDBException e = await Refused(() => executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(refused, database.Name, sql, null)));
                Assert.AreEqual(CamusDBErrorCodes.StatementNotAllowedInTransaction, e.Code, sql);
            }
            finally
            {
                await database.Transactions.RollbackIfNotCompletedAsync(refused);
            }
        }

        Assert.IsFalse(database.SharedSchema.Tables.ContainsKey("ledger"), "a refused block publishes nothing");

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, "BEGIN EDITION 'v1'", null));

            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, database.Name, "SELECT id FROM orders WHERE id = 1", null));
            int rows = 0;
            await foreach (QueryResultRow _ in cursor)
                rows++;
            Assert.AreEqual(1, rows);

            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, "ALTER TABLE orders RENAME TO purchases", null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.IsTrue(database.SharedSchema.Tables.ContainsKey("purchases"));
    }

    [Test]
    public async Task DropInTheBlock_HidesTheTable_AndTheCompletionDropsIt()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string notesId = database.SharedSchema.Tables["notes"].Id!;

        await Block(executor, database, "v1", "DROP TABLE notes");

        string hidden = EditionNames.RetiredName(EditionRelationKind.Table, notesId);
        Assert.IsTrue(database.SharedSchema.Tables.ContainsKey(hidden));
        Assert.That(await Tables(executor, database, "v1"), Is.EqualTo(new[] { "orders" }));
        Assert.That(await Tables(executor, database, "base"), Is.EqualTo(new[] { "notes", "orders" }));

        await Lifecycle(executor, database, $"ALTER DATABASE {database.Name} COMPLETE EDITION 'v1'");

        Assert.IsFalse(database.SharedSchema.Tables.ContainsKey(hidden));
        Dictionary<string, Dictionary<string, ColumnValue>> editions = await Editions(executor, database);
        Assert.AreEqual("Current", editions["v1"]["state"].StrValue);
        Assert.IsTrue(editions["v1"]["is_default"].BoolValue);
        Assert.AreEqual("Retired", editions["base"]["state"].StrValue);
        Assert.IsNull(database.SharedSchema.Editions!.Migration);

        // A second COMPLETE finds the edition current and does nothing.
        await Lifecycle(executor, database, $"ALTER DATABASE {database.Name} COMPLETE EDITION 'v1'");
    }

    [Test]
    public async Task DropOfARelationTheBlockCreated_IsAnOrdinaryDrop()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1",
            "CREATE TABLE ledger (id int64 PRIMARY KEY)",
            "DROP TABLE ledger",
            "ALTER TABLE notes RENAME TO memos");

        Assert.IsFalse(database.SharedSchema.Tables.Keys.Any(EditionNames.IsHidden));
        Assert.That(await Tables(executor, database, "v1"), Is.EqualTo(new[] { "memos", "orders" }));
    }

    [Test]
    public async Task Rollback_RestoresNames_AndDropsWhatTheEditionCreated()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO purchases",
            "ALTER TABLE purchases RENAME COLUMN total TO amount",
            "DROP TABLE notes",
            "CREATE TABLE ledger (id int64 PRIMARY KEY)");

        ExecuteDDLSQLResult result = await Lifecycle(executor, database, $"ALTER DATABASE {database.Name} ROLLBACK EDITION 'v1'");

        Assert.That(result.Warning, Does.Contain("ledger"));
        Assert.That(await Tables(executor, database), Is.EqualTo(new[] { "notes", "orders" }));
        Assert.That(database.SharedSchema.Tables["orders"].Columns!.Select(c => c.Name), Has.Member("total"));
        Assert.IsFalse(database.SharedSchema.Tables.Keys.Any(EditionNames.IsHidden));

        Dictionary<string, Dictionary<string, ColumnValue>> editions = await Editions(executor, database);
        Assert.AreEqual("RolledBack", editions["v1"]["state"].StrValue);
        Assert.AreEqual("Current", editions["base"]["state"].StrValue);
        Assert.IsTrue(editions["base"]["is_default"].BoolValue);

        List<Dictionary<string, ColumnValue>> rows = await Query(executor, database, "SELECT id, total FROM orders");
        Assert.AreEqual(10, rows.Single()["total"].LongValue);

        // A rolled-back edition keeps its name, and a new edition can start.
        await Block(executor, database, "v2", "ALTER TABLE notes RENAME TO memos");
        Assert.AreEqual("Active", (await Editions(executor, database))["v2"]["state"].StrValue);
    }

    [Test]
    public async Task Rollback_OfSwappedNames_GivesEachRelationItsName()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string ordersId = database.SharedSchema.Tables["orders"].Id!;
        string notesId = database.SharedSchema.Tables["notes"].Id!;

        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO swap",
            "ALTER TABLE notes RENAME TO orders",
            "ALTER TABLE swap RENAME TO notes");

        Assert.AreEqual(notesId, database.SharedSchema.Tables["orders"].Id);

        await Lifecycle(executor, database, $"ALTER DATABASE {database.Name} ROLLBACK EDITION 'v1'");

        Assert.AreEqual(ordersId, database.SharedSchema.Tables["orders"].Id);
        Assert.AreEqual(notesId, database.SharedSchema.Tables["notes"].Id);
    }

    [Test]
    public async Task WhileActive_AChangeOfAMigratedRelationIsRefused_AndOfAnotherIsAccepted()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        CamusDBException e = await Refused(() => Ddl(executor, database, "ALTER TABLE purchases ADD COLUMN note string NULL"));
        Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, e.Code);

        await Ddl(executor, database, "ALTER TABLE notes ADD COLUMN author string NULL");
        Assert.That(database.SharedSchema.Tables["notes"].Columns!.Select(c => c.Name), Has.Member("author"));
    }

    [Test]
    public async Task WhileActive_APreviousNameCannotBeTakenAgain()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        CamusDBException e = await Refused(() => Ddl(executor, database, "CREATE TABLE orders (id int64 PRIMARY KEY)"));
        Assert.AreEqual(CamusDBErrorCodes.TableAlreadyExists, e.Code);

        e = await Refused(() => Ddl(executor, database, "ALTER TABLE notes RENAME TO orders"));
        Assert.AreEqual(CamusDBErrorCodes.TableAlreadyExists, e.Code);

        await Lifecycle(executor, database, $"ALTER DATABASE {database.Name} COMPLETE EDITION 'v1'");
        await Ddl(executor, database, "CREATE TABLE orders (id int64 PRIMARY KEY)");
    }

    [Test]
    public async Task FailedCompletion_RecordsTheError_AndASecondRunFinishes()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1", "DROP TABLE notes");

        executor.EditionLifecycle.TestBeforeStep = step => step == "complete:contract"
            ? throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, "test: the contraction stops")
            : Task.CompletedTask;
        try
        {
            CamusDBException e = await Refused(() => Lifecycle(executor, database, $"ALTER DATABASE {database.Name} COMPLETE EDITION 'v1'"));
            Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, e.Code);
        }
        finally
        {
            executor.EditionLifecycle.TestBeforeStep = null;
        }

        Dictionary<string, Dictionary<string, ColumnValue>> editions = await Editions(executor, database);
        Assert.AreEqual("Completing", editions["v1"]["state"].StrValue);
        Assert.That(editions["v1"]["last_error"].StrValue, Does.Contain("the contraction stops"));
        Assert.IsTrue(editions["v1"]["is_default"].BoolValue);

        // A schema statement waits for the job to end.
        CamusDBException refused = await Refused(() => Ddl(executor, database, "CREATE TABLE ledger (id int64 PRIMARY KEY)"));
        Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, refused.Code);

        // A rollback is refused once the completion started.
        refused = await Refused(() => Lifecycle(executor, database, $"ALTER DATABASE {database.Name} ROLLBACK EDITION 'v1'"));
        Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, refused.Code);

        await Lifecycle(executor, database, $"ALTER DATABASE {database.Name} COMPLETE EDITION 'v1'");

        editions = await Editions(executor, database);
        Assert.AreEqual("Current", editions["v1"]["state"].StrValue);
        Assert.AreEqual(ColumnType.Null, editions["v1"]["last_error"].Type);
        Assert.IsFalse(database.SharedSchema.Tables.Keys.Any(EditionNames.IsHidden));
    }

    [Test]
    public async Task Deadline_IsSetAtTheBlock_AndChanged()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, "BEGIN EDITION 'v1' WITH (DEADLINE = '2 hours')", null));
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, "ALTER TABLE orders RENAME TO purchases", null));
        await database.Transactions.CommitAsync(tx);

        EditionRecord record = database.SharedSchema.Editions!.Find("v1")!;
        Assert.IsFalse(record.Deadline.IsNull());
        Assert.AreEqual(2 * 3600 * 1000, record.Deadline.L - record.CreatedAt.L, 1000);

        await Lifecycle(executor, database, $"ALTER DATABASE {database.Name} ALTER EDITION 'v1' SET (DEADLINE = '1 day')");

        EditionRecord changed = database.SharedSchema.Editions!.Find("v1")!;
        Assert.Greater(changed.Deadline.L, record.Deadline.L);
    }

    [Test]
    public async Task Editions_SurviveAReopen()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO purchases",
            "DROP TABLE notes",
            "CREATE TABLE ledger (id int64 PRIMARY KEY)");

        EditionMigration before = database.SharedSchema.Editions!.Migration!;

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        DatabaseDescriptor reopened = await executor.OpenDatabase(db);

        SchemaEditions editions = reopened.SharedSchema.Editions!;
        Assert.AreEqual(EditionState.Active, editions.Find("v1")!.State);
        Assert.AreEqual(EditionState.Current, editions.Find("base")!.State);
        Assert.That(editions.Migration!.IntroducedIds, Is.EqualTo(before.IntroducedIds));
        Assert.That(editions.Migration.RenamedRelations.Select(r => (r.Kind, r.Id, r.PreviousName)),
            Is.EqualTo(before.RenamedRelations.Select(r => (r.Kind, r.Id, r.PreviousName))));

        await Lifecycle(executor, reopened, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");
        Assert.That(await Tables(executor, reopened), Is.EqualTo(new[] { "notes", "orders" }));
    }

    /// <summary>
    /// A CHECK reads its column by name. The previous edition calls a renamed column by its previous name,
    /// so the condition must read that name too: a write through the previous edition meets the same CHECK.
    /// </summary>
    [Test]
    public async Task PreviousEditionWrite_MeetsTheCheckOfARenamedColumn()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Ddl(executor, database, "CREATE TABLE limits (id int64 PRIMARY KEY, val int64 NULL, CHECK (val > 0))");
        await Block(executor, database, "v1", "ALTER TABLE limits RENAME COLUMN val TO amount");

        await WriteAs(executor, database, db + "@base", "INSERT INTO limits (id, val) VALUES (1, 10)");
        CamusDBException e = await Refused(() => WriteAs(executor, database, db + "@base", "INSERT INTO limits (id, val) VALUES (2, -10)"));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, e.Code);

        await Refused(() => WriteAs(executor, database, db + "@base", "UPDATE limits SET val = -1 WHERE id = 1"));
        await Refused(() => WriteAs(executor, database, db + "@v1", "INSERT INTO limits (id, amount) VALUES (3, -10)"));

        // A request that names no edition reads the previous names first.
        await Refused(() => WriteAs(executor, database, db, "INSERT INTO limits (id, val) VALUES (4, -10)"));

        Assert.AreEqual(1, (await QueryAs(executor, database, db + "@v1", "SELECT amount FROM limits")).Count);
    }

    /// <summary>
    /// A table that the new edition created can reference a table that both editions see. The previous
    /// edition does not see the child table, but a delete of a referenced row through it still meets the
    /// foreign key.
    /// </summary>
    [Test]
    public async Task PreviousEditionDelete_MeetsAForeignKeyOfANewTable()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Block(executor, database, "v1", "CREATE TABLE child (id int64 PRIMARY KEY, parent_id int64 REFERENCES orders (id))");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO child (id, parent_id) VALUES (2, 1)");

        CamusDBException e = await Refused(() => WriteAs(executor, database, db + "@base", "DELETE FROM orders WHERE id = 1"));
        Assert.AreEqual(CamusDBErrorCodes.ForeignKeyRestrictDelete, e.Code);
        Assert.That(e.Message, Does.Contain("table 'child'"));

        await Refused(() => WriteAs(executor, database, db + "@base", "UPDATE orders SET id = 5 WHERE id = 1"));

        Assert.AreEqual(1, (await QueryAs(executor, database, db + "@base", "SELECT id FROM orders WHERE id = 1")).Count);
    }

    /// <summary>
    /// Tables, views and sequences share one namespace. When the new edition gives a name that the previous
    /// edition uses for a table to a view, a request that names no edition finds the table: the previous
    /// edition answers first, whatever the kind of the relation.
    /// </summary>
    [Test]
    public async Task RequestWithNoEdition_FindsThePreviousTable_WhenTheNewEditionGivesItsNameToAView()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Write(executor, database, "INSERT INTO notes (id, body) VALUES (7, 'a'), (8, 'b')");
        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO purchases",
            "CREATE VIEW orders AS SELECT id FROM notes");

        Assert.That((await QueryAs(executor, database, db, "SELECT id FROM orders")).Select(r => r["id"].LongValue), Is.EqualTo(new[] { 1L }));
        Assert.That((await QueryAs(executor, database, db + "@base", "SELECT id FROM orders")).Select(r => r["id"].LongValue), Is.EqualTo(new[] { 1L }));
        Assert.AreEqual(2, (await QueryAs(executor, database, db + "@v1", "SELECT id FROM orders")).Count);
        Assert.AreEqual(1, (await QueryAs(executor, database, db, "SELECT id FROM purchases")).Count);
        Assert.That(await Tables(executor, database), Does.Contain("orders"));
    }

    /// <summary>
    /// A rollback drops the tables the edition created. A table that another created table references
    /// is dropped after it.
    /// </summary>
    [Test]
    public async Task Rollback_DropsReferencingTablesFirst()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Block(executor, database, "v1",
            "CREATE TABLE parent (id int64 PRIMARY KEY)",
            "CREATE TABLE child (id int64 PRIMARY KEY, parent_id int64 REFERENCES parent (id))",
            "CREATE TABLE grandchild (id int64 PRIMARY KEY, child_id int64 REFERENCES child (id))");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        Assert.That(await Tables(executor, database), Is.EqualTo(new[] { "notes", "orders" }));
        Assert.IsNull(database.SharedSchema.Editions!.Migration);
    }

    /// <summary>
    /// The completion drops the tables that the block dropped. A dropped child table goes before the dropped
    /// table it references.
    /// </summary>
    [Test]
    public async Task Completion_DropsADroppedChildBeforeItsDroppedParent()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Ddl(executor, database, "CREATE TABLE parent (id int64 PRIMARY KEY)");
        await Ddl(executor, database, "CREATE TABLE child (id int64 PRIMARY KEY, parent_id int64 REFERENCES parent (id))");
        await Block(executor, database, "v1", "DROP TABLE child", "DROP TABLE parent");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        Assert.That(await Tables(executor, database), Is.EqualTo(new[] { "notes", "orders" }));
        Assert.That(database.SharedSchema.Tables.Keys, Has.None.StartsWith("#"));
    }

    /// <summary>
    /// A transaction that read data before the first migration started reads the shared catalog. When a
    /// migration starts and completes while it is open, its next statement is refused; it does not move to
    /// the names of the new edition.
    /// </summary>
    [Test]
    public async Task OpenTransaction_FromBeforeTheFirstMigration_IsRefusedAfterTheCompletion()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, "SELECT * FROM notes", null));
            await foreach (QueryResultRow _ in cursor) { }

            await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");
            await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

            CamusDBException e = await Refused(async () =>
            {
                (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> rows) =
                    await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, "SELECT * FROM purchases", null));
                await foreach (QueryResultRow _ in rows) { }
            });
            Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, e.Code);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>A view that the new edition renamed is read through the previous edition under its previous name.</summary>
    [Test]
    public async Task RenamedView_IsReadThroughThePreviousName()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Ddl(executor, database, "CREATE VIEW visible_orders AS SELECT id FROM orders");
        await Block(executor, database, "v1", "ALTER VIEW visible_orders RENAME TO renamed_orders");

        Assert.AreEqual(1, (await QueryAs(executor, database, db + "@base", "SELECT id FROM visible_orders")).Count);
        Assert.AreEqual(1, (await QueryAs(executor, database, db, "SELECT id FROM visible_orders")).Count);
        Assert.AreEqual(1, (await QueryAs(executor, database, db + "@v1", "SELECT id FROM renamed_orders")).Count);
        Assert.AreEqual(1, (await QueryAs(executor, database, db, "SELECT id FROM renamed_orders")).Count);
    }

    /// <summary>The typed insert API meets the rule of the block: a block changes the schema only.</summary>
    [Test]
    public async Task TypedInsertInTheBlock_IsRefused()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "BEGIN EDITION 'v1'", null));

            InsertTicket ticket = new(tx, db, "orders", [new Dictionary<string, ColumnValue>
            {
                ["id"] = new ColumnValue(ColumnType.Integer64, 2L),
                ["total"] = new ColumnValue(ColumnType.Integer64, 3L)
            }]);

            CamusDBException e = await Refused(() => executor.Insert(ticket));
            Assert.AreEqual(CamusDBErrorCodes.StatementNotAllowedInTransaction, e.Code);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(1, (await Query(executor, database, "SELECT id FROM orders")).Count);
    }

    /// <summary>
    /// Every entry point parses <c>database@edition</c> with the same rules: one separator, a database name
    /// before it and a valid edition name after it. A malformed name is refused, also on the DDL path, which
    /// ignores the edition.
    /// </summary>
    [Test]
    public async Task MalformedEditionSelector_IsRefused_OnEveryEntryPoint()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        foreach (string name in new[] { db + "@v1@base", db + "@", "@v1", db + "@bad-name" })
        {
            CamusDBException query = await Refused(() => QueryAs(executor, database, name, "SELECT id FROM orders"));
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, query.Code, name);

            CamusDBException write = await Refused(() => WriteAs(executor, database, name, "INSERT INTO notes (id, body) VALUES (9, 'x')"));
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, write.Code, name);

            CamusDBException ddl = await Refused(() =>
                executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, name, "CREATE TABLE extra (id int64 PRIMARY KEY)", null)));
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ddl.Code, name);
        }

        Assert.That(await Tables(executor, database, "v1"), Is.EqualTo(new[] { "notes", "purchases" }));
    }
}

/// <summary>
/// The edition rules that need a concurrent proposer or a branch. Standalone only: a branch database is
/// created on a standalone engine, and two transactions of one node race for the DDL lock in both modes.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSchemaEditionsConcurrency : BaseTest
{
    // The completion here races other statements; the recent-use guard is tested in SchemaEditionScenarios.
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { TransactionalDdlEnabled = true, CoordinatorJobSweepIntervalMs = 0, EditionRecentUseMs = 0 };

    private async Task<(DatabaseDescriptor Database, CommandExecutor Executor)> CreateSeededAsync()
    {
        CommandExecutor executor = CreateCommandExecutor(Options);
        string db = "ec" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, executor);

        foreach (string sql in new[] { "CREATE TABLE orders (id int64 PRIMARY KEY)", "CREATE TABLE notes (id int64 PRIMARY KEY)" })
        {
            KvTransaction tx = await database.Transactions.BeginAsync();
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null));
            await database.Transactions.CommitAsync(tx);
        }

        return (database, executor);
    }

    private static async Task<KvTransaction> OpenBlockAsync(CommandExecutor executor, DatabaseDescriptor database, string edition, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, $"BEGIN EDITION '{edition}'", null));
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, sql, null));
        return tx;
    }

    /// <summary>
    /// Two transactions run <c>BEGIN EDITION</c> at the same time. The second waits for the DDL lock of the
    /// first, and is refused when the first commits: one database has one migration at a time.
    /// </summary>
    [Test]
    public async Task TwoBlocksAtOnce_TheSecondIsRefusedWhenTheFirstCommits()
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        KvTransaction first = await OpenBlockAsync(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        KvTransaction second = await database.Transactions.BeginAsync();
        second.MarkSessionOwned();
        Task waiting = Task.Run(() => executor.ExecuteDDLSQL(new ExecuteSQLTicket(second, database.Name, "BEGIN EDITION 'v2'", null)));

        await Task.Delay(300);
        Assert.IsFalse(waiting.IsCompleted, "the second BEGIN EDITION waits for the DDL lock of the first block");

        await database.Transactions.CommitAsync(first);

        CamusDBException e = Assert.ThrowsAsync<CamusDBException>(async () => await waiting.WaitAsync(TimeSpan.FromSeconds(30)))!;
        Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, e.Code);
        await database.Transactions.RollbackIfNotCompletedAsync(second);

        SchemaEditions editions = database.SharedSchema.Editions!;
        Assert.AreEqual(EditionState.Active, editions.Find("v1")!.State);
        Assert.IsNull(editions.Find("v2"));
    }

    /// <summary>
    /// The HTTP SQL endpoints take <c>database@edition</c> in the database name: an autocommit query, a write,
    /// and an explicit transaction that the HTTP start begins under that name.
    /// </summary>
    [Test]
    public async Task HttpRequests_NameAnEdition()
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        KvTransaction tx = await OpenBlockAsync(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");
        await database.Transactions.CommitAsync(tx);

        HttpTransactionCoordinator coordinator = new(executor);
        PreparedStatementRegistry registry = new(Options);

        ExecuteSQLController Controller(string name, string sql)
        {
            byte[] body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(new { databaseName = name, sql }));
            DefaultHttpContext http = new();
            http.Request.Body = new MemoryStream(body);
            http.Request.ContentLength = body.Length;
            http.Request.IsHttps = true;
            http.Response.Body = new MemoryStream();
            return new ExecuteSQLController(executor, coordinator, registry, logger, Options) { ControllerContext = new ControllerContext { HttpContext = http } };
        }

        JsonResult write = await Controller(database.Name + "@base", "INSERT INTO orders (id) VALUES (5)").ExecuteNonSQLQuery();
        Assert.That(write.StatusCode ?? 200, Is.EqualTo(200), JsonSerializer.Serialize(write.Value));

        JsonResult previous = await Controller(database.Name + "@base", "SELECT id FROM orders").ExecuteSQLQuery();
        Assert.That(previous.StatusCode ?? 200, Is.EqualTo(200), JsonSerializer.Serialize(previous.Value));

        JsonResult next = await Controller(database.Name + "@v1", "SELECT id FROM purchases").ExecuteSQLQuery();
        Assert.That(next.StatusCode ?? 200, Is.EqualTo(200), JsonSerializer.Serialize(next.Value));

        JsonResult wrong = await Controller(database.Name + "@v1", "SELECT id FROM orders").ExecuteSQLQuery();
        Assert.That(JsonSerializer.Serialize(wrong.Value), Does.Contain(CamusDBErrorCodes.TableDoesntExist));

        JsonResult closed = await Controller(database.Name + "@nope", "SELECT id FROM orders").ExecuteSQLQuery();
        Assert.That(JsonSerializer.Serialize(closed.Value), Does.Contain(CamusDBErrorCodes.EditionNotSelectable));

        Assert.IsTrue(database.SharedSchema.Tables.ContainsKey("purchases"));
    }

    /// <summary>
    /// A branch of a database with an active edition copies the edition and its migration data, and rolls it
    /// back on its own. A branch of a database whose edition job stopped half way is refused.
    /// </summary>
    [Test]
    public async Task Branch_CopiesAnActiveEdition_AndIsRefusedWhileTheJobRuns()
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        KvTransaction tx = await OpenBlockAsync(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, "DROP TABLE notes", null));
        await database.Transactions.CommitAsync(tx);

        string branchName = "eb" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor branch = await executor.CreateDatabase(new CreateDatabaseTicket(branchName, ifNotExists: false, branchFrom: database.Name));
        TrackDatabase(branchName, executor);

        Assert.AreEqual(EditionState.Active, branch.SharedSchema.Editions!.Find("v1")!.State);
        Assert.AreEqual("orders", branch.SharedSchema.Editions.Migration!.RenamedRelations.Single(r => r.PreviousName == "orders").PreviousName);

        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, branchName, $"ALTER DATABASE {branchName} ROLLBACK EDITION 'v1'", null));
        Assert.IsTrue(branch.SharedSchema.Tables.ContainsKey("orders"));
        Assert.IsTrue(branch.SharedSchema.Tables.ContainsKey("notes"));

        // The source keeps its own edition.
        Assert.AreEqual(EditionState.Active, database.SharedSchema.Editions!.Find("v1")!.State);
        Assert.IsTrue(database.SharedSchema.Tables.ContainsKey("purchases"));

        executor.EditionLifecycle.TestBeforeStep = step => step == "complete:contract"
            ? throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, "test: the contraction stops")
            : Task.CompletedTask;
        try
        {
            Assert.ThrowsAsync<CamusDBException>(() =>
                executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, database.Name, $"ALTER DATABASE {database.Name} COMPLETE EDITION 'v1'", null)));
        }
        finally
        {
            executor.EditionLifecycle.TestBeforeStep = null;
        }

        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(() =>
            executor.CreateDatabase(new CreateDatabaseTicket("eb" + Guid.NewGuid().ToString("n"), ifNotExists: false, branchFrom: database.Name)))!;
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused.Code);
        Assert.That(refused.Message, Does.Contain("Completing"));
    }
}

/// <summary><see cref="SchemaEditionScenarios"/> on a standalone engine.</summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSchemaEditions : SchemaEditionScenarios
{
    protected override bool ClusterMode => false;
}

/// <summary><see cref="SchemaEditionScenarios"/> on a cluster-mode engine: each step goes through the schema log.</summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSchemaEditionsCluster : SchemaEditionScenarios
{
    protected override bool ClusterMode => true;
}
