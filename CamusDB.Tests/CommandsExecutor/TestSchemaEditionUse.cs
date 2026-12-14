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
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The use of the editions of a migration: the counts that <c>SHOW EDITIONS</c> gives for each edition and for the
/// statements with no edition, the guard that refuses <c>COMPLETE EDITION</c> while the previous edition had recent
/// use, and the deadline note in the warning of a write of the previous edition.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    /// <summary>The seeded database of <see cref="CreateSeededAsync"/>, on an engine with the recent-use guard on.</summary>
    private async Task<(string Db, DatabaseDescriptor Database, CommandExecutor Executor)> CreateSeededWithGuardAsync(long windowMs)
    {
        CommandExecutor executor = CreateCommandExecutor(Options with { EditionRecentUseMs = windowMs });
        string db = "eu" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, executor);

        await Ddl(executor, database, "CREATE TABLE orders (id int64 PRIMARY KEY, total int64 NULL)");
        await Write(executor, database, "INSERT INTO orders (id, total) VALUES (1, 10)");

        return (db, database, executor);
    }

    /// <summary>
    /// With no live migration nothing is counted. During one, a statement counts for the edition that it named, and a
    /// statement with no edition counts for the migration, on the row of the new edition. <c>SHOW EDITIONS</c> itself
    /// is not counted.
    /// </summary>
    [Test]
    public async Task Use_CountsEachEditionForItsStatementsOnly()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Query(executor, database, "SELECT id FROM orders");
        Dictionary<string, Dictionary<string, ColumnValue>> before = await Editions(executor, database);
        Assert.AreEqual(0, before["base"]["requests"].LongValue);
        Assert.AreEqual(0, before["base"]["unnamed_requests"].LongValue);
        Assert.AreEqual(ColumnType.Null, before["base"]["last_request_at"].Type);

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        await QueryAs(executor, database, db + "@base", "SELECT id FROM orders");
        await WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 20)");
        await QueryAs(executor, database, db + "@v1", "SELECT id FROM purchases");
        await QueryAs(executor, database, db + "@v1", "SELECT id FROM purchases");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO purchases (id, total) VALUES (3, 30)");
        await Query(executor, database, "SELECT id FROM orders");

        Dictionary<string, Dictionary<string, ColumnValue>> editions = await Editions(executor, database);
        Assert.AreEqual(2, editions["base"]["requests"].LongValue);
        Assert.AreEqual(3, editions["v1"]["requests"].LongValue);
        Assert.AreEqual(0, editions["base"]["unnamed_requests"].LongValue);
        Assert.AreEqual(1, editions["v1"]["unnamed_requests"].LongValue);
        Assert.AreEqual(ColumnType.String, editions["base"]["last_request_at"].Type);
        Assert.AreEqual(ColumnType.String, editions["v1"]["last_request_at"].Type);
        Assert.AreEqual(ColumnType.String, editions["v1"]["last_unnamed_request_at"].Type);
        Assert.AreEqual(ColumnType.Null, editions["base"]["last_unnamed_request_at"].Type);
        Assert.AreEqual(0, editions["v1"]["unanswered_nodes"].LongValue);

        // After the completion no migration is live, so nothing more is counted.
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
        await Query(executor, database, "SELECT id FROM purchases");
        Assert.AreEqual(1, (await Editions(executor, database))["v1"]["unnamed_requests"].LongValue);
    }

    /// <summary>
    /// A statement that named the previous edition inside the window refuses the completion with <c>CADB0859</c>, and
    /// the edition stays active. <c>FORCE</c> completes it.
    /// </summary>
    [Test]
    public async Task Complete_AfterRecentUseOfThePreviousEdition_IsRefused_AndForceCompletes()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededWithGuardAsync(60_000);
        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        await QueryAs(executor, database, db + "@base", "SELECT id FROM orders");

        CamusDBException refused = await Refused(() => Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'"));
        Assert.AreEqual(CamusDBErrorCodes.EditionInUse, refused.Code);
        Assert.That(refused.Message, Does.Contain("1 statement(s) named edition 'base'").And.Contain("FORCE"));
        Assert.AreEqual(EditionState.Active, database.SharedSchema.Editions!.Find("v1")!.State);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1' FORCE");
        Assert.AreEqual(EditionState.Current, database.SharedSchema.Editions!.Find("v1")!.State);
    }

    /// <summary>A statement with no edition inside the window refuses the completion: that client changes edition at it.</summary>
    [Test]
    public async Task Complete_AfterRecentUseWithNoEdition_IsRefused()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededWithGuardAsync(60_000);
        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        await Write(executor, database, "INSERT INTO orders (id, total) VALUES (2, 20)");

        CamusDBException refused = await Refused(() => Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'"));
        Assert.AreEqual(CamusDBErrorCodes.EditionInUse, refused.Code);
        Assert.That(refused.Message, Does.Contain("1 statement(s) named no edition"));
    }

    /// <summary>Use of the new edition only does not block the completion.</summary>
    [Test]
    public async Task Complete_WithUseOfTheNewEditionOnly_Completes()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededWithGuardAsync(60_000);
        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        await WriteAs(executor, database, db + "@v1", "INSERT INTO purchases (id, total) VALUES (2, 20)");
        await QueryAs(executor, database, db + "@v1", "SELECT id FROM purchases");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
        Assert.AreEqual(EditionState.Current, database.SharedSchema.Editions!.Find("v1")!.State);
    }

    /// <summary>Use older than the window does not block the completion.</summary>
    [Test]
    public async Task Complete_AfterTheWindowPassed_Completes()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededWithGuardAsync(300);
        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        await QueryAs(executor, database, db + "@base", "SELECT id FROM orders");
        await Task.Delay(600);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
        Assert.AreEqual(EditionState.Current, database.SharedSchema.Editions!.Find("v1")!.State);
    }

    /// <summary>
    /// A statement that the deadline refused is not counted, so after the window a closed previous edition does not
    /// block the completion.
    /// </summary>
    [Test]
    public async Task Complete_AfterTheDeadlineClosedThePreviousEdition_IgnoresTheRefusedStatements()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededWithGuardAsync(300);
        EditionRecord record = await BlockWithDeadlineAsync(executor, database, "'2 hours'");

        Assert.AreEqual(1, await executor.RunEditionDeadlinePassAsync(After(record.Deadline, 1)));
        await Task.Delay(600);

        CamusDBException closed = await Refused(() => QueryAs(executor, database, db + "@base", "SELECT id FROM orders"));
        Assert.AreEqual(CamusDBErrorCodes.EditionPreviousRefused, closed.Code);
        Assert.AreEqual(0, (await Editions(executor, database))["base"]["requests"].LongValue);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
        Assert.AreEqual(EditionState.Current, database.SharedSchema.Editions!.Find("v1")!.State);
    }

    /// <summary>
    /// A write of the previous edition, named or with no edition, carries the deadline of the new edition in its
    /// warning. A write of the new edition carries none, and nor does a write of a migration with no deadline.
    /// </summary>
    [Test]
    public async Task Deadline_WriteOfThePreviousEdition_CarriesTheDeadlineInItsWarning()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await BlockWithDeadlineAsync(executor, database, "'2 hours'");

        string? named = await WriteWarning(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 20)");
        Assert.That(named, Does.Contain("Edition 'base'").And.Contain("previous edition").And.Contain("'v1'"));

        string? unnamed = await WriteWarning(executor, database, db, "INSERT INTO orders (id, total) VALUES (3, 30)");
        Assert.That(unnamed, Does.Contain("previous edition"));

        Assert.IsNull(await WriteWarning(executor, database, db + "@v1", "INSERT INTO purchases (id, total) VALUES (4, 40)"));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ALTER EDITION 'v1' SET (DEADLINE = 'none')");
        Assert.IsNull(await WriteWarning(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (5, 50)"));
    }

    /// <summary>
    /// <c>SHOW EDITION</c> lists each change of the live migration with what a rollback does to it, and gives no rows
    /// once the migration ends. An unknown edition is refused.
    /// </summary>
    [Test]
    public async Task ShowEdition_ListsEachChangeOfTheMigration_AndWhatARollbackDoes()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE TABLE scratch (id int64 PRIMARY KEY)");
        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO purchases",
            "ALTER TABLE purchases RENAME COLUMN total TO amount",
            "ALTER TABLE notes ADD COLUMN shout string NULL USING (upper(body))",
            "CREATE TABLE extra (id int64 PRIMARY KEY)",
            "DROP TABLE scratch");

        List<Dictionary<string, ColumnValue>> rows = await Query(executor, database, "SHOW EDITION 'v1'");
        Dictionary<string, Dictionary<string, ColumnValue>> byKind = new(StringComparer.Ordinal);
        foreach (Dictionary<string, ColumnValue> row in rows)
            byKind[row["kind"].StrValue!] = row;

        Assert.That(byKind.Keys, Is.EquivalentTo(new[]
        {
            "renamed_table", "dropped_table", "created_table", "renamed_column", "added_column", "column_expression",
        }));

        Assert.AreEqual("purchases", byKind["renamed_table"]["object"].StrValue);
        Assert.AreEqual("orders", byKind["renamed_table"]["previous_name"].StrValue);
        Assert.AreEqual("renamed back to 'orders'", byKind["renamed_table"]["on_rollback"].StrValue);

        Assert.AreEqual("scratch", byKind["dropped_table"]["name"].StrValue);
        Assert.AreEqual("restored", byKind["dropped_table"]["on_rollback"].StrValue);

        Assert.AreEqual("extra", byKind["created_table"]["name"].StrValue);
        Assert.AreEqual("dropped, with its rows", byKind["created_table"]["on_rollback"].StrValue);

        Assert.AreEqual("amount", byKind["renamed_column"]["name"].StrValue);
        Assert.AreEqual("total", byKind["renamed_column"]["previous_name"].StrValue);

        Assert.AreEqual("notes", byKind["added_column"]["object"].StrValue);
        Assert.AreEqual("shout", byKind["added_column"]["name"].StrValue);
        Assert.AreEqual("dropped, with its values", byKind["added_column"]["on_rollback"].StrValue);

        Assert.AreEqual("shout", byKind["column_expression"]["name"].StrValue);
        Assert.That(byKind["column_expression"]["detail"].StrValue,
            Does.StartWith("USING (").And.Contain("body").And.Not.Contain("__camus_col_"));

        Assert.IsEmpty(await Query(executor, database, "SHOW EDITION 'base'"));

        CamusDBException unknown = await Refused(() => Query(executor, database, "SHOW EDITION 'nope'"));
        Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, unknown.Code);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");
        Assert.IsEmpty(await Query(executor, database, "SHOW EDITION 'v1'"));
    }

    /// <summary>
    /// With a history limit of one, a rollback that leaves two finished editions takes the oldest out of
    /// <c>SHOW EDITIONS</c>. Its name stays reserved: a request that names it is refused, and a new edition cannot take
    /// it. The change survives a reopen.
    /// </summary>
    [Test]
    public async Task History_PastTheLimit_LeavesTheListing_AndKeepsTheNameReserved()
    {
        CommandExecutor executor = CreateCommandExecutor(Options with { EditionHistoryLimit = 1 });
        string db = "eh" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, executor);
        await Ddl(executor, database, "CREATE TABLE orders (id int64 PRIMARY KEY, total int64 NULL)");

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
        Assert.That((await Editions(executor, database)).Keys, Is.EquivalentTo(new[] { "base", "v1" }));

        await Block(executor, database, "v2", "CREATE TABLE extra (id int64 PRIMARY KEY)");
        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v2'");
        Assert.That((await Editions(executor, database)).Keys, Is.EquivalentTo(new[] { "v1", "v2" }));
        Assert.IsTrue(database.SharedSchema.Editions!.Find("base")!.Forgotten);

        CamusDBException named = await Refused(() => QueryAs(executor, database, db + "@base", "SELECT id FROM purchases"));
        Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, named.Code);

        CamusDBException reused = await Refused(() => Block(executor, database, "base", "CREATE TABLE again (id int64 PRIMARY KEY)"));
        Assert.AreEqual(CamusDBErrorCodes.EditionAlreadyExists, reused.Code);

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        DatabaseDescriptor reopened = await executor.OpenDatabase(db);
        Assert.IsTrue(reopened.SharedSchema.Editions!.Find("base")!.Forgotten);
        Assert.That((await Editions(executor, reopened)).Keys, Is.EquivalentTo(new[] { "v1", "v2" }));
    }

    private static async Task<string?> WriteWarning(CommandExecutor executor, DatabaseDescriptor database, string name, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            ExecuteNonSQLResult result = await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, name, sql, null));
            await database.Transactions.CommitAsync(tx);
            return result.Warning;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>
    /// A request for the previous edition that runs after the use check of the completion and before the step that
    /// closes the previous edition refuses the completion: the check runs again once every node applied the step.
    /// The edition goes back to active, so the previous edition takes requests again, and <c>FORCE</c> completes it.
    /// </summary>
    [Test]
    public async Task Complete_UseBetweenTheCheckAndTheClose_IsRefused_AndReopensThePreviousEdition()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededWithGuardAsync(60_000);
        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        bool ran = false;
        executor.EditionLifecycle.TestBeforeStep = async step =>
        {
            if (step != "complete:start" || ran)
                return;

            ran = true;
            Assert.AreEqual(1, (await QueryAs(executor, database, db + "@base", "SELECT id FROM orders")).Count);
        };

        try
        {
            CamusDBException refused = await Refused(() => Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'"));
            Assert.AreEqual(CamusDBErrorCodes.EditionInUse, refused.Code);
            Assert.That(refused.Message, Does.Contain("1 statement(s) named edition 'base'"));
        }
        finally
        {
            executor.EditionLifecycle.TestBeforeStep = null;
        }

        Assert.IsTrue(ran);
        Assert.AreEqual(EditionState.Active, database.SharedSchema.Editions!.Find("v1")!.State);
        Assert.AreEqual(EditionState.Current, database.SharedSchema.Editions!.Find("base")!.State);
        Assert.AreEqual(1, (await QueryAs(executor, database, db + "@base", "SELECT id FROM orders")).Count);
        Assert.AreEqual(1, (await Query(executor, database, "SELECT id FROM orders")).Count);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1' FORCE");
        Assert.AreEqual(EditionState.Current, database.SharedSchema.Editions!.Find("v1")!.State);
    }

    /// <summary>
    /// <c>SHOW EDITIONS</c> and <c>SHOW EDITION</c> as the first statements of an explicit transaction leave it free:
    /// a later statement of the transaction can name the new edition.
    /// </summary>
    [Test]
    public async Task ShowEdition_InAnExplicitTransaction_LeavesTheTransactionFree()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            foreach (string show in new[] { "SHOW EDITIONS", "SHOW EDITION 'v1'" })
            {
                (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> rows) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, show, null));
                await foreach (QueryResultRow _ in rows) { }
            }

            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db + "@v1", "SELECT id FROM purchases", null));
            int count = 0;
            await foreach (QueryResultRow _ in cursor)
                count++;

            Assert.AreEqual(1, count);

            // The statement that read the catalog bound the transaction.
            CamusDBException other = await Refused(async () =>
            {
                (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> rows) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db + "@base", "SELECT id FROM orders", null));
                await foreach (QueryResultRow _ in rows) { }
            });
            Assert.That(other.Message, Does.Contain("since its first statement"));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>
    /// A <c>SHOW EDITION</c> cursor holds the rows of one generation of the catalog: a completion between its first
    /// row and its last does not take rows away.
    /// </summary>
    [Test]
    public async Task ShowEdition_ACursorReadAcrossACompletion_KeepsEveryRow()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases", "ALTER TABLE notes ADD COLUMN valuecopy string NULL USING (body)");

        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, "SHOW EDITION 'v1'", null));

            List<string> kinds = [];
            await using IAsyncEnumerator<QueryResultRow> rows = cursor.GetAsyncEnumerator();
            Assert.IsTrue(await rows.MoveNextAsync());
            kinds.Add(rows.Current.Row["kind"].StrValue!);

            await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

            while (await rows.MoveNextAsync())
                kinds.Add(rows.Current.Row["kind"].StrValue!);

            Assert.That(kinds, Does.Contain("renamed_table").And.Contain("added_column").And.Contain("column_expression"));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary><c>SHOW EDITIONS</c> lists the newest edition first.</summary>
    [Test]
    public async Task ShowEditions_ListsTheNewestFirst()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
        await Block(executor, database, "v2", "ALTER TABLE purchases RENAME TO sales");

        List<string> names = (await Query(executor, database, "SHOW EDITIONS")).Select(row => row["name"].StrValue!).ToList();
        Assert.That(names, Is.EqualTo(new[] { "v2", "v1", "base" }));
    }
}
