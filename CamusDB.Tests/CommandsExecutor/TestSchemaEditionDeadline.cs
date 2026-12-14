/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using Kommander.Time;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The deadline of an edition: after it passes, the schema leader closes the previous edition to requests with a
/// delta, and a new deadline, a completion or a rollback opens the database again. The checks run with a clock
/// that the test passes (<see cref="CommandExecutor.RunEditionDeadlinePassAsync"/>), so no test waits for a
/// deadline.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private static async Task<EditionRecord> BlockWithDeadlineAsync(CommandExecutor executor, DatabaseDescriptor database, string deadline)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, $"BEGIN EDITION 'v1' WITH (DEADLINE = {deadline})", null));
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, "ALTER TABLE orders RENAME TO purchases", null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        return database.SharedSchema.Editions!.Find("v1")!;
    }

    private static HLCTimestamp After(HLCTimestamp time, long ms) => new(time.N, time.L + ms, 0);

    /// <summary>
    /// Before the deadline both editions take requests. After it, one pass closes the previous edition: a request
    /// that names it and a request with no edition get <c>CADB0858</c>, and the new edition, <c>SHOW EDITIONS</c> and
    /// ordinary DDL still run. A new deadline opens the previous edition again, and <c>DEADLINE = 'none'</c>
    /// removes the deadline.
    /// </summary>
    [Test]
    public async Task Deadline_ClosesThePreviousEdition_AndANewDeadlineOpensItAgain()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        EditionRecord record = await BlockWithDeadlineAsync(executor, database, "'2 hours'");

        Assert.AreEqual(0, await executor.RunEditionDeadlinePassAsync(After(record.CreatedAt, 60_000)));
        Assert.AreEqual(1, (await QueryAs(executor, database, db + "@base", "SELECT id FROM orders")).Count);

        Assert.AreEqual(1, await executor.RunEditionDeadlinePassAsync(After(record.Deadline, 1)));
        Assert.IsTrue(database.SharedSchema.Editions!.Migrating!.RefusesPrevious);

        CamusDBException named = await Refused(() => QueryAs(executor, database, db + "@base", "SELECT id FROM orders"));
        Assert.AreEqual(CamusDBErrorCodes.EditionPreviousRefused, named.Code);
        Assert.That(named.Message, Does.Contain("'v1'").And.Contain("DEADLINE"));

        CamusDBException implicitRead = await Refused(() => Query(executor, database, "SELECT id FROM orders"));
        Assert.AreEqual(CamusDBErrorCodes.EditionPreviousRefused, implicitRead.Code);
        Assert.That(implicitRead.Message, Does.Contain("no edition"));

        CamusDBException implicitWrite = await Refused(() => Write(executor, database, "INSERT INTO orders (id, total) VALUES (2, 20)"));
        Assert.AreEqual(CamusDBErrorCodes.EditionPreviousRefused, implicitWrite.Code);

        await WriteAs(executor, database, db + "@v1", "INSERT INTO purchases (id, total) VALUES (3, 30)");
        Assert.AreEqual(2, (await QueryAs(executor, database, db + "@v1", "SELECT id FROM purchases")).Count);

        Dictionary<string, Dictionary<string, ColumnValue>> editions = await Editions(executor, database);
        Assert.AreEqual(ColumnType.String, editions["v1"]["previous_refused_at"].Type);

        await Ddl(executor, database, "CREATE TABLE extra (id int64 PRIMARY KEY)");

        // A second pass finds the previous edition closed and proposes nothing.
        Assert.AreEqual(0, await executor.RunEditionDeadlinePassAsync(After(record.Deadline, 60_000)));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ALTER EDITION 'v1' SET (DEADLINE = '1 day')");
        Assert.IsFalse(database.SharedSchema.Editions!.Migrating!.RefusesPrevious);
        Assert.AreEqual(2, (await Query(executor, database, "SELECT id FROM orders")).Count);
        Assert.AreEqual(ColumnType.Null, (await Editions(executor, database))["v1"]["previous_refused_at"].Type);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ALTER EDITION 'v1' SET (DEADLINE = 'none')");
        Assert.IsTrue(database.SharedSchema.Editions!.Find("v1")!.Deadline.IsNull());
        Assert.AreEqual(0, await executor.RunEditionDeadlinePassAsync(After(record.Deadline, 10L * 24 * 3600 * 1000)));
        Assert.AreEqual(2, (await QueryAs(executor, database, db + "@base", "SELECT id FROM orders")).Count);
    }

    /// <summary>
    /// Transactions that bound to the previous edition before the deadline closed it. One that runs no other
    /// statement commits the writes that it made before. One that runs another statement is refused, and the failed
    /// statement rolls it back, as any failed statement of a transaction does.
    /// </summary>
    [Test]
    public async Task Deadline_OpenTransactionsOfThePreviousEdition_CommitTheirWrites_AndAreRefusedAtTheirNextStatement()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        EditionRecord record = await BlockWithDeadlineAsync(executor, database, "'2 hours'");

        KvTransaction writer = await database.Transactions.BeginAsync();
        KvTransaction reader = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 20)", null));

            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, db + "@base", "SELECT id FROM orders WHERE id = 1", null));
            await foreach (QueryResultRow _ in cursor) { }

            Assert.AreEqual(1, await executor.RunEditionDeadlinePassAsync(After(record.Deadline, 1)));

            await database.Transactions.CommitAsync(writer);

            CamusDBException next = await Refused(async () =>
            {
                (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> again) =
                    await executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, db + "@base", "SELECT id FROM orders WHERE id = 1", null));
                await foreach (QueryResultRow _ in again) { }
            });
            Assert.AreEqual(CamusDBErrorCodes.EditionPreviousRefused, next.Code);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(writer);
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }

        List<Dictionary<string, ColumnValue>> rows = await QueryAs(executor, database, db + "@v1", "SELECT id FROM purchases ORDER BY id");
        Assert.AreEqual(2, rows.Count);
        Assert.AreEqual(2, rows[1]["id"].LongValue);
    }

    /// <summary>
    /// The deadline never ends the migration by itself. While it closes the previous edition, the rollback runs
    /// with the database name alone, and after it every request uses the previous edition again; the completion
    /// works the same way (see <see cref="Deadline_ClosedPreviousEdition_DoesNotBlockTheCompletion"/>).
    /// </summary>
    [Test]
    public async Task Deadline_ClosedPreviousEdition_DoesNotBlockTheRollback()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        EditionRecord record = await BlockWithDeadlineAsync(executor, database, "'2 hours'");

        Assert.AreEqual(1, await executor.RunEditionDeadlinePassAsync(After(record.Deadline, 1)));
        Assert.AreEqual(EditionState.Active, database.SharedSchema.Editions!.Find("v1")!.State);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        Assert.AreEqual(1, (await Query(executor, database, "SELECT id FROM orders")).Count);
        Assert.AreEqual(1, (await QueryAs(executor, database, db + "@base", "SELECT id FROM orders")).Count);
    }

    [Test]
    public async Task Deadline_ClosedPreviousEdition_DoesNotBlockTheCompletion()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        EditionRecord record = await BlockWithDeadlineAsync(executor, database, "'2 hours'");

        Assert.AreEqual(1, await executor.RunEditionDeadlinePassAsync(After(record.Deadline, 1)));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        Assert.AreEqual(1, (await Query(executor, database, "SELECT id FROM purchases")).Count);
        Assert.AreEqual(EditionState.Current, database.SharedSchema.Editions!.Find("v1")!.State);
    }

    /// <summary>
    /// The refusal is part of the persisted edition record: after a reopen the previous edition stays closed until
    /// a new deadline opens it.
    /// </summary>
    [Test]
    public async Task Deadline_Refusal_SurvivesAReopen()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        EditionRecord record = await BlockWithDeadlineAsync(executor, database, "'2 hours'");
        Assert.AreEqual(1, await executor.RunEditionDeadlinePassAsync(After(record.Deadline, 1)));

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        DatabaseDescriptor reopened = await executor.OpenDatabase(db);

        Assert.IsTrue(reopened.SharedSchema.Editions!.Migrating!.RefusesPrevious);
        CamusDBException refused = await Refused(() => QueryAs(executor, reopened, db + "@base", "SELECT id FROM orders"));
        Assert.AreEqual(CamusDBErrorCodes.EditionPreviousRefused, refused.Code);
    }

    /// <summary><c>DEADLINE = 'none'</c> in the block gives the edition no deadline, and a pass closes nothing.</summary>
    [Test]
    public async Task Deadline_None_InTheBlock_GivesNoDeadline()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        EditionRecord record = await BlockWithDeadlineAsync(executor, database, "'none'");

        Assert.IsTrue(record.Deadline.IsNull());
        Assert.AreEqual(0, await executor.RunEditionDeadlinePassAsync(After(record.CreatedAt, 365L * 24 * 3600 * 1000)));
    }

    /// <summary>
    /// A pass that waits for the schema locks and is cancelled publishes nothing when the locks come free: the
    /// cancel stops it before the send. The previous edition stays open, and the next pass closes it.
    /// </summary>
    [Test]
    public async Task Deadline_APassCancelledWhileItWaits_PublishesNothing()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        EditionRecord record = await BlockWithDeadlineAsync(executor, database, "'2 hours'");

        using CancellationTokenSource cancel = new();
        Task<int> pass;

        await database.SchemaDdlSemaphore.WaitAsync();
        try
        {
            pass = executor.RunEditionDeadlinePassAsync(After(record.Deadline, 1), cancel.Token);
            await Task.Delay(200);
            Assert.IsFalse(pass.IsCompleted, "the pass waits for the schema lock");

            cancel.Cancel();
        }
        finally
        {
            database.SchemaDdlSemaphore.Release();
        }

        Assert.That(async () => await pass, Throws.InstanceOf<OperationCanceledException>());
        Assert.IsFalse(database.SharedSchema.Editions!.Migrating!.RefusesPrevious);
        Assert.AreEqual(1, (await QueryAs(executor, database, db + "@base", "SELECT id FROM orders")).Count);

        Assert.AreEqual(1, await executor.RunEditionDeadlinePassAsync(After(record.Deadline, 1)));
        Assert.IsTrue(database.SharedSchema.Editions!.Migrating!.RefusesPrevious);
    }
}
