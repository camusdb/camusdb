/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Statements that meet a migration at the same moment: two lifecycle statements, writes of one row from both
/// editions, and ordinary schema changes beside the block that starts the migration. Each test holds the first
/// statement open at a known point, starts the second one, and checks what the second one waits for and how it
/// ends.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private static readonly TimeSpan ConcurrencyWait = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Each pair of points at which two runs of the same lifecycle statement can meet. The first run waits at
    /// <c>holdFirst</c>. With an empty <c>holdSecond</c> the second run goes to its end meanwhile; otherwise it waits
    /// at <c>holdSecond</c> while the first run goes to its end, and goes on after that.
    /// </summary>
    private static IEnumerable<TestCaseData> SameStatementMeetings()
    {
        foreach ((string statement, string[] steps) in new[] { ("COMPLETE", CompletionSteps), ("ROLLBACK", RollbackSteps) })
        {
            foreach (string first in steps)
            {
                yield return new TestCaseData(statement, first, "");

                // A second run finds the edition past Active, so it starts at the step after the first.
                foreach (string second in steps.Skip(1))
                    yield return new TestCaseData(statement, first, second);
            }
        }
    }

    /// <summary>
    /// Lifecycle statements share the DDL lock with the other schema statements outside a transaction, so two runs of
    /// one statement can drive the same job at once. Each step reads the schema and the edition again and changes
    /// only what is left, so both runs succeed in every order, and the catalog and rows are those of one run. A run
    /// whose start step lost to the other run reads the edition again and goes on from its new state.
    /// </summary>
    [TestCaseSource(nameof(SameStatementMeetings))]
    public async Task SameLifecycleStatement_TwiceAtOnce_BothSucceed_AndTheJobRunsOnce(string statement, string holdFirst, string holdSecond)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateFullMigrationAsync();
        string sql = $"ALTER DATABASE {db} {statement} EDITION 'v2'";

        TaskCompletionSource firstReached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource firstGoesOn = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource secondReached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource secondGoesOn = new(TaskCreationOptions.RunContinuationsAsynchronously);

        executor.EditionLifecycle.TestBeforeStep = async step =>
        {
            if (step == holdFirst && firstReached.TrySetResult())
            {
                await firstGoesOn.Task;
                return;
            }

            // While the first run waits, the next arrival at the step is the second run.
            if (firstReached.Task.IsCompleted && !firstGoesOn.Task.IsCompleted && step == holdSecond && secondReached.TrySetResult())
                await secondGoesOn.Task;
        };

        try
        {
            Task first = Lifecycle(executor, database, sql);
            await Task.WhenAny(firstReached.Task, first).WaitAsync(ConcurrencyWait);
            Assert.IsTrue(firstReached.Task.IsCompleted, $"the first run must reach {holdFirst}");

            Task second = Lifecycle(executor, database, sql);

            if (holdSecond.Length == 0)
            {
                await second.WaitAsync(ConcurrencyWait);
                firstGoesOn.TrySetResult();
                await first.WaitAsync(ConcurrencyWait);
            }
            else
            {
                await Task.WhenAny(secondReached.Task, second).WaitAsync(ConcurrencyWait);
                Assert.IsTrue(secondReached.Task.IsCompleted, $"the second run must reach {holdSecond}");

                firstGoesOn.TrySetResult();
                await first.WaitAsync(ConcurrencyWait);
                secondGoesOn.TrySetResult();
                await second.WaitAsync(ConcurrencyWait);
            }
        }
        finally
        {
            executor.EditionLifecycle.TestBeforeStep = null;
            firstGoesOn.TrySetResult();
            secondGoesOn.TrySetResult();
        }

        if (statement == "COMPLETE")
            await RequireCompletedMigrationAsync(executor, database, db);
        else
            await RequireRolledBackMigrationAsync(executor, database, db);
    }

    /// <summary>
    /// A completion and a rollback of one edition: the statement that starts second, or whose start step the schema log
    /// orders second, is refused with <see cref="CamusDBErrorCodes.EditionMigrationActive"/>, and the first finishes.
    /// <c>atStart</c> holds both statements before their start step and lets them go together.
    /// </summary>
    [TestCase("COMPLETE", false)]
    [TestCase("ROLLBACK", false)]
    [TestCase("COMPLETE", true)]
    public async Task CompletionAndRollback_AtOnce_OneFinishes_AndTheOtherIsRefused(string first, bool atStart)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateFullMigrationAsync();
        string other = first == "COMPLETE" ? "ROLLBACK" : "COMPLETE";
        string[] holds = atStart
            ? ["complete:start", "rollback:start"]
            : [first == "COMPLETE" ? "complete:indexes" : "rollback:drop"];

        TaskCompletionSource bothReached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource goOn = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int arrived = 0;

        executor.EditionLifecycle.TestBeforeStep = async step =>
        {
            if (!holds.Contains(step) || goOn.Task.IsCompleted)
                return;

            if (Interlocked.Increment(ref arrived) == holds.Length)
                bothReached.TrySetResult();

            await goOn.Task;
        };

        Task firstJob, otherJob;
        try
        {
            firstJob = Lifecycle(executor, database, $"ALTER DATABASE {db} {first} EDITION 'v2'");

            if (!atStart)
            {
                await Task.WhenAny(bothReached.Task, firstJob).WaitAsync(ConcurrencyWait);
                Assert.IsTrue(bothReached.Task.IsCompleted, $"the {first} must reach {holds[0]}");
            }

            otherJob = Lifecycle(executor, database, $"ALTER DATABASE {db} {other} EDITION 'v2'");

            if (atStart)
            {
                await Task.WhenAny(bothReached.Task, Task.WhenAll(firstJob, otherJob)).WaitAsync(ConcurrencyWait);
                Assert.IsTrue(bothReached.Task.IsCompleted, "both statements must reach their start step");
            }
            else
            {
                // The edition is past Active, so the other statement is refused without waiting for the job.
                Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, (await Refused(() => otherJob.WaitAsync(ConcurrencyWait))).Code);
            }
        }
        finally
        {
            goOn.TrySetResult();
            executor.EditionLifecycle.TestBeforeStep = null;
        }

        Exception? firstFailure = await FailureOf(firstJob);
        Exception? otherFailure = await FailureOf(otherJob);

        Assert.IsTrue(firstFailure is null ^ otherFailure is null, $"exactly one statement finishes: {first}: {firstFailure?.Message}; {other}: {otherFailure?.Message}");
        CamusDBException refused = (CamusDBException)(firstFailure ?? otherFailure)!;
        Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, refused.Code);

        bool completed = (firstFailure is null ? first : other) == "COMPLETE";
        if (completed)
            await RequireCompletedMigrationAsync(executor, database, db);
        else
            await RequireRolledBackMigrationAsync(executor, database, db);
    }

    /// <summary>
    /// The deadline loop closes the previous edition of an active edition only. While a completion or a rollback runs,
    /// a pass past the deadline closes nothing, and the job finishes as it would without the pass.
    /// </summary>
    [TestCase("COMPLETE", "complete:contract")]
    [TestCase("COMPLETE", "complete:end")]
    [TestCase("ROLLBACK", "rollback:drop")]
    [TestCase("ROLLBACK", "rollback:end")]
    public async Task DeadlinePass_WhileACompletionOrRollbackRuns_ClosesNothing(string statement, string hold)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateFullMigrationAsync();
        await Lifecycle(executor, database, $"ALTER DATABASE {db} ALTER EDITION 'v2' SET (DEADLINE = '1 day')");
        EditionRecord record = database.SharedSchema.Editions!.Find("v2")!;

        TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource goOn = new(TaskCreationOptions.RunContinuationsAsynchronously);

        executor.EditionLifecycle.TestBeforeStep = async step =>
        {
            if (step == hold && reached.TrySetResult())
                await goOn.Task;
        };

        try
        {
            Task job = Lifecycle(executor, database, $"ALTER DATABASE {db} {statement} EDITION 'v2'");
            await Task.WhenAny(reached.Task, job).WaitAsync(ConcurrencyWait);
            Assert.IsTrue(reached.Task.IsCompleted, $"the {statement} must reach {hold}");

            Assert.AreEqual(0, await executor.RunEditionDeadlinePassAsync(After(record.Deadline, 1)).WaitAsync(ConcurrencyWait));
            Assert.IsTrue(database.SharedSchema.Editions!.Find("v2")!.PreviousRefusedAt.IsNull());

            goOn.TrySetResult();
            await job.WaitAsync(ConcurrencyWait);
        }
        finally
        {
            executor.EditionLifecycle.TestBeforeStep = null;
            goOn.TrySetResult();
        }

        if (statement == "COMPLETE")
            await RequireCompletedMigrationAsync(executor, database, db);
        else
            await RequireRolledBackMigrationAsync(executor, database, db);
    }

    /// <summary>
    /// A completion or a rollback sent while the block fills its added column waits for the DDL lock that the block
    /// holds, so it reads the edition only after the block commits, and then runs against the active edition.
    /// </summary>
    [TestCase("COMPLETE")]
    [TestCase("ROLLBACK")]
    public async Task LifecycleStatement_DuringTheFillOfTheBlock_WaitsForTheBlock_ThenRuns(string statement)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource goOn = new(TaskCreationOptions.RunContinuationsAsynchronously);
        executor.TestInterceptBeforeFillBatchLock = async () =>
        {
            if (reached.TrySetResult())
                await goOn.Task;
        };

        KvTransaction block = await database.Transactions.BeginAsync();
        block.MarkSessionOwned();
        Task lifecycle;

        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(block, db, "BEGIN EDITION 'v2'", null));
            Task fill = executor.ExecuteDDLSQL(new ExecuteSQLTicket(block, db, "ALTER TABLE orders ADD COLUMN region string NOT NULL USING ('eu')", null));

            await Task.WhenAny(reached.Task, fill).WaitAsync(ConcurrencyWait);
            Assert.IsTrue(reached.Task.IsCompleted, "the block must reach its fill");

            lifecycle = Lifecycle(executor, database, $"ALTER DATABASE {db} {statement} EDITION 'v2'");
            Assert.AreNotSame(lifecycle, await Task.WhenAny(lifecycle, Task.Delay(500)), $"the {statement} waits for the block");

            goOn.TrySetResult();
            await fill.WaitAsync(ConcurrencyWait);
            await database.Transactions.CommitAsync(block).WaitAsync(ConcurrencyWait);
        }
        finally
        {
            executor.TestInterceptBeforeFillBatchLock = null;
            goOn.TrySetResult();
            await database.Transactions.RollbackIfNotCompletedAsync(block);
        }

        await lifecycle.WaitAsync(ConcurrencyWait);
        RequireNoHiddenNames(database.SharedSchema);

        if (statement == "COMPLETE")
        {
            Assert.AreEqual(EditionState.Current, database.SharedSchema.Editions!.Find("v2")!.State);
            Assert.AreEqual("eu", (await Query(executor, database, "SELECT region FROM orders WHERE id = 1")).Single()["region"].StrValue);
        }
        else
        {
            Assert.AreEqual(EditionState.RolledBack, database.SharedSchema.Editions!.Find("v2")!.State);
            Assert.That(database.SharedSchema.Tables["orders"].Columns!.Select(c => c.Name), Is.EqualTo(new[] { "id", "total" }));
            Assert.AreEqual(10, (await Query(executor, database, "SELECT total FROM orders WHERE id = 1")).Single()["total"].LongValue);
        }
    }

    /// <summary>
    /// Background and online work on tables that the migration does not touch runs while an edition is active: an
    /// online index build, a materialized-view refresh and a row-level TTL sweep. The completion afterwards keeps
    /// their results.
    /// </summary>
    [Test]
    public async Task OnlineIndexBuild_ViewRefresh_AndTtlSweep_OnOtherTables_RunBesideAnActiveEdition()
    {
        CommandExecutor executor = CreateCommandExecutor(Options with
        {
            TtlEnabled = true,
            TtlSpansPerTable = 1,
            TtlMaxConcurrentSpansPerNode = 1,
            TtlDefaultSelectRateLimit = 0,
            TtlDefaultDeleteRateLimit = 0,
            TtlLoadPauseThreshold = 0,
        });

        string db = "ed" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, executor);

        await Ddl(executor, database, "CREATE TABLE orders (id int64 PRIMARY KEY, total int64 NULL)");
        await Ddl(executor, database, "CREATE TABLE notes (id int64 PRIMARY KEY, body string NULL)");
        await Ddl(executor, database, "CREATE TABLE sessions (id int64 PRIMARY KEY NOT NULL, expires_at int64) WITH (ttl_expiration_expression = 'expires_at')");
        await Ddl(executor, database, "CREATE MATERIALIZED VIEW note_ids AS SELECT id FROM notes");
        await Write(executor, database, "INSERT INTO orders (id, total) VALUES (1, 10)");

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");
        Assert.AreEqual(EditionState.Active, database.SharedSchema.Editions!.Find("v1")!.State);

        await Write(executor, database, "INSERT INTO notes (id, body) VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        await Ddl(executor, database, "CREATE INDEX notes_body ON notes (body)");
        Assert.AreEqual(3, (await Query(executor, database, "SELECT id FROM notes@{FORCE_INDEX=notes_body} WHERE body >= 'a'")).Count);

        await Ddl(executor, database, "REFRESH MATERIALIZED VIEW note_ids");
        Assert.AreEqual(3, (await QueryAs(executor, database, db + "@v1", "SELECT id FROM note_ids")).Count);

        long now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await Write(executor, database, $"INSERT INTO sessions (id, expires_at) VALUES (1, {now - 60_000}), (2, {now - 60_000}), (3, {now + 3_600_000})");
        Assert.AreEqual(2, await executor.RunTtlSweepForTestsAsync());

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        Assert.That((await Query(executor, database, "SELECT id FROM sessions")).Select(r => r["id"].LongValue), Is.EqualTo(new long[] { 3 }));
        Assert.AreEqual(3, (await Query(executor, database, "SELECT id FROM notes@{FORCE_INDEX=notes_body} WHERE body >= 'a'")).Count);
        Assert.AreEqual(3, (await Query(executor, database, "SELECT id FROM note_ids")).Count);
        Assert.AreEqual(10, (await Query(executor, database, "SELECT total FROM purchases WHERE id = 1")).Single()["total"].LongValue);
    }

    private static async Task<Exception?> FailureOf(Task task)
    {
        try
        {
            await task.WaitAsync(ConcurrencyWait);
            return null;
        }
        catch (Exception e)
        {
            return e;
        }
    }

    /// <summary>
    /// A transaction of one edition holds a written row, and a request of the other edition writes the same row. The
    /// second write waits or is refused with a retryable code, and its retry commits. The row ends with the last
    /// committed write, and both editions read it, each in its own type.
    /// </summary>
    [TestCase("base")]
    [TestCase("v2")]
    public async Task SameRow_WrittenFromBothEditions_EndsWithTheLastCommittedWrite_InBothEditions(string holder)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateFullMigrationAsync();

        const string previousWrite = "UPDATE ledger SET total = 9.5 WHERE id = 1";
        const string newWrite = "UPDATE customer_orders SET total = 111 WHERE id = 1";
        const long previousValue = 950, newValue = 111;

        bool holderIsPrevious = holder == "base";
        (string heldWrite, string otherEdition, string otherWrite) = holderIsPrevious
            ? (previousWrite, "v2", newWrite)
            : (newWrite, "base", previousWrite);

        KvTransaction held = await database.Transactions.BeginAsync();
        Task<bool> other;
        bool heldCommitted;

        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(held, $"{db}@{holder}", heldWrite, null));

            other = WriteRetryingAsync(executor, database, $"{db}@{otherEdition}", otherWrite);
            await Task.WhenAny(other, Task.Delay(300));

            try
            {
                await database.Transactions.CommitAsync(held);
                heldCommitted = true;
            }
            catch (CamusDBException e) when (IsRetryable(e.Code))
            {
                heldCommitted = false;
            }
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(held);
        }

        bool otherCommitted = await other.WaitAsync(ConcurrencyWait);
        Assert.IsTrue(heldCommitted || otherCommitted, "one of the two writes commits");

        // The other write commits only after the held transaction ended, because the held row is locked until then.
        long expected = otherCommitted
            ? (holderIsPrevious ? newValue : previousValue)
            : (holderIsPrevious ? previousValue : newValue);

        Assert.AreEqual(expected, (await QueryAs(executor, database, db + "@v2", "SELECT total FROM customer_orders WHERE id = 1")).Single()["total"].LongValue);
        Assert.AreEqual(expected / 100.0, (await QueryAs(executor, database, db + "@base", "SELECT total FROM ledger WHERE id = 1")).Single()["total"].FloatValue);

        // Both values stay after the completion, through the column that the new edition keeps.
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v2'");
        Assert.AreEqual(expected, (await Query(executor, database, "SELECT total FROM customer_orders WHERE id = 1")).Single()["total"].LongValue);
    }

    /// <summary>
    /// A block holds the DDL lock of the database from its first schema statement to its commit. An ordinary schema
    /// change that starts while the block is open waits for it, and then meets the migration as a statement that
    /// starts after the block does: a change of a relation that the block migrated is refused, and a change of another
    /// relation runs.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task OrdinaryDdl_WhileTheBlockIsOpen_WaitsAndThenMeetsTheMigration(bool sameTable)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        KvTransaction block = await database.Transactions.BeginAsync();
        block.MarkSessionOwned();
        Task ordinary;

        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(block, db, "BEGIN EDITION 'v1'", null));
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(block, db, "ALTER TABLE orders RENAME TO purchases", null));

            ordinary = Ddl(executor, database, sameTable
                ? "ALTER TABLE orders ADD COLUMN note string NULL"
                : "ALTER TABLE notes ADD COLUMN author string NULL");

            Assert.AreNotSame(ordinary, await Task.WhenAny(ordinary, Task.Delay(500)), "the ordinary change waits for the block");

            await database.Transactions.CommitAsync(block).WaitAsync(ConcurrencyWait);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(block);
        }

        Assert.AreEqual(EditionState.Active, database.SharedSchema.Editions!.Find("v1")!.State);

        if (sameTable)
        {
            // The waiting statement gets the answer of a statement that starts after the block: a schema statement
            // resolves names in the shared schema, where the table has its new name, and that name is refused.
            string waited = (await Refused(() => ordinary.WaitAsync(ConcurrencyWait))).Code;
            string after = (await Refused(() => Ddl(executor, database, "ALTER TABLE orders ADD COLUMN note string NULL"))).Code;
            Assert.AreEqual(after, waited);
            Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, waited);

            Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive,
                (await Refused(() => Ddl(executor, database, "ALTER TABLE purchases ADD COLUMN note string NULL"))).Code);
            Assert.That(database.SharedSchema.Tables["purchases"].Columns!.Select(c => c.Name), Has.No.Member("note"));
        }
        else
        {
            await ordinary.WaitAsync(ConcurrencyWait);
            Assert.That(database.SharedSchema.Tables["notes"].Columns!.Select(c => c.Name), Has.Member("author"));
        }

        Assert.AreEqual(10, (await QueryAs(executor, database, db + "@v1", "SELECT total FROM purchases WHERE id = 1")).Single()["total"].LongValue);
        Assert.AreEqual(10, (await QueryAs(executor, database, db + "@base", "SELECT total FROM orders WHERE id = 1")).Single()["total"].LongValue);
    }

    /// <summary>
    /// An ordinary schema change in an open transaction holds the DDL lock, so a block that starts meanwhile waits
    /// for its commit and then migrates the schema that includes it. Both editions see the change.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task Block_WhileAnOrdinaryChangeIsOpen_WaitsAndMigratesTheChangedSchema(bool sameTable)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;
        string changedTable = sameTable ? "orders" : "notes";

        KvTransaction ordinary = await database.Transactions.BeginAsync();
        ordinary.MarkSessionOwned();
        Task blockTask;

        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ordinary, db, $"ALTER TABLE {changedTable} ADD COLUMN extra int64 NULL", null));

            blockTask = Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");
            Assert.AreNotSame(blockTask, await Task.WhenAny(blockTask, Task.Delay(500)), "the block waits for the open change");

            await database.Transactions.CommitAsync(ordinary).WaitAsync(ConcurrencyWait);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(ordinary);
        }

        await blockTask.WaitAsync(ConcurrencyWait);
        Assert.AreEqual(EditionState.Active, database.SharedSchema.Editions!.Find("v1")!.State);

        if (sameTable)
        {
            await WriteAs(executor, database, db + "@v1", "UPDATE purchases SET extra = 5 WHERE id = 1");
            Assert.AreEqual(5, (await QueryAs(executor, database, db + "@base", "SELECT extra FROM orders WHERE id = 1")).Single()["extra"].LongValue);
            Assert.AreEqual(5, (await QueryAs(executor, database, db + "@v1", "SELECT extra FROM purchases WHERE id = 1")).Single()["extra"].LongValue);
        }
        else
        {
            Assert.That(database.SharedSchema.Tables["notes"].Columns!.Select(c => c.Name), Has.Member("extra"));
            Assert.That(database.SharedSchema.Tables["purchases"].Columns!.Select(c => c.Name), Has.No.Member("extra"));
        }
    }

    /// <summary>
    /// An ordinary DDL transaction while an edition is <c>Active</c>. Changes of relations that the migration did not
    /// touch commit together, and both editions see them. A change of a migrated relation is refused at its statement,
    /// and the transaction publishes none of its changes. The completion then keeps what the transaction made.
    /// </summary>
    [Test]
    public async Task DdlTransaction_WhileAnEditionIsActive_CommitsOnOtherRelations_AndIsRefusedOnAMigratedOne()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases");

        async Task RunDdlTransaction(params string[] statements)
        {
            KvTransaction tx = await database.Transactions.BeginAsync();
            tx.MarkSessionOwned();
            try
            {
                foreach (string sql in statements)
                    await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null));

                await database.Transactions.CommitAsync(tx);
            }
            finally
            {
                await database.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }

        await RunDdlTransaction(
            "ALTER TABLE notes ADD COLUMN author string NULL",
            "CREATE TABLE tags (id int64 PRIMARY KEY, label string NULL)");

        await WriteAs(executor, database, db + "@base", "INSERT INTO tags (id, label) VALUES (1, 'a')");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO notes (id, body, author) VALUES (1, 'b', 'c')");
        Assert.AreEqual("a", (await QueryAs(executor, database, db + "@v1", "SELECT label FROM tags WHERE id = 1")).Single()["label"].StrValue);
        Assert.AreEqual("c", (await QueryAs(executor, database, db + "@base", "SELECT author FROM notes WHERE id = 1")).Single()["author"].StrValue);

        CamusDBException refused = await Refused(() => RunDdlTransaction(
            "CREATE TABLE labels (id int64 PRIMARY KEY)",
            "ALTER TABLE purchases ADD COLUMN note string NULL"));
        Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, refused.Code);
        Assert.IsFalse(database.SharedSchema.Tables.ContainsKey("labels"), "the refused transaction publishes nothing");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        Assert.That(database.SharedSchema.Tables.Keys, Is.SupersetOf(new[] { "purchases", "notes", "tags" }));
        Assert.That(database.SharedSchema.Tables["notes"].Columns!.Select(c => c.Name), Has.Member("author"));
        Assert.AreEqual("a", (await QueryAs(executor, database, db, "SELECT label FROM tags WHERE id = 1")).Single()["label"].StrValue);
    }

    private static bool IsRetryable(string code) =>
        code is CamusDBErrorCodes.TransactionConflict or CamusDBErrorCodes.TransactionMustRetry or CamusDBErrorCodes.SchemaCatchingUp;

    /// <summary>A write of a client that runs its transaction again on a retryable refusal; true when it committed.</summary>
    private static async Task<bool> WriteRetryingAsync(CommandExecutor executor, DatabaseDescriptor database, string name, string sql)
    {
        for (int attempt = 0; attempt < 50; attempt++)
        {
            try
            {
                await WriteAs(executor, database, name, sql);
                return true;
            }
            catch (CamusDBException e) when (IsRetryable(e.Code))
            {
                await Task.Delay(50);
            }
        }

        return false;
    }
}
