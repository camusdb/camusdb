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
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Statements that start before an edition block commits and bind their tables, or read their first row, after it. The
/// commit gives the shared schema the names and the columns of the new edition. A statement of the previous edition, or
/// with no edition, must still read the previous edition. It never gives the columns of the new edition.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private const string TotalToQuarters =
        "ALTER TABLE orders ALTER COLUMN total TYPE FLOAT64 USING (CAST(total AS float64) / 4) DOWN USING (CAST(total * 4 AS int64))";

    /// <summary>Runs <paramref name="statements"/> in an edition block that stays open.</summary>
    private static async Task<KvTransaction> OpenBlock(CommandExecutor executor, DatabaseDescriptor database, string edition, params string[] statements)
    {
        KvTransaction block = await database.Transactions.BeginAsync();
        block.MarkSessionOwned();

        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(block, database.Name, $"BEGIN EDITION '{edition}'", null));
        foreach (string sql in statements)
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(block, database.Name, sql, null));

        return block;
    }

    /// <summary>
    /// Commits <paramref name="block"/> and holds the commit after this node applied the announcement, so the
    /// statements that <paramref name="whileHeld"/> starts meet the pending change set. The publish follows once the
    /// statements had time to reach their wait.
    /// </summary>
    private static async Task CommitHeldAtTheAnnouncement(DatabaseDescriptor database, KvTransaction block, Action whileHeld)
    {
        TaskCompletionSource announced = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        ((TransactionSchemaOverlay)block.SchemaChanges!).Committer.TestAtStep = async step =>
        {
            if (step != ChangeSetStep.Announced)
                return;

            announced.TrySetResult();
            await release.Task;
        };

        try
        {
            Task commit = database.Transactions.CommitAsync(block);
            await announced.Task.WaitAsync(TimeSpan.FromSeconds(30));
            whileHeld();
            await Task.Delay(300);
            release.TrySetResult();
            await commit.WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            release.TrySetResult();
        }
    }

    /// <summary>
    /// The fault this test covers: the cursor of the SELECT found, at its first row, that a change set was published
    /// since it planned, and planned again against the shared schema. Through a table that the block renamed it
    /// failed with <c>CADB0011</c>; through a view it gave the column of the new edition (2.5 for the stored 10).
    /// </summary>
    [Test]
    public async Task Select_PlannedBeforeTheCommit_ReadsThePreviousEdition(
        [Values("", "@base")] string edition, [Values("orders", "totals")] string from, [Values] bool beforeTheFirstMigration)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE VIEW totals AS SELECT id, total FROM orders");

        KvTransaction block = await OpenBlock(executor, database, "v1", TotalToQuarters, "ALTER TABLE orders RENAME TO purchases");

        if (beforeTheFirstMigration)
            EditionScope.TestForgetMigrations();

        KvTransaction reader = await database.Transactions.BeginAsync();
        List<Dictionary<string, ColumnValue>> rows = [];
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, db + edition, $"SELECT id, total FROM {from}", null));

            await database.Transactions.CommitAsync(block);

            await foreach (QueryResultRow row in cursor)
                rows.Add(new Dictionary<string, ColumnValue>(row.Row, StringComparer.OrdinalIgnoreCase));

            await database.Transactions.CommitAsync(reader);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
            await database.Transactions.RollbackIfNotCompletedAsync(block);
        }

        Assert.AreEqual(1, rows.Count);
        Assert.AreEqual(1, rows[0]["id"].LongValue);
        Assert.AreEqual(ColumnType.Integer64, rows[0]["total"].Type);
        Assert.AreEqual(10, rows[0]["total"].LongValue);
    }

    /// <summary>
    /// An open cursor reads its edition to its end: the statement that ends the migration takes the names of one
    /// edition away while the cursor still has rows to decode. The second half of the rows was written after the block
    /// committed, so the cursor meets a layout that it did not read before. The fault this test covers: those rows gave
    /// NULL for the column whose name the statement took away.
    /// </summary>
    [Test]
    public async Task OpenCursor_ReadsItsEditionToTheEnd_WhenTheMigrationEnds(
        [Values("@v1", "@base", "")] string edition, [Values("ROLLBACK EDITION 'v1'", "COMPLETE EDITION 'v1' FORCE")] string end,
        [Values] bool hinted)
    {
        const int rows = 2_000;

        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE INDEX total_idx ON orders (total)");
        await WriteAs(executor, database, db, $"INSERT INTO orders (id, total) VALUES {Values(2, rows / 2)}");

        KvTransaction block = await OpenBlock(executor, database, "v1", TotalToQuarters, "ALTER TABLE orders RENAME COLUMN total TO quarters");
        await database.Transactions.CommitAsync(block);
        await WriteAs(executor, database, db + "@base", $"INSERT INTO orders (id, total) VALUES {Values(rows / 2 + 1, rows)}");

        bool isNew = edition == "@v1";
        string column = isNew ? "quarters" : "total";
        string from = hinted ? $"orders WHERE {column} >= 0" : "orders";

        KvTransaction reader = await database.Transactions.BeginAsync();
        int seen = 0;
        List<string> wrong = [];
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, db + edition, $"SELECT id, {column} FROM {from}", null));

            await foreach (QueryResultRow row in cursor)
            {
                if (++seen == 5)
                    await Ddl(executor, database, $"ALTER DATABASE {db} {end}");

                long total = row.Row["id"].LongValue * 10;

                if (!row.Row.TryGetValue(column, out ColumnValue? value)
                    || (isNew ? value.Type != ColumnType.Float64 || value.FloatValue != total / 4.0 : value.Type != ColumnType.Integer64 || value.LongValue != total))
                    wrong.Add($"row {seen}: {string.Join(", ", row.Row)}");
            }
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }

        Assert.That(wrong, Has.Count.Zero, $"{wrong.Count} of {seen} rows are wrong, first {wrong.FirstOrDefault()}");
        Assert.AreEqual(rows, seen);

        static string Values(int from, int to) => string.Join(",", Enumerable.Range(from, to - from + 1).Select(i => $"({i}, {i * 10})"));
    }

    /// <summary>
    /// The migration ends after the call returned its cursor and before the first row is read. The cursor starts again
    /// in that case, so it gives the rows of its edition, or it is refused because its edition is gone. It never gives
    /// a NULL or a value of the other edition.
    /// </summary>
    [Test]
    public async Task CursorWithNoRowRead_GivesItsEditionOrARefusal_WhenTheMigrationEnds(
        [Values("@v1", "@base", "")] string edition, [Values("ROLLBACK EDITION 'v1'", "COMPLETE EDITION 'v1' FORCE")] string end)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        KvTransaction block = await OpenBlock(executor, database, "v1", TotalToQuarters, "ALTER TABLE orders RENAME COLUMN total TO quarters");
        await database.Transactions.CommitAsync(block);

        bool isNew = edition == "@v1";
        string column = isNew ? "quarters" : "total";

        KvTransaction reader = await database.Transactions.BeginAsync();
        List<Dictionary<string, ColumnValue>> rows = [];
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, db + edition, $"SELECT id, {column} FROM orders", null));

            await Ddl(executor, database, $"ALTER DATABASE {db} {end}");

            await foreach (QueryResultRow row in cursor)
                rows.Add(new Dictionary<string, ColumnValue>(row.Row, StringComparer.OrdinalIgnoreCase));
        }
        catch (CamusDBException refusal)
        {
            TestContext.Out.WriteLine($"{edition} {end}: {refusal.Code} {refusal.Message}");

            bool editionIsGone = end.StartsWith("ROLLBACK", StringComparison.Ordinal) == isNew;
            Assert.IsTrue(editionIsGone, $"{refusal.Code} {refusal.Message}");
            Assert.That(refusal.Code, Is.AnyOf(CamusDBErrorCodes.EditionNotSelectable, CamusDBErrorCodes.UnknownColumn), refusal.Message);
            return;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }

        Assert.AreEqual(1, rows.Count);
        Assert.AreEqual(isNew ? ColumnType.Float64 : ColumnType.Integer64, rows[0][column].Type);
        Assert.AreEqual(10, isNew ? rows[0][column].FloatValue * 4 : rows[0][column].LongValue);
    }

    /// <summary>
    /// A SELECT that waits for the publish of the block while it binds its table, with and without a selection at its
    /// start. The block keeps the name of the table, so a lookup in the shared schema succeeds and gives the column
    /// of the new edition: no error would show the fault.
    /// </summary>
    [Test]
    public async Task Select_ThatWaitsForThePublish_ReadsThePreviousEdition([Values] bool beforeTheFirstMigration)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        KvTransaction block = await OpenBlock(executor, database, "v1", TotalToQuarters);

        List<Task<List<Dictionary<string, ColumnValue>>>> reads = [];
        try
        {
            await CommitHeldAtTheAnnouncement(database, block, () =>
            {
                if (beforeTheFirstMigration)
                    EditionScope.TestForgetMigrations();

                reads.Add(QueryAs(executor, database, db, "SELECT id, total FROM orders"));
                reads.Add(QueryAs(executor, database, db + "@base", "SELECT id, total FROM orders"));
            });

            await Task.WhenAll(reads).WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(block);
        }

        foreach (Task<List<Dictionary<string, ColumnValue>>> read in reads)
        {
            ColumnValue total = (await read).Single()["total"];
            Assert.AreEqual(ColumnType.Integer64, total.Type);
            Assert.AreEqual(10, total.LongValue);
        }
    }

    /// <summary>
    /// A write that started before the first migration of the process has no selection, so nothing can move it to the
    /// previous edition. It must not write the new column as if it had selected the new edition: it is refused with
    /// the code that an autocommit request retries, and the retry writes the value that the previous edition means.
    /// </summary>
    [Test]
    public async Task Write_ThatStartedBeforeTheFirstMigration_IsRefusedAndItsRetryWritesThePreviousEdition([Values] bool renamed)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string[] statements = renamed ? [TotalToQuarters, "ALTER TABLE orders RENAME TO purchases"] : [TotalToQuarters];
        KvTransaction block = await OpenBlock(executor, database, "v1", statements);

        Task<CamusDBException>? insert = null;
        Task<CamusDBException>? typed = null;
        try
        {
            await CommitHeldAtTheAnnouncement(database, block, () =>
            {
                EditionScope.TestForgetMigrations();
                insert = Refused(() => WriteAs(executor, database, db, "INSERT INTO orders (id, total) VALUES (2, 20)"));
                typed = Refused(async () =>
                {
                    KvTransaction tx = await database.Transactions.BeginAsync();
                    try
                    {
                        await executor.Insert(new InsertTicket(tx, db, "orders",
                        [
                            new() { ["id"] = new ColumnValue(ColumnType.Integer64, 3), ["total"] = new ColumnValue(ColumnType.Integer64, 30) }
                        ]));
                        await database.Transactions.CommitAsync(tx);
                    }
                    finally
                    {
                        await database.Transactions.RollbackIfNotCompletedAsync(tx);
                    }
                });
            });

            Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, (await insert!.WaitAsync(TimeSpan.FromSeconds(30))).Code);
            Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, (await typed!.WaitAsync(TimeSpan.FromSeconds(30))).Code);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(block);
        }

        await WriteAs(executor, database, db, "INSERT INTO orders (id, total) VALUES (2, 20)");

        string newName = renamed ? "purchases" : "orders";
        Dictionary<long, double> quarters = (await QueryAs(executor, database, db + "@v1", $"SELECT id, total FROM {newName}"))
            .ToDictionary(r => r["id"].LongValue, r => r["total"].FloatValue);
        Assert.That(quarters, Is.EqualTo(new Dictionary<long, double> { [1] = 2.5, [2] = 5 }));
    }

    /// <summary>
    /// A statement that started before the first migration and reads a table that the migration left alone goes on: both
    /// editions have the same table.
    /// </summary>
    [Test]
    public async Task Write_ToATableThatTheBlockLeftAlone_CommitsAcrossTheFirstMigration()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        KvTransaction block = await OpenBlock(executor, database, "v1", TotalToQuarters);

        KvTransaction writer = await database.Transactions.BeginAsync();
        writer.MarkSessionOwned();
        try
        {
            EditionScope.TestForgetMigrations();
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, db, "INSERT INTO notes (id, body) VALUES (1, 'a')", null));
            await database.Transactions.CommitAsync(block);
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, db, "INSERT INTO notes (id, body) VALUES (2, 'b')", null));
            await database.Transactions.CommitAsync(writer);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(writer);
            await database.Transactions.RollbackIfNotCompletedAsync(block);
        }

        Assert.AreEqual(2, (await QueryAs(executor, database, db + "@v1", "SELECT id FROM notes")).Count);
    }

    /// <summary>
    /// A schema change removes an indexed column after a write found its rows and before it reads them again. The fault
    /// this test covers: a DELETE had chosen its indexes already, found no value for the key of the one that went away,
    /// and answered the internal error, which no client retries. The transaction conflicts with the schema change, and
    /// a replay succeeds.
    /// </summary>
    [Test]
    public async Task WriteWhoseIndexedColumnGoesAway_IsRefusedAsAConflict([Values] bool delete, [Values] bool typed)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "ALTER TABLE orders ADD COLUMN amount int64 NULL");
        await Ddl(executor, database, "CREATE INDEX amount_idx ON orders (amount)");
        await Write(executor, database, "UPDATE orders SET amount = 5 WHERE id = 1");

        async Task DropTheColumn()
        {
            executor.RowDeleterForTests.TestBeforeWriteHook = null;
            executor.RowUpdaterForTests.TestBeforeWriteHook = null;
            await Ddl(executor, database, "DROP INDEX amount_idx ON orders");
            await Ddl(executor, database, "ALTER TABLE orders DROP COLUMN amount");
        }

        // A typed request and a SQL statement have a boundary each.
        async Task RunTyped()
        {
            KvTransaction tx = await database.Transactions.BeginAsync();
            try
            {
                List<QueryFilter> filters = [new("id", "=", new ColumnValue(ColumnType.Integer64, 1L))];
                if (delete)
                    await executor.Delete(new DeleteTicket(tx, db, "orders", null, filters));
                else
                    await executor.Update(new UpdateTicket(tx, db, "orders",
                        new Dictionary<string, ColumnValue> { ["total"] = new(ColumnType.Integer64, 11L) }, null, null, filters, null));

                await database.Transactions.CommitAsync(tx);
            }
            finally
            {
                await database.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }

        Task Run() => typed ? RunTyped() : WriteAs(executor, database, db, delete ? "DELETE FROM orders WHERE id = 1" : "UPDATE orders SET total = 11 WHERE id = 1");

        if (delete)
            executor.RowDeleterForTests.TestBeforeWriteHook = DropTheColumn;
        else
            executor.RowUpdaterForTests.TestBeforeWriteHook = DropTheColumn;

        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, (await Refused(Run)).Code);
        Assert.AreEqual(1, (await Query(executor, database, "SELECT id FROM orders WHERE total = 10")).Count);

        await Run();
        Assert.AreEqual(delete ? 0 : 1, (await Query(executor, database, "SELECT id FROM orders WHERE total = 11")).Count);
    }
}
