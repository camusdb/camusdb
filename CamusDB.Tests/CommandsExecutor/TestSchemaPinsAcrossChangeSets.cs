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
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.Core.Transactions.Models;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The schema pin of a read against a change of the table that another transaction commits as a change
/// set. The publish of a change set gives each table it changes a new schema object, so a pin that only
/// watched the object the read was planned with would never see that change.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSchemaPinsAcrossChangeSets : BaseTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { TransactionalDdlEnabled = true, CoordinatorJobSweepIntervalMs = 0 };

    private static readonly TimeSpan StatementLimit = TimeSpan.FromSeconds(60);

    private static async Task<KvTransaction> BeginSessionAsync(DatabaseDescriptor database, CamusIsolationLevel isolation)
    {
        KvTransaction tx = await database.Transactions.BeginAsync(isolation);
        tx.MarkSessionOwned();
        return tx;
    }

    private static Task Ddl(CommandExecutor executor, KvTransaction tx, string dbname, string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));

    private static Task Write(CommandExecutor executor, KvTransaction tx, string dbname, string sql) =>
        executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

    private static async Task<List<Dictionary<string, ColumnValue>>> QueryAsync(
        CommandExecutor executor, KvTransaction tx, string dbname, string sql)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

        List<Dictionary<string, ColumnValue>> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(new Dictionary<string, ColumnValue>(row.Row));

        return rows;
    }

    private static async Task AutocommitAsync(CommandExecutor executor, DatabaseDescriptor database, string sql, bool ddl)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            if (ddl)
                await Ddl(executor, tx, database.Name, sql);
            else
                await Write(executor, tx, database.Name, sql);

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private async Task<(DatabaseDescriptor Database, CommandExecutor Executor)> CreateSeededDatabaseAsync()
    {
        CommandExecutor executor = CreateCommandExecutor(Options);
        string name = "sp" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: name, ifNotExists: false));
        TrackDatabase(name, executor);

        await AutocommitAsync(executor, database, "CREATE TABLE chain (id int64 PRIMARY KEY, a int64 NULL)", ddl: true);
        await AutocommitAsync(executor, database, "INSERT INTO chain (id, a) VALUES (0, 1)", ddl: false);
        await AutocommitAsync(executor, database, "CREATE TABLE notes (id int64 PRIMARY KEY)", ddl: true);

        return (database, executor);
    }

    private static string[] ColumnNames(DatabaseDescriptor database, string table) =>
        database.Schema.Tables[table].Columns!.Select(c => c.Name).ToArray();

    private static async Task<CamusDBException> RefusalOfAsync(Task statement, string what)
    {
        try
        {
            await statement.WaitAsync(StatementLimit);
        }
        catch (CamusDBException ex)
        {
            return ex;
        }

        Assert.Fail($"{what} must be refused: another transaction changed the table after this one read it");
        throw new InvalidOperationException("unreachable");
    }

    /// <summary>
    /// A transaction reads a table and then sends its first schema statement, which waits for the DDL
    /// lock. The holder of the lock changes that table and commits. The statement that waited must be
    /// refused: it would add its column to a layout the transaction's read never saw.
    /// </summary>
    [TestCase(CamusIsolationLevel.ReadCommitted, "ALTER TABLE chain ADD COLUMN b int64 NULL")]
    [TestCase(CamusIsolationLevel.Serializable, "ALTER TABLE chain ADD COLUMN b int64 NULL")]
    [TestCase(CamusIsolationLevel.ReadCommitted, "ALTER TABLE chain DROP COLUMN a")]
    public async Task FirstSchemaStatement_ThatWaitedForTheDdlLock_IsRefused_WhenTheHolderChangedATableItRead(
        CamusIsolationLevel isolation, string holderChange)
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction reader = await BeginSessionAsync(database, isolation);
        KvTransaction holder = await BeginSessionAsync(database, isolation);

        try
        {
            Assert.AreEqual(1, (await QueryAsync(executor, reader, db, "SELECT * FROM chain WHERE id = 0")).Count);

            await Ddl(executor, holder, db, holderChange);

            Task waiting = Task.Run(() => Ddl(executor, reader, db, "ALTER TABLE chain ADD COLUMN c int64 NULL"));

            await Task.Delay(500);
            Assert.IsFalse(waiting.IsCompleted, "the first schema statement waits for the DDL lock of the other transaction");

            await database.Transactions.CommitAsync(holder);

            CamusDBException refusal = await RefusalOfAsync(waiting, "The schema statement");
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refusal.Code, refusal.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
            await database.Transactions.RollbackIfNotCompletedAsync(holder);
        }

        // The retry from BEGIN reads the new layout and adds its column after it.
        KvTransaction retry = await BeginSessionAsync(database, isolation);
        try
        {
            await QueryAsync(executor, retry, db, "SELECT * FROM chain WHERE id = 0");
            await Ddl(executor, retry, db, "ALTER TABLE chain ADD COLUMN c int64 NULL");
            await database.Transactions.CommitAsync(retry);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(retry);
        }

        Assert.AreEqual("c", ColumnNames(database, "chain")[^1]);
    }

    /// <summary>
    /// A transaction reads a table and writes another one. A change of the table it read commits in
    /// between. Its commit is refused whether that change came as one statement, which changes the
    /// schema object in place, or as the change set of a transaction, which replaces the object.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task Commit_IsRefused_WhenATableTheTransactionReadChanged(bool changeInTransaction)
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction reader = await BeginSessionAsync(database, CamusIsolationLevel.ReadCommitted);

        try
        {
            Assert.AreEqual(1, (await QueryAsync(executor, reader, db, "SELECT * FROM chain WHERE id = 0")).Count);
            await Write(executor, reader, db, "INSERT INTO notes (id) VALUES (1)");

            if (changeInTransaction)
            {
                KvTransaction changer = await BeginSessionAsync(database, CamusIsolationLevel.ReadCommitted);
                try
                {
                    await Ddl(executor, changer, db, "ALTER TABLE chain ADD COLUMN b int64 NULL");
                    await database.Transactions.CommitAsync(changer);
                }
                finally
                {
                    await database.Transactions.RollbackIfNotCompletedAsync(changer);
                }
            }
            else
            {
                await AutocommitAsync(executor, database, "ALTER TABLE chain ADD COLUMN b int64 NULL", ddl: true);
            }

            CamusDBException refusal = await RefusalOfAsync(database.Transactions.CommitAsync(reader), "The commit");
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refusal.Code, refusal.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }

        KvTransaction check = await database.Transactions.BeginAsync();
        try
        {
            Assert.AreEqual(0, (await QueryAsync(executor, check, db, "SELECT id FROM notes")).Count, "the refused transaction left no row");
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(check);
        }
    }

    /// <summary>
    /// A change set that changes another table leaves the pin alone: the transaction that read
    /// <c>chain</c> commits after a change set that only touched <c>notes</c>.
    /// </summary>
    [Test]
    public async Task Commit_IsNotRefused_ByAChangeSetOfAnotherTable()
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction reader = await BeginSessionAsync(database, CamusIsolationLevel.ReadCommitted);

        try
        {
            await QueryAsync(executor, reader, db, "SELECT * FROM chain WHERE id = 0");
            await Write(executor, reader, db, "UPDATE chain SET a = 2 WHERE id = 0");

            KvTransaction changer = await BeginSessionAsync(database, CamusIsolationLevel.ReadCommitted);
            try
            {
                await Ddl(executor, changer, db, "ALTER TABLE notes ADD COLUMN body string NULL");
                await database.Transactions.CommitAsync(changer);
            }
            finally
            {
                await database.Transactions.RollbackIfNotCompletedAsync(changer);
            }

            await database.Transactions.CommitAsync(reader);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }
    }
}
