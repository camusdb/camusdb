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
/// What the tests of the view pin share: a database with a view over a literal, a view over that
/// view, a table, and a view over the table that can be written through.
/// </summary>
internal abstract class ViewDefinitionPinTest : BaseTest
{
    protected static readonly TimeSpan StatementLimit = TimeSpan.FromSeconds(60);

    protected static async Task<KvTransaction> BeginSessionAsync(DatabaseDescriptor database)
    {
        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted);
        tx.MarkSessionOwned();
        return tx;
    }

    protected static Task Ddl(CommandExecutor executor, KvTransaction tx, string dbname, string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));

    protected static Task Write(CommandExecutor executor, KvTransaction tx, string dbname, string sql) =>
        executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

    protected static async Task<List<Dictionary<string, ColumnValue>>> QueryAsync(
        CommandExecutor executor, KvTransaction tx, string dbname, string sql)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

        List<Dictionary<string, ColumnValue>> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(new Dictionary<string, ColumnValue>(row.Row));

        return rows;
    }

    protected static async Task AutocommitAsync(CommandExecutor executor, DatabaseDescriptor database, string sql, bool ddl)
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

    protected static async Task<string?> ListOfAsync(CommandExecutor executor, DatabaseDescriptor database, string view)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            return (await QueryAsync(executor, tx, database.Name, $"SELECT l FROM {view}")).Single()["l"].StrValue;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    protected static async Task<int> CountRowsAsync(CommandExecutor executor, DatabaseDescriptor database)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            return (await QueryAsync(executor, tx, database.Name, "SELECT id FROM items")).Count;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    protected async Task<(DatabaseDescriptor Database, CommandExecutor Executor)> CreateSeededDatabaseAsync()
    {
        CommandExecutor executor = CreateCommandExecutor(Options);
        string name = "vp" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: name, ifNotExists: false));
        TrackDatabase(name, executor);

        await AutocommitAsync(executor, database, "CREATE TABLE items (id int64 PRIMARY KEY)", ddl: true);
        await AutocommitAsync(executor, database, "CREATE VIEW chain AS SELECT 'a' AS l", ddl: true);
        await AutocommitAsync(executor, database, "CREATE VIEW over_chain AS SELECT l FROM chain", ddl: true);
        await AutocommitAsync(executor, database, "CREATE VIEW other AS SELECT 'x' AS l", ddl: true);
        await AutocommitAsync(executor, database, "CREATE VIEW items_v AS SELECT id FROM items", ddl: true);

        return (database, executor);
    }

    protected static async Task<CamusDBException> RefusalOfAsync(Task statement, string what)
    {
        try
        {
            await statement.WaitAsync(StatementLimit);
        }
        catch (CamusDBException ex)
        {
            return ex;
        }

        Assert.Fail($"{what} must be refused: another transaction changed a view after this one read it");
        throw new InvalidOperationException("unreachable");
    }
}

/// <summary>
/// The pin of a view that a statement read. A view expands into a derived table before the statement
/// binds, so only this pin orders a transaction that reads a view against another one that changes it.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestViewDefinitionPins : ViewDefinitionPinTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { TransactionalDdlEnabled = true, CoordinatorJobSweepIntervalMs = 0 };

    /// <summary>
    /// Two transactions read the list in a view and each replaces the view with the list plus its own
    /// entry. The second one's first schema statement must be refused, whether it ran after the first
    /// one committed or waited for its DDL lock: its new body would drop the first one's entry. The
    /// retry from BEGIN reads the committed list and keeps it.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task FirstSchemaStatement_IsRefused_WhenAViewTheTransactionReadWasReplaced(bool waitsForTheDdlLock)
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction reader = await BeginSessionAsync(database);
        KvTransaction holder = await BeginSessionAsync(database);

        try
        {
            Assert.AreEqual("a", (await QueryAsync(executor, reader, db, "SELECT l FROM chain")).Single()["l"].StrValue);
            Assert.AreEqual("a", (await QueryAsync(executor, holder, db, "SELECT l FROM chain")).Single()["l"].StrValue);

            await Ddl(executor, holder, db, "COMMENT ON TABLE items IS 'holder'");
            await Ddl(executor, holder, db, "CREATE OR REPLACE VIEW chain AS SELECT 'a,holder' AS l");

            Task first;

            if (waitsForTheDdlLock)
            {
                first = Task.Run(() => Ddl(executor, reader, db, "COMMENT ON TABLE items IS 'reader'"));

                await Task.Delay(500);
                Assert.IsFalse(first.IsCompleted, "the first schema statement waits for the DDL lock of the other transaction");

                await database.Transactions.CommitAsync(holder);
            }
            else
            {
                await database.Transactions.CommitAsync(holder);

                first = Ddl(executor, reader, db, "COMMENT ON TABLE items IS 'reader'");
            }

            CamusDBException refusal = await RefusalOfAsync(first, "The schema statement");
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refusal.Code, refusal.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
            await database.Transactions.RollbackIfNotCompletedAsync(holder);
        }

        KvTransaction retry = await BeginSessionAsync(database);
        try
        {
            string? list = (await QueryAsync(executor, retry, db, "SELECT l FROM chain")).Single()["l"].StrValue;

            await Ddl(executor, retry, db, "COMMENT ON TABLE items IS 'retry'");
            await Ddl(executor, retry, db, $"CREATE OR REPLACE VIEW chain AS SELECT '{list},retry' AS l");
            await database.Transactions.CommitAsync(retry);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(retry);
        }

        Assert.AreEqual("a,holder,retry", await ListOfAsync(executor, database, "chain"));
    }

    /// <summary>
    /// A transaction reads a view and writes a table. Its commit is refused when the view changed in
    /// between: replaced, renamed, dropped and created again under the same name, or given a comment;
    /// by one statement or by the change set of a transaction.
    /// </summary>
    [TestCase("CREATE OR REPLACE VIEW chain AS SELECT 'b' AS l", false)]
    [TestCase("CREATE OR REPLACE VIEW chain AS SELECT 'b' AS l", true)]
    [TestCase("ALTER VIEW chain RENAME TO chain_renamed", false)]
    [TestCase("ALTER VIEW chain RENAME TO chain_renamed", true)]
    [TestCase("DROP VIEW chain CASCADE; CREATE VIEW chain AS SELECT 'a' AS l", false)]
    [TestCase("COMMENT ON VIEW chain IS 'changed'", true)]
    public async Task Commit_IsRefused_WhenAViewTheTransactionReadChanged(string change, bool changeInTransaction)
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction reader = await BeginSessionAsync(database);

        try
        {
            Assert.AreEqual(1, (await QueryAsync(executor, reader, db, "SELECT l FROM chain")).Count);
            await Write(executor, reader, db, "INSERT INTO items (id) VALUES (1)");

            await ChangeAsync(executor, database, change, changeInTransaction);

            CamusDBException refusal = await RefusalOfAsync(database.Transactions.CommitAsync(reader), "The commit");
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refusal.Code, refusal.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }

        Assert.AreEqual(0, await CountRowsAsync(executor, database), "the refused transaction left no row");
    }

    /// <summary>
    /// The pin covers a view named inside the body of the view that the statement names.
    /// </summary>
    [Test]
    public async Task Commit_IsRefused_WhenAViewUnderTheViewItReadChanged()
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction reader = await BeginSessionAsync(database);

        try
        {
            Assert.AreEqual("a", (await QueryAsync(executor, reader, db, "SELECT l FROM over_chain")).Single()["l"].StrValue);
            await Write(executor, reader, db, "INSERT INTO items (id) VALUES (1)");

            await ChangeAsync(executor, database, "CREATE OR REPLACE VIEW chain AS SELECT 'b' AS l", inTransaction: true);

            CamusDBException refusal = await RefusalOfAsync(database.Transactions.CommitAsync(reader), "The commit");
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refusal.Code, refusal.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }

        Assert.AreEqual(0, await CountRowsAsync(executor, database), "the refused transaction left no row");
    }

    /// <summary>
    /// A write that reads a view, or goes through one, pins it as a SELECT does.
    /// </summary>
    [TestCase("INSERT INTO items (id) SELECT 7 FROM chain", "CREATE OR REPLACE VIEW chain AS SELECT 'b' AS l")]
    [TestCase("INSERT INTO items_v (id) VALUES (7)", "CREATE OR REPLACE VIEW items_v AS SELECT id FROM items WHERE id > 0")]
    public async Task Commit_IsRefused_WhenAViewAWriteUsedChanged(string write, string change)
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction writer = await BeginSessionAsync(database);

        try
        {
            await Write(executor, writer, db, write);

            await ChangeAsync(executor, database, change, inTransaction: true);

            CamusDBException refusal = await RefusalOfAsync(database.Transactions.CommitAsync(writer), "The commit");
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refusal.Code, refusal.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(writer);
        }

        Assert.AreEqual(0, await CountRowsAsync(executor, database), "the refused transaction left no row");
    }

    /// <summary>
    /// A second read of a view that changed since the first read of the same transaction is refused
    /// at the statement.
    /// </summary>
    [Test]
    public async Task SecondRead_IsRefused_WhenTheViewChangedSinceTheFirst()
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction reader = await BeginSessionAsync(database);

        try
        {
            Assert.AreEqual(1, (await QueryAsync(executor, reader, db, "SELECT l FROM chain")).Count);

            await ChangeAsync(executor, database, "CREATE OR REPLACE VIEW chain AS SELECT 'b' AS l", inTransaction: true);

            CamusDBException refusal = await RefusalOfAsync(QueryAsync(executor, reader, db, "SELECT l FROM chain"), "The second read");
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refusal.Code, refusal.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }
    }

    /// <summary>
    /// The transaction's own change of a view it read does not refuse it: it reads the view, replaces
    /// it, reads it again, renames it, writes a row and commits.
    /// </summary>
    [Test]
    public async Task Commit_IsNotRefused_ByTheTransactionsOwnChangesOfAViewItRead()
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction tx = await BeginSessionAsync(database);

        try
        {
            Assert.AreEqual("a", (await QueryAsync(executor, tx, db, "SELECT l FROM over_chain")).Single()["l"].StrValue);

            await Ddl(executor, tx, db, "CREATE OR REPLACE VIEW chain AS SELECT 'a,own' AS l");
            Assert.AreEqual("a,own", (await QueryAsync(executor, tx, db, "SELECT l FROM over_chain")).Single()["l"].StrValue);

            await Ddl(executor, tx, db, "CREATE VIEW fresh AS SELECT l FROM chain");
            Assert.AreEqual("a,own", (await QueryAsync(executor, tx, db, "SELECT l FROM fresh")).Single()["l"].StrValue);

            await Ddl(executor, tx, db, "ALTER VIEW other RENAME TO other_renamed");
            await Write(executor, tx, db, "INSERT INTO items (id) VALUES (1)");

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual("a,own", await ListOfAsync(executor, database, "fresh"));
        Assert.AreEqual(1, await CountRowsAsync(executor, database));
    }

    /// <summary>
    /// A change of a view the transaction did not read leaves its commit alone.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task Commit_IsNotRefused_ByAChangeOfAnotherView(bool changeInTransaction)
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction reader = await BeginSessionAsync(database);

        try
        {
            Assert.AreEqual(1, (await QueryAsync(executor, reader, db, "SELECT l FROM over_chain")).Count);
            await Write(executor, reader, db, "INSERT INTO items (id) VALUES (1)");

            await ChangeAsync(executor, database, "CREATE OR REPLACE VIEW other AS SELECT 'y' AS l", changeInTransaction);

            await database.Transactions.CommitAsync(reader);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }

        Assert.AreEqual(1, await CountRowsAsync(executor, database));
    }

    /// <summary>Runs the statements of <paramref name="change"/>, split at ';', in one transaction or one by one.</summary>
    private static async Task ChangeAsync(CommandExecutor executor, DatabaseDescriptor database, string change, bool inTransaction)
    {
        string[] statements = change.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        if (!inTransaction)
        {
            foreach (string statement in statements)
                await AutocommitAsync(executor, database, statement, ddl: true);

            return;
        }

        KvTransaction changer = await BeginSessionAsync(database);
        try
        {
            foreach (string statement in statements)
                await Ddl(executor, changer, database.Name, statement);

            await database.Transactions.CommitAsync(changer);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(changer);
        }
    }
}

/// <summary>
/// With transactional DDL off a view read takes no pin: a schema statement inside a transaction
/// commits apart from it, so a pin would refuse the transaction for its own change.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestViewDefinitionPinsWithoutTransactionalDdl : ViewDefinitionPinTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { TransactionalDdlEnabled = false, CoordinatorJobSweepIntervalMs = 0 };

    [Test]
    public async Task Commit_IsNotRefused_ByTheTransactionsOwnReplaceOfAViewItRead()
    {
        (DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededDatabaseAsync();
        string db = database.Name;

        KvTransaction tx = await BeginSessionAsync(database);

        try
        {
            Assert.AreEqual(1, (await QueryAsync(executor, tx, db, "SELECT l FROM chain")).Count);

            await Ddl(executor, tx, db, "CREATE OR REPLACE VIEW chain AS SELECT 'a,own' AS l");
            await Write(executor, tx, db, "INSERT INTO items (id) VALUES (1)");

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual("a,own", await ListOfAsync(executor, database, "chain"));
        Assert.AreEqual(1, await CountRowsAsync(executor, database));
    }
}
