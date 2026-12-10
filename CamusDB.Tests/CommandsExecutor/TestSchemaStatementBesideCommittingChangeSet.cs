/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A staged schema statement outside a transaction runs on a table beside a DDL transaction that commits a
/// change of the same table. The DDL lock keeps the two apart, but a statement that lost the lock, or one that
/// runs with no lock, meets the change set while it is pending. The tests drive the statement through the
/// ticket API, which takes no DDL lock.
///
/// <para>The publish of the change set needs the DDL gate of the node. A statement that waited for the
/// change set while it held the gate stopped the publish, and the resolver behind it, until the statement's
/// own wait gave up after the resolver delay plus 15 s. When that happened after the drop of an index, the
/// statement answered the retryable <c>CADB0504</c> for an index it had dropped.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSchemaStatementBesideCommittingChangeSet : BaseTest
{
    /// <summary>
    /// Long enough that a commit that publishes in time is not mistaken for the resolver's work, and short
    /// enough that a stalled commit fails the test in seconds rather than in minutes.
    /// </summary>
    private const int ResolveAfterMs = 4_000;

    private static readonly TimeSpan Bound = TimeSpan.FromMilliseconds(ResolveAfterMs);

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with
        {
            TransactionalDdlEnabled = true,
            TransactionalDdlResolveAfterMs = ResolveAfterMs,
            CoordinatorJobSweepIntervalMs = 0,
        };

    private static async Task<KvTransaction> BeginSessionAsync(KvTransactionsManager transactions)
    {
        KvTransaction tx = await transactions.BeginAsync();
        tx.MarkSessionOwned();
        return tx;
    }

    private static Task Ddl(CommandExecutor executor, KvTransaction tx, string dbname, string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));

    private static async Task ExecuteOutsideAsync(CommandExecutor executor, DatabaseDescriptor database, string sql, bool ddl)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            if (ddl)
                await Ddl(executor, tx, database.Name, sql);
            else
                await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, database.Name, sql, null));

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task CreateTableAsync(CommandExecutor executor, DatabaseDescriptor database)
    {
        await ExecuteOutsideAsync(executor, database, "CREATE TABLE t (id int64 PRIMARY KEY, owner int64)", ddl: true);
        await ExecuteOutsideAsync(executor, database, "INSERT INTO t (id, owner) VALUES (1, 10), (2, 20), (3, 30)", ddl: false);
        await ExecuteOutsideAsync(executor, database, "CREATE INDEX t_owner ON t (owner)", ddl: true);
    }

    private static bool HasPublicIndex(DatabaseDescriptor database, string indexName) =>
        database.Schema.Tables["t"].Indexes?.Exists(i => i.Name == indexName && i.State == SchemaElementState.Public) == true;

    private static bool HasIndex(DatabaseDescriptor database, string indexName) =>
        database.Schema.Tables["t"].Indexes?.Exists(i => i.Name == indexName) == true;

    /// <summary>
    /// Stops the commit of <paramref name="tx"/> once its rows are committed and before its publish, which is
    /// the window in which the change set is pending and nothing holds the DDL gate.
    /// </summary>
    private static (TaskCompletionSource RowsCommitted, TaskCompletionSource Release) StopAfterRowsCommitted(KvTransaction tx)
    {
        TaskCompletionSource rowsCommitted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        ((TransactionSchemaOverlay)tx.SchemaChanges!).Committer.TestAtStep = async step =>
        {
            if (step != ChangeSetStep.RowsCommitted)
                return;

            rowsCommitted.TrySetResult();
            await release.Task;
        };

        return (rowsCommitted, release);
    }

    /// <summary>
    /// The statement opened the table before the change set was announced, and enters the DDL gate after the
    /// rows of the transaction are committed. It must wait for the publish without the gate: the publish needs
    /// it. The commit then publishes on its own, well before the resolver could, and the statement runs on the
    /// published schema.
    /// </summary>
    [TestCase("DROP INDEX")]
    [TestCase("CREATE INDEX")]
    public async Task StatementThatEntersTheGateWhileAChangeSetOfItsTableIsPending_LetsTheCommitPublish(string statement)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateTableAsync(executor, database);

        KvTransaction tx = await BeginSessionAsync(database.Transactions);
        await Ddl(executor, tx, dbname, "ALTER TABLE t ADD COLUMN extra int64");

        bool drop = statement == "DROP INDEX";

        TaskCompletionSource atGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource enterGate = new(TaskCreationOptions.RunContinuationsAsynchronously);

        Func<Task> beforeGate = async () =>
        {
            atGate.TrySetResult();
            await enterGate.Task;
        };

        if (drop)
            executor.TestInterceptBeforeIndexDropGate = beforeGate;
        else
            executor.TestInterceptBeforeAddIndexGate = beforeGate;

        try
        {
            AlterIndexTicket ticket = drop
                ? new(dbname, "t", "t_owner", [], AlterIndexOperation.DropIndex)
                : new(dbname, "t", "t_owner2", [new ColumnIndexInfo("owner", OrderType.Ascending)], AlterIndexOperation.AddIndex);

            Task<bool> alter = Task.Run(() => executor.AlterIndex(ticket));
            await atGate.Task.WaitAsync(TimeSpan.FromSeconds(30));

            (TaskCompletionSource rowsCommitted, TaskCompletionSource release) = StopAfterRowsCommitted(tx);
            Task commit = Task.Run(() => database.Transactions.CommitAsync(tx));
            await rowsCommitted.Task.WaitAsync(TimeSpan.FromSeconds(30));

            Assert.IsNotNull(database.Schema.PendingChangeSet, "the change set is pending while the statement enters the gate");

            enterGate.TrySetResult();

            // Time for the statement to enter the gate and reach the change set.
            await Task.Delay(300);

            Stopwatch publish = Stopwatch.StartNew();
            release.TrySetResult();

            await commit.WaitAsync(TimeSpan.FromSeconds(60));
            publish.Stop();

            bool altered = await alter.WaitAsync(TimeSpan.FromSeconds(60));

            Assert.Less(publish.Elapsed, Bound, "the commit published without waiting for the statement or the resolver");
            Assert.IsTrue(altered);
            Assert.IsNull(database.Schema.PendingChangeSet);
            Assert.IsTrue(database.Schema.Tables["t"].Columns!.Exists(c => c.Name == "extra"), "the transaction's column is published");

            if (drop)
                Assert.IsFalse(HasIndex(database, "t_owner"), "the statement answered success and the index is gone");
            else
                Assert.IsTrue(HasPublicIndex(database, "t_owner2"), "the statement answered success and the index is public");
        }
        finally
        {
            executor.TestInterceptBeforeIndexDropGate = null;
            executor.TestInterceptBeforeAddIndexGate = null;
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>
    /// A transaction announces a change set that affects the table while a <c>DROP INDEX</c> steps the index
    /// down: the drop releases the gate between its steps, and the transaction creates a table whose foreign
    /// key references the table, which needs no gate on it. After its last step the drop opens the table again
    /// to load its descriptor. That open must neither wait for the change set, whose publish needs the gate
    /// the drop holds, nor refuse the statement: the index is gone by then.
    /// </summary>
    [Test]
    public async Task DropIndexThatMeetsAPendingChangeSetAfterItsLastStep_AnswersSuccess_AndTheCommitPublishes()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateTableAsync(executor, database);

        KvTransaction tx = await BeginSessionAsync(database.Transactions);
        Task? commit = null;
        TaskCompletionSource? release = null;
        TaskCompletionSource announced = new(TaskCreationOptions.RunContinuationsAsynchronously);

        executor.TestInterceptAfterIndexDropStep = async state =>
        {
            if (state != SchemaElementState.Absent || commit is not null)
                return;

            await Ddl(executor, tx, dbname, "CREATE TABLE child (id int64 PRIMARY KEY, t_id int64 REFERENCES t (id))");

            (TaskCompletionSource rowsCommitted, TaskCompletionSource stopped) = StopAfterRowsCommitted(tx);
            release = stopped;
            commit = Task.Run(() => database.Transactions.CommitAsync(tx));
            await rowsCommitted.Task.WaitAsync(TimeSpan.FromSeconds(30));

            announced.TrySetResult();
        };

        try
        {
            Task<bool> drop = Task.Run(() => executor.AlterIndex(new AlterIndexTicket(dbname, "t", "t_owner", [], AlterIndexOperation.DropIndex)));
            await announced.Task.WaitAsync(TimeSpan.FromSeconds(30));

            Assert.IsTrue(database.Schema.PendingChangeSet?.Affects(database.Schema.Tables["t"].Id), "the change set affects the table through the foreign key");

            // Time for the drop to finish and reach the open of the table.
            await Task.Delay(300);

            Stopwatch publish = Stopwatch.StartNew();
            release!.TrySetResult();

            await commit!.WaitAsync(TimeSpan.FromSeconds(60));
            publish.Stop();

            bool dropped = await drop.WaitAsync(TimeSpan.FromSeconds(60));

            Assert.Less(publish.Elapsed, Bound, "the commit published without waiting for the drop or the resolver");
            Assert.IsTrue(dropped, "the drop answers success");
            Assert.IsFalse(HasIndex(database, "t_owner"), "and the index is gone");
            Assert.IsNull(database.Schema.PendingChangeSet);
            Assert.IsTrue(database.Schema.Tables["child"].ForeignKeys?.Any() == true, "the transaction's table is published with its foreign key");
        }
        finally
        {
            executor.TestInterceptAfterIndexDropStep = null;
            release?.TrySetResult();
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }
}
