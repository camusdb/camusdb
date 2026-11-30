/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Sequences;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A transaction drops a sequence and its node stops right after the publish, before the work after the
/// publish runs. The Kahuna counter of the sequence is outside the transaction, so it must be named by a
/// record that the transaction's commit wrote. After a real restart on the same RocksDB data directory, the
/// sweep of the new node finds that record and deletes the counter.
/// </summary>
// Serial: boots embedded Kahuna nodes on a data directory.
[TestFixture]
[NonParallelizable]
internal sealed class TestChangeSetSequenceDropAcrossARestart
{
    private static readonly TimeSpan Soon = TimeSpan.FromSeconds(60);

    /// <summary>The node before the restart: no sweep, so only the commit starts a run of a record.</summary>
    private static readonly CamusDBOptions BeforeTheRestart = CamusDBOptions.Default with
    {
        CoordinatorJobSweepIntervalMs = 0,
        TransactionalDdlEnabled = true,
    };

    /// <summary>The node after the restart: a short sweep, so a due record runs with no test call.</summary>
    private static readonly CamusDBOptions AfterTheRestart = BeforeTheRestart with { CoordinatorJobSweepIntervalMs = 200 };

    private string dataPath = "";

    private string dbname = "";

    [SetUp]
    public void SetUp()
    {
        dataPath = Path.Combine(Path.GetTempPath(), "camusdb-changeset-seqdrop-" + Guid.NewGuid().ToString("n"));
        Directory.CreateDirectory(dataPath);
        dbname = "csseq" + Guid.NewGuid().ToString("n");
    }

    [TearDown]
    public void TearDown()
    {
        try { Directory.Delete(dataPath, recursive: true); } catch { }
    }

    private async Task Ddl(CommandExecutor executor, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private async Task NonQuery(CommandExecutor executor, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    /// <summary>
    /// A database with table <c>robots</c>, whose <c>serial</c> column owns the sequence <c>robots_n_seq</c>,
    /// and the sequence <c>s</c> that no table owns. Both counters exist.
    /// </summary>
    private async Task SetupAsync(CommandExecutor executor)
    {
        await executor.CreateDatabase(new CreateDatabaseTicket(name: dbname, ifNotExists: false));
        await Ddl(executor, "CREATE TABLE robots (id int64 PRIMARY KEY, name string, n serial)");
        await NonQuery(executor, "INSERT INTO robots (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')");
        await Ddl(executor, "CREATE SEQUENCE s CACHE 1");
        await NonQuery(executor, "INSERT INTO robots (id, name, n) VALUES (4, 'd', nextval('s'))");
    }

    /// <summary>The <c>n</c> value of the row of <c>robots</c> with <paramref name="id"/>.</summary>
    private async Task<long> SerialOfAsync(CommandExecutor executor, long id)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, dbname, $"SELECT n FROM robots WHERE id = {id}", null));

            await foreach (QueryResultRow row in cursor)
                return row.Row["n"].LongValue;

            Assert.Fail($"robots has no row with id {id}");
            return 0;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>A transaction of the session that runs <paramref name="sql"/> and is still open.</summary>
    private async Task<KvTransaction> OpenTransactionWithAsync(CommandExecutor executor, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));

        return tx;
    }

    private static async Task<bool> CounterExistsAsync(DatabaseDescriptor database, string sequenceId)
    {
        (SequenceResponseType type, _) = await database.Kahuna.Kahuna.LocateAndGetSequence(
            MetaKeys.KahunaSequenceName(database.Id, sequenceId), SequenceDurability.Persistent, CancellationToken.None);

        return type == SequenceResponseType.Success;
    }

    /// <summary>Every purge record of the database on disk.</summary>
    private static async Task<List<DeferredPurgeRecord>> PurgeRecordsAsync(DatabaseDescriptor database)
    {
        string prefix = MetaKeys.PurgeKeyPrefix(database.Id);
        List<DeferredPurgeRecord> records = [];

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in database.Kahuna.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, MetaKeys.MetaBucketPrefix(database.Id), null, true, null, true, 1000,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None))
        {
            if (key.StartsWith(prefix, StringComparison.Ordinal) && entry.Value is { Length: > 0 } bytes)
                records.Add(MetaJsonSerializer.Deserialize(bytes, MetaJsonContext.Default.DeferredPurgeRecord));
        }

        return records;
    }

    private static async Task<int> CounterRecordsAsync(DatabaseDescriptor database, string sequenceId) =>
        (await PurgeRecordsAsync(database)).FindAll(record =>
            record.Kind == DeferredPurgeKind.SequenceCounter && string.Equals(record.SequenceId, sequenceId, StringComparison.Ordinal)).Count;

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, string what)
    {
        Stopwatch watch = Stopwatch.StartNew();
        while (!await condition())
        {
            if (watch.Elapsed > Soon)
                Assert.Fail($"Timed out waiting until {what}");

            await Task.Delay(50);
        }
    }

    /// <summary>
    /// The statement drops a sequence inside a transaction, and the commit stops at the publish with a task
    /// that never ends, as a node that stopped right after it. The node is then disposed, and a new node
    /// starts on the same data directory.
    /// </summary>
    [TestCase("DROP TABLE robots FORCE", "robots_n_seq", Description = "a drop without retention takes its owned sequences")]
    [TestCase("ALTER TABLE robots DROP COLUMN n", "robots_n_seq", Description = "a dropped identity column takes its sequence")]
    [TestCase("DROP SEQUENCE s", "s", Description = "a sequence that no table owns")]
    public async Task ADroppedSequenceWhoseNodeStopsAfterThePublish_LosesItsCounterAfterTheRestart(string statement, string sequenceName)
    {
        string sequenceId;
        int recordsBeforeTheRestart;
        Task commit = Task.CompletedTask;
        TaskCompletionSource reachedThePublish = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            await using (StandaloneRocksDbNode first = await StandaloneRocksDbNode.StartAsync(dataPath, BeforeTheRestart))
            {
                await SetupAsync(first.Executor);
                DatabaseDescriptor database = await first.Executor.OpenDatabase(dbname);

                sequenceId = database.Schema.Sequences[sequenceName].Id!;
                Assert.IsTrue(await CounterExistsAsync(database, sequenceId), "the counter exists before the drop");

                KvTransaction tx = await OpenTransactionWithAsync(first.Executor, statement);

                ((TransactionSchemaOverlay)tx.SchemaChanges!).Committer.TestAtStep = step =>
                {
                    if (step != ChangeSetStep.Published)
                        return Task.CompletedTask;

                    reachedThePublish.TrySetResult();
                    return stopped.Task;
                };

                commit = database.Transactions.CommitAsync(tx);
                await reachedThePublish.Task.WaitAsync(Soon);

                Assert.IsFalse(database.Schema.Sequences.ContainsKey(sequenceName), "the publish dropped the sequence");
                Assert.IsTrue(await CounterExistsAsync(database, sequenceId), "the work after the publish did not run");
                recordsBeforeTheRestart = await CounterRecordsAsync(database, sequenceId);
            }

            await using (StandaloneRocksDbNode second = await StandaloneRocksDbNode.StartAsync(dataPath, AfterTheRestart))
            {
                DatabaseDescriptor database = await second.Executor.OpenDatabase(dbname);

                Assert.IsFalse(database.Schema.Sequences.ContainsKey(sequenceName), "the sequence stays dropped");

                await WaitUntilAsync(
                    async () => !await CounterExistsAsync(database, sequenceId) && (await PurgeRecordsAsync(database)).Count == 0,
                    "the sweep of the new node deletes the counter and every record");
            }

            Assert.AreEqual(1, recordsBeforeTheRestart, "the commit wrote one record that names the counter");
        }
        finally
        {
            // The commit of the stopped node can end now: its node is gone, so its work after the publish fails.
            stopped.TrySetException(new ObjectDisposedException("test: the node stopped after the publish"));
        }

        await Task.WhenAny(commit, Task.Delay(TimeSpan.FromSeconds(10)));
        _ = commit.ContinueWith(static ended => ended.Exception, TaskContinuationOptions.OnlyOnFaulted);
    }

    /// <summary>
    /// A rollback of a <c>DROP TABLE … FORCE</c> writes no record and keeps the counter of the owned sequence,
    /// across a restart, and the column draws from it again.
    /// </summary>
    [Test]
    public async Task ADropTableForceThatRollsBack_KeepsTheCounterOfItsSequence_AndWritesNoRecord()
    {
        string sequenceId;

        await using (StandaloneRocksDbNode first = await StandaloneRocksDbNode.StartAsync(dataPath, BeforeTheRestart))
        {
            await SetupAsync(first.Executor);
            DatabaseDescriptor database = await first.Executor.OpenDatabase(dbname);
            sequenceId = database.Schema.Sequences["robots_n_seq"].Id!;

            KvTransaction tx = await OpenTransactionWithAsync(first.Executor, "DROP TABLE robots FORCE");
            await database.Transactions.RollbackAsync(tx);

            Assert.IsTrue(database.Schema.Tables.ContainsKey("robots"), "the rollback keeps the table");
            Assert.IsTrue(await CounterExistsAsync(database, sequenceId), "and the counter of its sequence");
            Assert.AreEqual(0, (await PurgeRecordsAsync(database)).Count, "a rollback writes no record");
        }

        await using StandaloneRocksDbNode second = await StandaloneRocksDbNode.StartAsync(dataPath, AfterTheRestart);
        DatabaseDescriptor reopened = await second.Executor.OpenDatabase(dbname);

        Assert.IsTrue(await CounterExistsAsync(reopened, sequenceId), "the counter is on disk after the restart");

        await NonQuery(second.Executor, "INSERT INTO robots (id, name) VALUES (5, 'e')");
        Assert.Greater(await SerialOfAsync(second.Executor, 5), await SerialOfAsync(second.Executor, 3), "the column draws past the values it issued before");
    }
}
