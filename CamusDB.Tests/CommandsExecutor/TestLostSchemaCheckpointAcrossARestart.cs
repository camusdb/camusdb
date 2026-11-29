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
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A schema change whose checkpoint failed every attempt on a standalone node, and two real restarts. The
/// first restart replays the change from the schema log and writes the full checkpoint after the replay. The
/// second restart loads that checkpoint and skips the log up to its version, so the change must be in the
/// full checkpoint: a created object must be written, and a dropped object's key must be deleted.
/// </summary>
// Serial: boots embedded Kahuna nodes on a data directory.
[TestFixture]
[NonParallelizable]
internal sealed class TestLostSchemaCheckpointAcrossARestart
{
    private static readonly TimeSpan Soon = TimeSpan.FromSeconds(60);

    private static readonly CamusDBOptions Options = CamusDBOptions.Default with { CoordinatorJobSweepIntervalMs = 0 };

    private string dataPath = "";

    private string dbname = "";

    [SetUp]
    public void SetUp()
    {
        dataPath = Path.Combine(Path.GetTempPath(), "camusdb-lost-checkpoint-" + Guid.NewGuid().ToString("n"));
        Directory.CreateDirectory(dataPath);
        dbname = "lostcp" + Guid.NewGuid().ToString("n");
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

    private async Task<List<long>> IdsAsync(CommandExecutor executor, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

            List<long> ids = [];
            await foreach (QueryResultRow row in cursor)
                ids.Add(row.Row["id"].LongValue);

            return ids;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>A database with table <c>base</c> holding the ids 1, 2 and 3; runs <paramref name="setupSql"/> after it.</summary>
    private async Task SetupAsync(CommandExecutor executor, params string[] setupSql)
    {
        await executor.CreateDatabase(new CreateDatabaseTicket(name: dbname, ifNotExists: false));
        await Ddl(executor, "CREATE TABLE base (id int64 PRIMARY KEY, name string)");
        await NonQuery(executor, "INSERT INTO base (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')");

        foreach (string sql in setupSql)
            await Ddl(executor, sql);
    }

    /// <summary>Runs <paramref name="sql"/> while every checkpoint attempt fails. Returns the schema version after it.</summary>
    private async Task<long> LoseCheckpointAsync(CommandExecutor executor, string sql)
    {
        executor.Catalogs.TestPersistCheckpointException = new InvalidOperationException("test: every checkpoint attempt fails");
        try
        {
            await Ddl(executor, sql);
        }
        finally
        {
            executor.Catalogs.TestPersistCheckpointException = null;
        }

        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        Assert.IsTrue(database.SchemaSubsystemDegraded, "every attempt of the checkpoint failed");
        Assert.AreEqual(database.Schema.SchemaVersion - 1, await SchemaLoader.TryReadPersistedVersionAsync(database), "the persisted version is one entry behind");

        return database.Schema.SchemaVersion;
    }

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
    /// Restarts on the data directory and waits until the replay reaches <paramref name="head"/> and the full
    /// checkpoint after it is on disk, then restarts again. The node of the second restart loads only that
    /// checkpoint.
    /// </summary>
    private async Task<StandaloneRocksDbNode> RestartTwiceAsync(long head)
    {
        await using (StandaloneRocksDbNode replay = await StandaloneRocksDbNode.StartAsync(dataPath, Options))
        {
            DatabaseDescriptor database = await replay.Executor.OpenDatabase(dbname);

            await WaitUntilAsync(
                async () => database.Schema.SchemaVersion == head && await SchemaLoader.TryReadPersistedVersionAsync(database) == head,
                "the restarted node replayed the lost change and wrote the full checkpoint");
        }

        return await StandaloneRocksDbNode.StartAsync(dataPath, Options);
    }

    [Test]
    public async Task ALostCreateView_IsInTheFullCheckpointAfterTheReplay()
    {
        long head;
        await using (StandaloneRocksDbNode first = await StandaloneRocksDbNode.StartAsync(dataPath, Options))
        {
            await SetupAsync(first.Executor);
            head = await LoseCheckpointAsync(first.Executor, "CREATE VIEW v AS SELECT id FROM base WHERE id > 1");
        }

        await using StandaloneRocksDbNode last = await RestartTwiceAsync(head);
        DatabaseDescriptor database = await last.Executor.OpenDatabase(dbname);

        Assert.IsTrue(database.Schema.Views.ContainsKey("v"), "the view is in the checkpoint");
        CollectionAssert.AreEqual(new[] { 2L, 3L }, await IdsAsync(last.Executor, "SELECT id FROM v ORDER BY id"));
    }

    [Test]
    public async Task ALostDropView_IsInTheFullCheckpointAfterTheReplay()
    {
        long head;
        await using (StandaloneRocksDbNode first = await StandaloneRocksDbNode.StartAsync(dataPath, Options))
        {
            await SetupAsync(first.Executor, "CREATE VIEW v AS SELECT id FROM base");
            head = await LoseCheckpointAsync(first.Executor, "DROP VIEW v");
        }

        await using StandaloneRocksDbNode last = await RestartTwiceAsync(head);
        DatabaseDescriptor database = await last.Executor.OpenDatabase(dbname);

        Assert.IsFalse(database.Schema.Views.ContainsKey("v"), "the dropped view does not come back");
    }

    [Test]
    public async Task ALostDropSequence_IsInTheFullCheckpointAfterTheReplay()
    {
        long head;
        await using (StandaloneRocksDbNode first = await StandaloneRocksDbNode.StartAsync(dataPath, Options))
        {
            await SetupAsync(first.Executor, "CREATE SEQUENCE sq");
            head = await LoseCheckpointAsync(first.Executor, "DROP SEQUENCE sq");
        }

        await using StandaloneRocksDbNode last = await RestartTwiceAsync(head);
        DatabaseDescriptor database = await last.Executor.OpenDatabase(dbname);

        Assert.IsFalse(database.Schema.Sequences.ContainsKey("sq"), "the dropped sequence does not come back");
    }

    [Test]
    public async Task ALostCreateSequence_IsInTheFullCheckpointAfterTheReplay()
    {
        long head;
        await using (StandaloneRocksDbNode first = await StandaloneRocksDbNode.StartAsync(dataPath, Options))
        {
            await SetupAsync(first.Executor);
            head = await LoseCheckpointAsync(first.Executor, "CREATE SEQUENCE sq");
        }

        await using StandaloneRocksDbNode last = await RestartTwiceAsync(head);
        DatabaseDescriptor database = await last.Executor.OpenDatabase(dbname);

        Assert.IsTrue(database.Schema.Sequences.ContainsKey("sq"), "the sequence is in the checkpoint");
    }

    [Test]
    public async Task ALostCreateTable_IsInTheFullCheckpointAfterTheReplay_WithItsRows()
    {
        long head;
        await using (StandaloneRocksDbNode first = await StandaloneRocksDbNode.StartAsync(dataPath, Options))
        {
            await SetupAsync(first.Executor);
            head = await LoseCheckpointAsync(first.Executor, "CREATE TABLE lost (id int64 PRIMARY KEY)");
            await NonQuery(first.Executor, "INSERT INTO lost (id) VALUES (7), (8)");
        }

        await using StandaloneRocksDbNode last = await RestartTwiceAsync(head);

        CollectionAssert.AreEqual(new[] { 7L, 8L }, await IdsAsync(last.Executor, "SELECT id FROM lost ORDER BY id"));
    }
}
