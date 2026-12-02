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
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A <c>DROP TABLE … FORCE</c> and another statement on the same table at the same time. A DDL statement
/// opens its table by name before it enters the DDL gate, so the statement that waits at the gate can hold a
/// descriptor that a statement inside the gate made stale. These tests run the other statement in that
/// window, and check that the drop removes only the data of the table that the name names when the drop
/// runs, and that the statement that loses reports why.
/// </summary>
internal sealed partial class TestImmediateTableDrop
{
    private static readonly TimeSpan Soon = TimeSpan.FromSeconds(30);

    /// <summary>A point in a statement that the test holds until it lets the statement go on.</summary>
    private sealed class Hold
    {
        public TaskCompletionSource Reached { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task WaitAsync()
        {
            Reached.TrySetResult();
            await Release.Task;
        }
    }

    /// <summary>
    /// Starts <paramref name="sql"/> and returns when it opened its table and is about to enter the DDL gate.
    /// </summary>
    private static async Task<Task<ExecuteDDLSQLResult>> StartAtTheGateAsync(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        TaskCompletionSource atGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        database.DdlGate.TestInterceptBeforeEnter = _ =>
        {
            database.DdlGate.TestInterceptBeforeEnter = null;
            atGate.TrySetResult();
            return Task.CompletedTask;
        };

        try
        {
            Task<ExecuteDDLSQLResult> statement = Ddl(executor, dbname, sql);
            await atGate.Task.WaitAsync(Soon);
            return statement;
        }
        catch
        {
            database.DdlGate.TestInterceptBeforeEnter = null;
            throw;
        }
    }

    /// <summary>
    /// Runs <paramref name="sql"/> and, in the window after it opened its table and before it enters the DDL
    /// gate, runs <paramref name="between"/> to the end.
    /// </summary>
    private static async Task<ExecuteDDLSQLResult> RunWithStatementsBetweenOpenAndGateAsync(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql, params string[] between)
    {
        database.DdlGate.TestInterceptBeforeEnter = async _ =>
        {
            database.DdlGate.TestInterceptBeforeEnter = null;
            foreach (string statement in between)
            {
                if (statement.StartsWith("INSERT", StringComparison.OrdinalIgnoreCase))
                    await NonQuery(executor, dbname, statement);
                else
                    await Ddl(executor, dbname, statement);
            }
        };

        try
        {
            return await Ddl(executor, dbname, sql);
        }
        finally
        {
            database.DdlGate.TestInterceptBeforeEnter = null;
        }
    }

    private async Task<List<OrphanTableRecord>> LoadOrphansAsync(DatabaseDescriptor database) =>
        await new CatalogsManager(logger).LoadTableOrphansAsync(database);

    /// <summary>
    /// A <c>RENAME TABLE</c> runs after the drop opened the table and before it enters the gate. The name the
    /// drop names is gone, so it reports the table missing. The renamed table keeps its storage, so a purge
    /// started for the stale descriptor would remove the rows of a live table.
    /// </summary>
    [Test]
    public async Task AForceDropOfATableRenamedAfterItWasOpened_ReportsItMissing_AndKeepsTheRenamedRows()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);
        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () =>
            await RunWithStatementsBetweenOpenAndGateAsync(executor, database, dbname, "DROP TABLE robots FORCE",
                "ALTER TABLE robots RENAME TO bots"))!;
        Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, refused.Code);

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.IsEmpty(await ReadPurgeRecordsAsync(database), "nothing was dropped, so nothing is purged");
        await AssertDataPresentAsync(database, keys);
        Assert.AreEqual(3, (await Query(executor, dbname, "SELECT name FROM bots")).Count, "the renamed table keeps every row");
        Assert.AreEqual(2, (await Query(executor, dbname, "SELECT name FROM bots WHERE year = 2000")).Count, "and its index");
        Assert.IsTrue(database.Schema.Sequences.ContainsKey("robots_n_seq"), "and its owned sequence");
    }

    /// <summary>
    /// A deferred <c>DROP TABLE</c> and a <c>CREATE TABLE</c> of the same name run after the drop opened the
    /// table and before it enters the gate. The name now names another table, so the drop reports a
    /// concurrent change and drops neither: the new table keeps its row, and the orphan of the deferred
    /// drop keeps the old rows for a <c>RELINK</c>.
    /// </summary>
    [Test]
    public async Task AForceDropOfATableReplacedAfterItWasOpened_DropsNeitherTable()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);
        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () =>
            await RunWithStatementsBetweenOpenAndGateAsync(executor, database, dbname, "DROP TABLE robots FORCE",
                "DROP TABLE robots",
                "CREATE TABLE robots (id oid PRIMARY KEY, name string)",
                "INSERT INTO robots (id, name) VALUES (gen_id(), 'new')"))!;
        Assert.AreEqual(CamusDBErrorCodes.ConcurrentSchemaChange, refused.Code);

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.IsEmpty(await ReadPurgeRecordsAsync(database));
        Assert.AreEqual(1, (await Query(executor, dbname, "SELECT name FROM robots")).Count, "the new table keeps its row");
        await AssertDataPresentAsync(database, keys);

        List<OrphanTableRecord> orphans = await LoadOrphansAsync(database);
        Assert.AreEqual(1, orphans.Count, "the deferred drop kept the old table");
        Assert.AreEqual(keys.TableId, orphans[0].TableId);

        await Ddl(executor, dbname, $"CREATE TABLE robots_back RELINK TO '{keys.TableId}'");
        Assert.AreEqual(3, (await Query(executor, dbname, "SELECT name FROM robots_back")).Count, "a RELINK brings back every row");
    }

    /// <summary>
    /// A deferred drop holds the gate while a <c>FORCE</c> drop of the same table waits for it. The deferred
    /// drop wins and keeps the table as an orphan. The <c>FORCE</c> drop then finds the table gone and reports
    /// it, and starts no purge, so the orphan keeps its rows.
    /// </summary>
    [Test]
    public async Task ADeferredDropAndAForceDropAtTheSameTime_KeepTheOrphanOfTheDeferredDrop()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);
        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        Hold deferred = new();
        executor.TestInterceptBeforeTableDropDelta = () =>
        {
            executor.TestInterceptBeforeTableDropDelta = null;
            return deferred.WaitAsync();
        };

        Task<ExecuteDDLSQLResult> first;
        Task<ExecuteDDLSQLResult> second;
        try
        {
            first = Ddl(executor, dbname, "DROP TABLE robots");
            await deferred.Reached.Task.WaitAsync(Soon);

            second = await StartAtTheGateAsync(executor, database, dbname, "DROP TABLE robots FORCE");
        }
        finally
        {
            executor.TestInterceptBeforeTableDropDelta = null;
            deferred.Release.TrySetResult();
        }

        Assert.IsTrue((await first.WaitAsync(Soon)).Success, "the deferred drop wins");
        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () => await second.WaitAsync(Soon))!;
        Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, refused.Code);

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.IsEmpty(await ReadPurgeRecordsAsync(database), "the FORCE drop dropped nothing");
        await AssertDataPresentAsync(database, keys);

        List<OrphanTableRecord> orphans = await LoadOrphansAsync(database);
        Assert.AreEqual(1, orphans.Count);
        Assert.AreEqual(OrphanKind.DroppedTable, orphans[0].Kind);

        await Ddl(executor, dbname, $"CREATE TABLE robots_back RELINK TO '{keys.TableId}'");
        Assert.AreEqual(3, (await Query(executor, dbname, "SELECT name FROM robots_back")).Count, "a RELINK brings back every row");
    }

    /// <summary>
    /// Two <c>FORCE</c> drops of one table at the same time. The first drops it and writes one purge record.
    /// The second waited at the gate with the same descriptor: it reports the table missing, or answers false
    /// with <c>IF EXISTS</c>, and writes no second record. The one purge empties every key space.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task TwoForceDropsOfOneTableAtTheSameTime_DropItOnce(bool secondIfExists)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);
        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        Hold firstDrop = new();
        Hold purge = new();
        executor.TestInterceptBeforeTableDropDelta = () =>
        {
            executor.TestInterceptBeforeTableDropDelta = null;
            return firstDrop.WaitAsync();
        };
        executor.DeferredPurgesForTests.TestInterceptBeforePurge = purge.WaitAsync;

        try
        {
            Task<ExecuteDDLSQLResult> first = Ddl(executor, dbname, "DROP TABLE robots FORCE");
            await firstDrop.Reached.Task.WaitAsync(Soon);

            Task<ExecuteDDLSQLResult> second = await StartAtTheGateAsync(executor, database, dbname,
                secondIfExists ? "DROP TABLE IF EXISTS robots FORCE" : "DROP TABLE robots FORCE");

            firstDrop.Release.TrySetResult();

            Assert.IsTrue((await first.WaitAsync(Soon)).Success);

            if (secondIfExists)
            {
                Assert.IsFalse((await second.WaitAsync(Soon)).Success, "IF EXISTS finds nothing to drop");
            }
            else
            {
                CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () => await second.WaitAsync(Soon))!;
                Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, refused.Code);
            }

            AssertRecordNamesTheTable(await ReadPurgeRecordsAsync(database), keys);
        }
        finally
        {
            executor.TestInterceptBeforeTableDropDelta = null;
            executor.DeferredPurgesForTests.TestInterceptBeforePurge = null;
            firstDrop.Release.TrySetResult();
            purge.Release.TrySetResult();
        }

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();
        await AssertDataGoneAsync(database, keys);
    }

    /// <summary>
    /// A <c>TRUNCATE</c> waits at the gate while a <c>FORCE</c> drop of the same table holds it. The drop wins,
    /// and the <c>TRUNCATE</c> fails without a retired generation, so the purge record of the drop names all
    /// of the table's data.
    /// </summary>
    [Test]
    public async Task ATruncateThatWaitsForAForceDrop_FailsAndRetiresNothing()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);
        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        Hold drop = new();
        executor.TestInterceptBeforeTableDropDelta = () =>
        {
            executor.TestInterceptBeforeTableDropDelta = null;
            return drop.WaitAsync();
        };

        Task<ExecuteDDLSQLResult> first;
        Task<ExecuteDDLSQLResult> truncate;
        try
        {
            first = Ddl(executor, dbname, "DROP TABLE robots FORCE");
            await drop.Reached.Task.WaitAsync(Soon);

            truncate = await StartAtTheGateAsync(executor, database, dbname, "TRUNCATE TABLE robots");
        }
        finally
        {
            executor.TestInterceptBeforeTableDropDelta = null;
            drop.Release.TrySetResult();
        }

        Assert.IsTrue((await first.WaitAsync(Soon)).Success);
        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () => await truncate.WaitAsync(Soon))!;
        Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, refused.Code);

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        await AssertDataGoneAsync(database, keys);
        Assert.IsEmpty(await LoadOrphansAsync(database), "the TRUNCATE retired no generation");
    }

    /// <summary>
    /// A <c>TRUNCATE</c> and an insert run after the drop opened the table and before it enters the gate. The
    /// table moved to a new storage generation, and its first generation became an orphan of its own. The
    /// drop purges the new generation, which the stale descriptor does not name, and leaves the retired one
    /// to its own reclaim.
    /// </summary>
    [Test]
    public async Task AForceDropOfATableTruncatedAfterItWasOpened_PurgesTheLiveGeneration()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);
        TableKeys retired = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        ExecuteDDLSQLResult result = await RunWithStatementsBetweenOpenAndGateAsync(executor, database, dbname, "DROP TABLE robots FORCE",
            "TRUNCATE TABLE robots",
            "INSERT INTO robots (id, name, year, body) VALUES (gen_id(), 'd', 2002, 'short')");
        Assert.IsTrue(result.Success);

        List<DeferredPurgeRecord> records = await ReadPurgeRecordsAsync(database);
        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.AreEqual(1, records.Count);
        Assert.AreNotEqual(retired.StorageId, records[0].StorageId, "the record names the live generation");

        string liveRows = KvKeyBuilder.RowSpaceOf(database.Id, records[0].StorageId);
        Assert.AreEqual(0, await CountKeysAsync(database, liveRows), "the row inserted after the TRUNCATE is purged");
        Assert.AreEqual(3, await CountKeysAsync(database, retired.RowSpace), "the retired generation is left to its own reclaim");

        List<OrphanTableRecord> orphans = await LoadOrphansAsync(database);
        Assert.AreEqual(1, orphans.Count);
        Assert.AreEqual(OrphanKind.RetiredContents, orphans[0].Kind);
    }

    /// <summary>
    /// A <c>CREATE INDEX</c> holds the table for its backfill, and a <c>FORCE</c> drop of the table waits for
    /// that hold. The build ends, and the drop then names the new index too, so the purge removes its entries.
    /// </summary>
    [Test]
    public async Task AForceDropDuringAnIndexBuild_WaitsForTheBuild_AndPurgesTheNewIndex()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);
        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        Hold backfill = new();
        Hold purge = new();
        IndexBackfiller.TestInterceptBeforeBatchLock = () =>
        {
            IndexBackfiller.TestInterceptBeforeBatchLock = null;
            return backfill.WaitAsync();
        };
        executor.DeferredPurgesForTests.TestInterceptBeforePurge = purge.WaitAsync;

        string newIndexSpace;
        try
        {
            Task<ExecuteDDLSQLResult> createIndex = Ddl(executor, dbname, "CREATE INDEX year_name_idx ON robots (year, name)");
            await backfill.Reached.Task.WaitAsync(Soon);

            string newIndexId = database.Schema.Tables["robots"].Indexes!.Find(index => index.Name == "year_name_idx")!.KvId;
            newIndexSpace = KvKeyBuilder.IndexSpaceOf(database.Id, keys.StorageId, newIndexId);

            Task<ExecuteDDLSQLResult> drop = await StartAtTheGateAsync(executor, database, dbname, "DROP TABLE robots FORCE");
            await Task.Delay(300);
            Assert.IsFalse(drop.IsCompleted, "the drop waits for the build that holds the table");

            backfill.Release.TrySetResult();
            Assert.IsTrue((await createIndex.WaitAsync(Soon)).Success, "the build finishes");
            Assert.IsTrue((await drop.WaitAsync(Soon)).Success);

            List<DeferredPurgeRecord> records = await ReadPurgeRecordsAsync(database);
            Assert.AreEqual(1, records.Count);
            CollectionAssert.Contains(records[0].IndexIds, newIndexId, "the record names the new index");
            Assert.AreEqual(3, await CountKeysAsync(database, newIndexSpace), "the build wrote an entry for every row");
        }
        finally
        {
            IndexBackfiller.TestInterceptBeforeBatchLock = null;
            executor.DeferredPurgesForTests.TestInterceptBeforePurge = null;
            backfill.Release.TrySetResult();
            purge.Release.TrySetResult();
        }

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        await AssertDataGoneAsync(database, keys);
        Assert.AreEqual(0, await CountKeysAsync(database, newIndexSpace), "no entry of the new index is left");
        Assert.IsEmpty(await ReadCoordinatorJobKeysAsync(database), "no job of the build is left");
    }

    /// <summary>
    /// A staged <c>ADD COLUMN</c> holds the table while it fills the column, and a <c>FORCE</c> drop waits for
    /// that hold. The fill ends, the drop runs, and the purge empties every key space.
    /// </summary>
    [Test]
    public async Task AForceDropDuringAColumnFill_WaitsForTheFill_AndPurgesTheTable()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);
        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        Hold fill = new();
        executor.TestInterceptBeforeFillBatchLock = () =>
        {
            executor.TestInterceptBeforeFillBatchLock = null;
            return fill.WaitAsync();
        };

        Task<ExecuteDDLSQLResult> addColumn;
        Task<ExecuteDDLSQLResult> drop;
        try
        {
            addColumn = Ddl(executor, dbname, "ALTER TABLE robots ADD COLUMN qty INT64 NOT NULL DEFAULT (7)");
            await fill.Reached.Task.WaitAsync(Soon);

            drop = await StartAtTheGateAsync(executor, database, dbname, "DROP TABLE robots FORCE");
            await Task.Delay(300);
            Assert.IsFalse(drop.IsCompleted, "the drop waits for the fill that holds the table");
        }
        finally
        {
            executor.TestInterceptBeforeFillBatchLock = null;
            fill.Release.TrySetResult();
        }

        Assert.IsTrue((await addColumn.WaitAsync(Soon)).Success, "the fill finishes");
        Assert.IsTrue((await drop.WaitAsync(Soon)).Success);

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();
        await AssertDataGoneAsync(database, keys);
        Assert.IsEmpty(await ReadCoordinatorJobKeysAsync(database), "no job of the fill is left");
    }

    /// <summary>
    /// The retired generation of a first <c>TRUNCATE</c> is relinked while the purge of the table's live
    /// generation waits. The purge removes only the live generation, and the relinked relation keeps every row.
    /// </summary>
    [Test]
    public async Task ARelinkOfTheRetiredGenerationDuringThePurge_KeepsEveryRetiredRow()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);
        string tableId = database.Schema.Tables["robots"].Id!;

        await Ddl(executor, dbname, "TRUNCATE TABLE robots");
        await NonQuery(executor, dbname, "INSERT INTO robots (id, name, year, body) VALUES (gen_id(), 'd', 2002, 'short')");
        TableKeys live = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        Hold purge = new();
        executor.DeferredPurgesForTests.TestInterceptBeforePurge = purge.WaitAsync;
        try
        {
            await Ddl(executor, dbname, "DROP TABLE robots FORCE");
            await purge.Reached.Task.WaitAsync(Soon);

            await Ddl(executor, dbname, $"CREATE TABLE robots_before RELINK TO '{OrphanTableRecord.RetiredContentsId(tableId)}'");
        }
        finally
        {
            executor.DeferredPurgesForTests.TestInterceptBeforePurge = null;
            purge.Release.TrySetResult();
        }

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.AreEqual(0, await CountKeysAsync(database, live.RowSpace), "the live generation is purged");
        Assert.AreEqual(3, (await Query(executor, dbname, "SELECT name FROM robots_before")).Count, "the relinked relation keeps every row");
        Assert.AreEqual(2, (await Query(executor, dbname, "SELECT name FROM robots_before WHERE year = 2000")).Count, "and its index");
    }

    /// <summary>
    /// A branch created before the drop reads the parent's table as of its fork, and the parent's purge does
    /// not change that. A branch created while the purge waits has no such table.
    /// </summary>
    [Test]
    public async Task ABranchOfTheParent_KeepsItsViewOfTheTable_WhileAndAfterTheParentPurges()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);
        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        string before = "db_" + Guid.NewGuid().ToString("n");
        await executor.CreateDatabase(new CreateDatabaseTicket(before, ifNotExists: false, branchFrom: dbname));
        TrackDatabase(before, executor);

        string during = "db_" + Guid.NewGuid().ToString("n");

        Hold purge = new();
        executor.DeferredPurgesForTests.TestInterceptBeforePurge = purge.WaitAsync;
        try
        {
            await Ddl(executor, dbname, "DROP TABLE robots FORCE");
            await purge.Reached.Task.WaitAsync(Soon);

            DatabaseDescriptor branch = await executor.CreateDatabase(new CreateDatabaseTicket(during, ifNotExists: false, branchFrom: dbname));
            TrackDatabase(during, executor);
            Assert.IsFalse(branch.Schema.Tables.ContainsKey("robots"), "a branch made after the drop has no such table");
        }
        finally
        {
            executor.DeferredPurgesForTests.TestInterceptBeforePurge = null;
            purge.Release.TrySetResult();
        }

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();
        await AssertDataGoneAsync(database, keys);

        Assert.AreEqual(3, (await Query(executor, before, "SELECT name FROM robots")).Count, "the older branch reads every row as of its fork");
        Assert.AreEqual(2, (await Query(executor, before, "SELECT name FROM robots WHERE year = 2000")).Count, "and its index");

        await Ddl(executor, during, "CREATE TABLE robots (id oid PRIMARY KEY, name string)");
        Assert.IsEmpty(await Query(executor, during, "SELECT name FROM robots"), "a new table of that name in the newer branch is empty");
    }

    private static async Task<List<string>> ReadCoordinatorJobKeysAsync(DatabaseDescriptor database)
    {
        string prefix = MetaKeys.CoordinatorKeyPrefix(database.Id);
        List<string> keys = [];

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in database.Kahuna.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, MetaKeys.MetaBucketPrefix(database.Id), null, true, null, true, 1000,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None))
        {
            if (key.StartsWith(prefix, StringComparison.Ordinal) && entry.Value is { Length: > 0 })
                keys.Add(key);
        }

        return keys;
    }
}
