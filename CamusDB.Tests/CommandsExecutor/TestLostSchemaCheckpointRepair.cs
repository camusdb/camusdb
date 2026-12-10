/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A node whose schema checkpoint failed every attempt is degraded: it refuses its own schema changes. The
/// coordinator job sweep writes the full schema under the version key's lock and ends that state, so the node
/// accepts schema changes again without a restart. The sweep timer is off in these tests; each test runs a
/// sweep by hand.
/// </summary>
// Serial: boots an embedded Kahuna node per test and uses executor-wide test hooks.
[NonParallelizable]
internal sealed class TestLostSchemaCheckpointRepair : BaseTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { CoordinatorJobSweepIntervalMs = 0 };

    private static async Task<ExecuteDDLSQLResult> Ddl(CommandExecutor executor, string dbname, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            return await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<bool> MetaKeyExistsAsync(DatabaseDescriptor database, string key)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? _) = await database.Kahuna.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None);

        return type == KeyValueResponseType.Get;
    }

    /// <summary>
    /// Runs <paramref name="sql"/> while every checkpoint attempt fails, and leaves the fault in place when
    /// <paramref name="keepFailing"/> is set. Returns the version whose checkpoint was lost.
    /// </summary>
    private static async Task<long> LoseCheckpointAsync(
        CommandExecutor executor, string dbname, DatabaseDescriptor database, string sql, bool keepFailing = false)
    {
        executor.Catalogs.TestPersistCheckpointException = new InvalidOperationException("test: every checkpoint attempt fails");
        try
        {
            ExecuteDDLSQLResult result = await Ddl(executor, dbname, sql);
            Assert.IsTrue(result.Success, "the committed schema change stands");
        }
        finally
        {
            if (!keepFailing)
                executor.Catalogs.TestPersistCheckpointException = null;
        }

        Assert.IsTrue(database.SchemaSubsystemDegraded, "every attempt of the checkpoint failed");
        Assert.AreEqual(database.Schema.SchemaVersion, database.LostCheckpointVersion, "the node records the version it lost");
        Assert.AreEqual(database.Schema.SchemaVersion - 1, await SchemaLoader.TryReadPersistedVersionAsync(database), "the persisted version is one entry behind");

        return database.Schema.SchemaVersion;
    }

    private static void AssertRefusedAsDegraded(CommandExecutor executor, string dbname, string sql)
    {
        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(() => Ddl(executor, dbname, sql))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidInternalOperation, refused.Code);
        StringAssert.Contains("degraded", refused.Message);
    }

    [Test]
    public async Task TheSweepWritesTheLostCheckpoint_AndTheNodeAcceptsSchemaChangesAgain()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, dbname, "CREATE TABLE base (id int64 PRIMARY KEY)");

        long lost = await LoseCheckpointAsync(executor, dbname, database, "CREATE TABLE lost (id int64 PRIMARY KEY)");
        string lostKey = MetaKeys.TableKey(database.Id, database.Schema.Tables["lost"].Id!);

        Assert.IsFalse(await MetaKeyExistsAsync(database, lostKey), "the failed checkpoint did not write the table");
        AssertRefusedAsDegraded(executor, dbname, "CREATE TABLE refused (id int64 PRIMARY KEY)");

        await executor.SweepCoordinatorJobsForTests();

        Assert.IsFalse(database.SchemaSubsystemDegraded, "the sweep ended the degraded state");
        Assert.AreEqual(0, database.LostCheckpointVersion);
        Assert.AreEqual(1, executor.Catalogs.LostCheckpointsRepairedForTesting);
        Assert.AreEqual(lost, await SchemaLoader.TryReadPersistedVersionAsync(database), "the full checkpoint is at the head");
        Assert.IsTrue(await MetaKeyExistsAsync(database, lostKey), "the full checkpoint holds the lost table");

        int gapsBefore = executor.Catalogs.CheckpointsThatClosedAGapForTesting;

        ExecuteDDLSQLResult accepted = await Ddl(executor, dbname, "CREATE TABLE accepted (id int64 PRIMARY KEY)");

        Assert.IsTrue(accepted.Success, "the node accepts schema changes again");
        Assert.IsFalse(database.SchemaSubsystemDegraded);
        Assert.AreEqual(gapsBefore, executor.Catalogs.CheckpointsThatClosedAGapForTesting, "the next checkpoint found no gap to close");
        Assert.AreEqual(database.Schema.SchemaVersion, await SchemaLoader.TryReadPersistedVersionAsync(database));

        // A second sweep has nothing to repair.
        await executor.SweepCoordinatorJobsForTests();
        Assert.AreEqual(1, executor.Catalogs.LostCheckpointsRepairedForTesting);
    }

    [Test]
    public async Task WhileTheCheckpointStillFails_TheSweepLeavesTheNodeDegraded_AndALaterSweepRepairsIt()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, dbname, "CREATE TABLE base (id int64 PRIMARY KEY)");

        long lost;
        try
        {
            lost = await LoseCheckpointAsync(executor, dbname, database, "CREATE TABLE lost (id int64 PRIMARY KEY)", keepFailing: true);

            await executor.SweepCoordinatorJobsForTests();

            Assert.IsTrue(database.SchemaSubsystemDegraded, "a repair that fails leaves the node degraded");
            Assert.AreEqual(lost, database.LostCheckpointVersion);
            Assert.AreEqual(0, executor.Catalogs.LostCheckpointsRepairedForTesting);
            AssertRefusedAsDegraded(executor, dbname, "CREATE TABLE refused (id int64 PRIMARY KEY)");
        }
        finally
        {
            executor.Catalogs.TestPersistCheckpointException = null;
        }

        await executor.SweepCoordinatorJobsForTests();

        Assert.IsFalse(database.SchemaSubsystemDegraded, "the sweep after the fault ended the degraded state");
        Assert.AreEqual(lost, await SchemaLoader.TryReadPersistedVersionAsync(database));
        Assert.IsTrue((await Ddl(executor, dbname, "CREATE TABLE accepted (id int64 PRIMARY KEY)")).Success);
    }

    [Test]
    public async Task ALossAboveTheVersionInMemory_IsNotClearedByTheSweep()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, dbname, "CREATE TABLE base (id int64 PRIMARY KEY)");

        long head = database.Schema.SchemaVersion;
        database.MarkSchemaSubsystemDegraded(head + 1);
        try
        {
            await executor.SweepCoordinatorJobsForTests();

            Assert.IsTrue(database.SchemaSubsystemDegraded, "a full checkpoint at the version in memory does not hold a later version");
            Assert.AreEqual(head + 1, database.LostCheckpointVersion);
            Assert.AreEqual(0, executor.Catalogs.LostCheckpointsRepairedForTesting);
        }
        finally
        {
            database.ClearSchemaSubsystemDegraded();
        }
    }

    [Test]
    public async Task TheLostVersion_IsTheHighestMarked_AndOnlyACheckpointThatCoversItClearsIt()
    {
        (_, DatabaseDescriptor database, _) = await CreateDatabase();

        database.MarkSchemaSubsystemDegraded(5);
        database.MarkSchemaSubsystemDegraded(3);
        Assert.AreEqual(5, database.LostCheckpointVersion, "an earlier loss does not lower the mark");

        Assert.IsFalse(database.TryClearSchemaSubsystemDegraded(4), "a checkpoint at 4 does not hold version 5");
        Assert.IsTrue(database.SchemaSubsystemDegraded);

        Assert.IsTrue(database.TryClearSchemaSubsystemDegraded(5));
        Assert.IsFalse(database.SchemaSubsystemDegraded);
        Assert.IsFalse(database.TryClearSchemaSubsystemDegraded(5), "nothing is left to clear");

        Assert.Throws<ArgumentOutOfRangeException>(() => database.MarkSchemaSubsystemDegraded(0));
    }
}
