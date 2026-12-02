/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Generic;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Sequences;
using Kommander.Time;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A <c>DROP TABLE</c> without retention (<c>FORCE</c>, or any drop in a branch database) outside a
/// transaction. The statement removes no row and no index entry: the checkpoint of its schema change
/// writes a <see cref="DeferredPurgeKind.TableData"/> purge record in the same KV transaction that
/// deletes the table's meta key, and the data is removed in the background. These tests check that a
/// failed DDL commit after the schema change leaves that record, that a reopen finishes it, and that the
/// statement does not wait for the data.
/// </summary>
// Serial: boots an embedded Kahuna node per test and uses executor-wide test hooks.
[NonParallelizable]
internal sealed partial class TestImmediateTableDrop : BaseTest
{
    /// <summary>Longer than <see cref="CamusDBOptions.LargeValueThresholdBytes"/>, so the cell is stored out of line.</summary>
    private static readonly string LargeBody = new('x', 3000);

    /// <summary>No sweep, so only the calls of a test run a purge; values are stored out of line uncompressed.</summary>
    private CamusDBOptions TestOptions => Options with { CoordinatorJobSweepIntervalMs = 0, LargeValueCompressionEnabled = false };

    /// <summary>The key spaces a table's data occupies, read while the table exists.</summary>
    private sealed record TableKeys(string TableId, string StorageId, string RowSpace, string LargeValueSpace, List<string> IndexIds, List<string> IndexSpaces);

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

    private static async Task NonQuery(CommandExecutor executor, string dbname, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> Query(CommandExecutor executor, string dbname, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(tx);
        return rows;
    }

    /// <summary>
    /// A table with three rows, two secondary indexes, one out-of-line value and an identity column, whose
    /// owned sequence is <c>robots_n_seq</c>.
    /// </summary>
    private static async Task SetupRobotsAsync(CommandExecutor executor, string dbname)
    {
        await Ddl(executor, dbname, "CREATE TABLE robots (id oid PRIMARY KEY, name string, year int64, body string, n serial)");
        await Ddl(executor, dbname, "CREATE INDEX year_idx ON robots (year)");
        await Ddl(executor, dbname, "CREATE INDEX name_idx ON robots (name)");
        await NonQuery(executor, dbname, "INSERT INTO robots (id, name, year, body) VALUES (gen_id(), 'a', 2000, 'short')");
        await NonQuery(executor, dbname, "INSERT INTO robots (id, name, year, body) VALUES (gen_id(), 'b', 2001, 'short')");
        await NonQuery(executor, dbname, $"INSERT INTO robots (id, name, year, body) VALUES (gen_id(), 'c', 2000, '{LargeBody}')");
    }

    private static TableKeys KeysOf(DatabaseDescriptor database, TableDescriptor table)
    {
        string storageId = table.Schema.EffectiveStorageId;
        List<string> indexIds = [.. table.AllIndexes.Values.Select(index => index.KvId)];

        return new TableKeys(
            table.Id,
            storageId,
            KvKeyBuilder.RowSpaceOf(database.Id, storageId),
            KvKeyBuilder.LargeValueSpaceOf(database.Id, storageId),
            indexIds,
            [.. indexIds.Select(indexId => KvKeyBuilder.IndexSpaceOf(database.Id, storageId, indexId))]);
    }

    /// <summary>Counts the stored keys of <paramref name="keySpace"/>, with a plain read of the latest committed keys.</summary>
    private static async Task<int> CountKeysAsync(DatabaseDescriptor database, string keySpace, string? prefix = null)
    {
        prefix ??= keySpace + "/";
        int count = 0;

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in database.Kahuna.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, keySpace, null, true, null, true, 1000,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None))
        {
            if (key.StartsWith(prefix, StringComparison.Ordinal) && entry.Value is not null)
                count++;
        }

        return count;
    }

    private static async Task<List<DeferredPurgeRecord>> ReadPurgeRecordsAsync(DatabaseDescriptor database)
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

    private static async Task<bool> MetaKeyExistsAsync(DatabaseDescriptor database, string key)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? _) = await database.Kahuna.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None);

        return type == KeyValueResponseType.Get;
    }

    private static async Task<bool> CounterExistsAsync(DatabaseDescriptor database, string sequenceId)
    {
        (SequenceResponseType type, ReadOnlySequenceEntry? entry) = await database.Kahuna.Kahuna.LocateAndGetSequence(
            MetaKeys.KahunaSequenceName(database.Id, sequenceId), SequenceDurability.Persistent, CancellationToken.None);

        return type == SequenceResponseType.Success && entry is not null;
    }

    private static async Task AssertDataPresentAsync(DatabaseDescriptor database, TableKeys keys)
    {
        Assert.AreEqual(3, await CountKeysAsync(database, keys.RowSpace), "every row is still on disk");
        Assert.AreEqual(1, await CountKeysAsync(database, keys.LargeValueSpace), "the out-of-line value is still on disk");

        foreach (string indexSpace in keys.IndexSpaces)
            Assert.AreEqual(3, await CountKeysAsync(database, indexSpace), $"every entry of {indexSpace} is still on disk");
    }

    private static async Task AssertDataGoneAsync(DatabaseDescriptor database, TableKeys keys)
    {
        Assert.AreEqual(0, await CountKeysAsync(database, keys.RowSpace), "no row is left");
        Assert.AreEqual(0, await CountKeysAsync(database, keys.LargeValueSpace), "no out-of-line value is left");

        foreach (string indexSpace in keys.IndexSpaces)
            Assert.AreEqual(0, await CountKeysAsync(database, indexSpace), $"no entry of {indexSpace} is left");

        Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.TableKey(database.Id, keys.TableId)), "the table key is gone");
        Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.KeyspaceCatalogKey(database.Id, keys.StorageId)), "the key-space catalog is gone");
        Assert.IsEmpty(await ReadPurgeRecordsAsync(database), "the record is deleted after the data");
    }

    private static void AssertRecordNamesTheTable(List<DeferredPurgeRecord> records, TableKeys keys)
    {
        Assert.AreEqual(1, records.Count, "a durable purge record names the data of the dropped table");

        DeferredPurgeRecord record = records[0];
        Assert.AreEqual(DeferredPurgeKind.TableData, record.Kind);
        Assert.AreEqual(keys.TableId, record.TableId);
        Assert.AreEqual(keys.StorageId, record.StorageId);
        Assert.AreEqual("", record.ChangeSetId, "an autocommit drop has no change set");
        Assert.Greater(record.DueVersion, 0, "the record is due from the version of the drop");
        CollectionAssert.AreEquivalent(keys.IndexIds, record.IndexIds, "the record names every index of the table");
    }

    /// <summary>
    /// The schema change of the drop commits before the DDL transaction does. A DDL commit that fails after
    /// it used to roll back the delete of every row and index entry while the table stayed out of the
    /// schema, with nothing on disk that named the data. Now the checkpoint of the drop holds a purge record,
    /// so the data is removed even after a crash, and the statement reports the drop it made.
    /// </summary>
    [Test]
    public async Task ForceDrop_WhoseDdlCommitFails_LeavesARecordThatRemovesEveryKey()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);

        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));
        string sequenceId = database.Schema.Sequences["robots_n_seq"].Id!;
        Assert.GreaterOrEqual(keys.IndexIds.Count, 3, "the primary key and two secondary indexes");
        await AssertDataPresentAsync(database, keys);

        // The commit fails after the delta, and the node stops before a scheduled purge could run.
        executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = true;
        executor.TestInterceptBeforeDdlCommit = () => throw new OperationCanceledException("test: the DDL commit did not finish in time");

        Exception? failure = null;
        try
        {
            await Ddl(executor, dbname, "DROP TABLE robots FORCE");
        }
        catch (Exception ex)
        {
            failure = ex;
        }
        finally
        {
            executor.TestInterceptBeforeDdlCommit = null;
            executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = false;
        }

        Assert.IsFalse(database.Schema.Tables.ContainsKey("robots"), "the delta ran before the commit, so the table left the schema");
        AssertRecordNamesTheTable(await ReadPurgeRecordsAsync(database), keys);
        await AssertDataPresentAsync(database, keys);
        Assert.IsNull(failure, "the table is dropped on every node, so the statement reports the drop");
        Assert.IsFalse(database.Schema.Sequences.ContainsKey("robots_n_seq"), "the owned sequence went after the table");

        // A reopen, as after a crash: the record survives and the next run removes the data.
        await executor.CloseDatabase(new CloseDatabaseTicket(dbname));
        DatabaseDescriptor reopened = await executor.OpenDatabase(dbname);

        Assert.IsFalse(reopened.Schema.Tables.ContainsKey("robots"), "the table stays dropped after a reopen");
        Assert.AreEqual(1, await executor.DeferredPurgesForTests.RunDueAsync(reopened), "the run finishes the record");
        await AssertDataGoneAsync(reopened, keys);
        Assert.IsFalse(await CounterExistsAsync(reopened, sequenceId), "the counter of the owned sequence is gone");

        CamusDBException retry = Assert.ThrowsAsync<CamusDBException>(async () => await Ddl(executor, dbname, "DROP TABLE robots FORCE"))!;
        Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, retry.Code);
    }

    /// <summary>
    /// The statement does not wait for the data: it returns with the table out of the schema and a durable
    /// record in place, and the purge runs behind it and then deletes the record.
    /// </summary>
    [Test]
    public async Task ForceDrop_ReturnsBeforeThePurge_ThenThePurgeEmptiesEveryKeySpace()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);

        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));
        string sequenceId = database.Schema.Sequences["robots_n_seq"].Id!;

        TaskCompletionSource releasePurge = new(TaskCreationOptions.RunContinuationsAsynchronously);
        executor.DeferredPurgesForTests.TestInterceptBeforePurge = () => releasePurge.Task;
        try
        {
            ExecuteDDLSQLResult result = await Ddl(executor, dbname, "DROP TABLE robots FORCE").WaitAsync(TimeSpan.FromSeconds(30));

            Assert.IsTrue(result.Success);
            Assert.IsFalse(database.Schema.Tables.ContainsKey("robots"));
            Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.TableKey(database.Id, keys.TableId)), "the checkpoint deleted the table key");
            AssertRecordNamesTheTable(await ReadPurgeRecordsAsync(database), keys);
            await AssertDataPresentAsync(database, keys);
        }
        finally
        {
            executor.DeferredPurgesForTests.TestInterceptBeforePurge = null;
            releasePurge.TrySetResult();
        }

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        await AssertDataGoneAsync(database, keys);
        Assert.IsFalse(await CounterExistsAsync(database, sequenceId));
    }

    /// <summary>
    /// The checkpoint of the drop fails every attempt, so neither the table key's delete nor the purge record
    /// reaches the disk. The statement then starts no purge: without the record, a purge stopped part-way
    /// would leave data that nothing names. The node keeps the drop pending, and the reconciliation that
    /// follows a WAL restore writes it: the table key goes, the record and the sequence's catalog key are
    /// written and deleted in the same transaction, and every later open finds the table dropped.
    /// </summary>
    [Test]
    public async Task ACheckpointThatFailsEveryAttempt_StartsNoPurge_AndTheReconciliationWritesTheDrop()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);

        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));
        string sequenceId = database.Schema.Sequences["robots_n_seq"].Id!;

        executor.Catalogs.TestPersistCheckpointException = new InvalidOperationException("test: every checkpoint attempt fails");
        try
        {
            ExecuteDDLSQLResult result = await Ddl(executor, dbname, "DROP TABLE robots FORCE");
            Assert.IsTrue(result.Success, "the committed schema change stands");
        }
        finally
        {
            executor.Catalogs.TestPersistCheckpointException = null;
        }

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.IsFalse(database.Schema.Tables.ContainsKey("robots"));
        Assert.IsFalse(database.Schema.Sequences.ContainsKey("robots_n_seq"), "the delta took the owned sequence");
        Assert.IsTrue(await MetaKeyExistsAsync(database, MetaKeys.TableKey(database.Id, keys.TableId)), "the failed checkpoint left the table key");
        Assert.IsEmpty(await ReadPurgeRecordsAsync(database), "no record is on disk");
        await AssertDataPresentAsync(database, keys);

        // The reconciliation a recovered node runs after replaying its committed tail.
        await executor.Catalogs.PersistFullSchemaCheckpointAsync(database);

        Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.TableKey(database.Id, keys.TableId)), "the reconciliation deleted the table key");
        Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.SequenceKey(database.Id, sequenceId)), "and the owned sequence's catalog key");
        List<DeferredPurgeRecord> records = await ReadPurgeRecordsAsync(database);
        AssertRecordNamesTheTable(records, keys);
        CollectionAssert.AreEqual(new[] { sequenceId }, records[0].SequenceIds, "the record names the counter");

        await executor.CloseDatabase(new CloseDatabaseTicket(dbname));
        DatabaseDescriptor reopened = await executor.OpenDatabase(dbname);
        Assert.IsFalse(reopened.Schema.Tables.ContainsKey("robots"), "the table stays dropped after a reopen");

        Assert.AreEqual(1, await executor.DeferredPurgesForTests.RunDueAsync(reopened));
        await AssertDataGoneAsync(reopened, keys);
        Assert.IsFalse(await CounterExistsAsync(reopened, sequenceId));

        await executor.CloseDatabase(new CloseDatabaseTicket(dbname));
        DatabaseDescriptor reopenedAgain = await executor.OpenDatabase(dbname);
        Assert.IsFalse(reopenedAgain.Schema.Tables.ContainsKey("robots"), "and after a second reopen");
        Assert.IsFalse(reopenedAgain.Schema.Sequences.ContainsKey("robots_n_seq"));
    }

    /// <summary>
    /// The owned sequence leaves the schema in the delta of the drop, on every node, and its catalog key in
    /// the checkpoint that writes the purge record. Its counter stays until the purge, which deletes it by the
    /// id the record names.
    /// </summary>
    [Test]
    public async Task TheOwnedSequence_LeavesTheSchemaWithTheTable_AndThePurgeDeletesItsCounter()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);

        string sequenceId = database.Schema.Sequences["robots_n_seq"].Id!;
        Assert.IsTrue(await CounterExistsAsync(database, sequenceId));

        executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = true;
        try
        {
            await Ddl(executor, dbname, "DROP TABLE robots FORCE");
        }
        finally
        {
            executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = false;
        }

        Assert.IsFalse(database.Schema.Sequences.ContainsKey("robots_n_seq"), "the sequence left the schema with its table");
        Assert.IsNull(database.Schema.FindSequenceById(sequenceId));
        Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.SequenceKey(database.Id, sequenceId)), "its catalog key went in the drop's checkpoint");
        Assert.IsTrue(await CounterExistsAsync(database, sequenceId), "the counter waits for the purge");
        CollectionAssert.AreEqual(new[] { sequenceId }, (await ReadPurgeRecordsAsync(database)).Single().SequenceIds);

        Assert.AreEqual(1, await executor.DeferredPurgesForTests.RunDueAsync(database));
        Assert.IsFalse(await CounterExistsAsync(database, sequenceId), "the purge deleted the counter");
    }

    /// <summary>
    /// The record of a table with no identity column names no sequence, so its purge reads no sequence
    /// metadata: the scan of the meta bucket for owned sequences does not run.
    /// </summary>
    [Test]
    public async Task ThePurgeOfATableWithNoOwnedSequence_ScansNoSequenceMetadata()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await Ddl(executor, dbname, "CREATE TABLE plain (id int64 PRIMARY KEY, v int64)");
        await NonQuery(executor, dbname, "INSERT INTO plain (id, v) VALUES (1, 1)");

        long scansBefore = Interlocked.Read(ref DatabaseDropper.OwnedSequenceScansForTesting);

        await Ddl(executor, dbname, "DROP TABLE plain FORCE");
        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.IsEmpty(await ReadPurgeRecordsAsync(database), "the purge finished");
        Assert.AreEqual(scansBefore, Interlocked.Read(ref DatabaseDropper.OwnedSequenceScansForTesting), "the purge scanned no sequence metadata");
    }

    /// <summary>
    /// A first <c>TRUNCATE</c> retires the rows under the relation's own id, with an orphan record and a frozen
    /// catalog under that id. A <c>FORCE</c> drop afterwards purges the live generation only, and leaves the
    /// retired one, its record and its catalog to the orphan reclaim, which removes them after retention.
    /// </summary>
    [Test]
    public async Task AForceDropAfterTruncate_KeepsTheRetiredGeneration_ForItsOwnReclaim()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions with { OrphanRetentionMs = 1 });
        await SetupRobotsAsync(executor, dbname);

        string tableId = database.Schema.Tables["robots"].Id!;
        string retiredRows = KvKeyBuilder.RowSpaceOf(database.Id, tableId);

        await Ddl(executor, dbname, "TRUNCATE TABLE robots");
        await NonQuery(executor, dbname, "INSERT INTO robots (id, name, year, body) VALUES (gen_id(), 'd', 2002, 'short')");

        TableKeys live = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));
        Assert.AreNotEqual(tableId, live.StorageId, "the truncate moved the rows to a new storage id");

        await Ddl(executor, dbname, "DROP TABLE robots FORCE");
        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.AreEqual(0, await CountKeysAsync(database, live.RowSpace), "the live generation is purged");
        Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.KeyspaceCatalogKey(database.Id, live.StorageId)));

        Assert.AreEqual(3, await CountKeysAsync(database, retiredRows), "the retired generation is left to its own reclaim");
        Assert.IsTrue(await MetaKeyExistsAsync(database, MetaKeys.KeyspaceCatalogKey(database.Id, tableId)), "with its frozen catalog");
        List<OrphanTableRecord> orphans = await new CatalogsManager(logger).LoadTableOrphansAsync(database);
        Assert.AreEqual(1, orphans.Count, "and its record");
        Assert.AreEqual(OrphanKind.RetiredContents, orphans[0].Kind);

        await Task.Delay(20);
        Assert.GreaterOrEqual(await executor.RunOrphanReclaimForTestsAsync(), 1);

        Assert.AreEqual(0, await CountKeysAsync(database, retiredRows), "the reclaim removed the retired rows");
        Assert.IsEmpty(await new CatalogsManager(logger).LoadTableOrphansAsync(database));
    }

    /// <summary>
    /// The retired generation of a first <c>TRUNCATE</c> is relinked as another relation, which reads it under
    /// the old relation id as its storage id. A <c>FORCE</c> drop of the source afterwards leaves that storage
    /// and its catalog alone.
    /// </summary>
    [Test]
    public async Task AForceDropAfterARelinkOfTheRetiredGeneration_LeavesTheRelinkedRelationWhole()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);

        string tableId = database.Schema.Tables["robots"].Id!;

        await Ddl(executor, dbname, "TRUNCATE TABLE robots");
        await Ddl(executor, dbname, $"CREATE TABLE robots_before RELINK TO '{OrphanTableRecord.RetiredContentsId(tableId)}'");
        Assert.AreEqual(tableId, database.Schema.Tables["robots_before"].EffectiveStorageId);

        await Ddl(executor, dbname, "DROP TABLE robots FORCE");
        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.IsTrue(await MetaKeyExistsAsync(database, MetaKeys.KeyspaceCatalogKey(database.Id, tableId)), "the relinked relation keeps its catalog");
        Assert.AreEqual(3, (await Query(executor, dbname, "SELECT name FROM robots_before")).Count, "and every row");
        Assert.AreEqual(2, (await Query(executor, dbname, "SELECT name FROM robots_before WHERE year = 2000")).Count, "and its index");

        // Its own drop purges the storage it reads.
        TableKeys relinked = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots_before")));
        await Ddl(executor, dbname, "DROP TABLE robots_before FORCE");
        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();
        Assert.AreEqual(0, await CountKeysAsync(database, relinked.RowSpace));
        Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.KeyspaceCatalogKey(database.Id, tableId)));
    }

    /// <summary>
    /// A branch database has no key-space catalog for a table it inherited, so after a drop of that table its
    /// own rows are named only by the purge record. A <c>DROP DATABASE</c> of the branch before the purge runs
    /// finds them through the record, and removes them before it deletes the meta family.
    /// </summary>
    [Test]
    public async Task DroppingABranchBeforeItsTablePurge_RemovesTheRowsTheRecordNames()
    {
        (string rootName, DatabaseDescriptor root, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await Ddl(executor, rootName, "CREATE TABLE sensors (id oid PRIMARY KEY, reading int64, notes string)");
        await Ddl(executor, rootName, "CREATE INDEX reading_idx ON sensors (reading)");
        await NonQuery(executor, rootName, "INSERT INTO sensors (id, reading, notes) VALUES (gen_id(), 10, 'root')");

        string branchName = "db_" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor branch = await executor.CreateDatabase(new CreateDatabaseTicket(branchName, ifNotExists: false, branchFrom: rootName));
        TrackDatabase(branchName, executor);

        await NonQuery(executor, branchName, $"INSERT INTO sensors (id, reading, notes) VALUES (gen_id(), 99, '{LargeBody}')");

        TableKeys keys = KeysOf(branch, await executor.OpenTable(new OpenTableTicket(branchName, "sensors")));
        Assert.AreEqual(1, await CountKeysAsync(branch, keys.RowSpace));
        Assert.AreEqual(1, await CountKeysAsync(branch, keys.LargeValueSpace));

        executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = true;
        try
        {
            await Ddl(executor, branchName, "DROP TABLE sensors");
        }
        finally
        {
            executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = false;
        }

        Assert.AreEqual(1, (await ReadPurgeRecordsAsync(branch)).Count, "the purge has not run");

        await executor.DropDatabase(new DropDatabaseTicket(branchName, ifExists: false));

        // Counted by the saved branch id: the branch is gone, its key spaces must be too.
        Assert.AreEqual(0, await CountKeysAsync(root, keys.RowSpace), "no branch row is left");
        Assert.AreEqual(0, await CountKeysAsync(root, keys.LargeValueSpace), "no branch out-of-line value is left");
        foreach (string indexSpace in keys.IndexSpaces)
            Assert.AreEqual(0, await CountKeysAsync(root, indexSpace), "no branch index entry is left");

        Assert.AreEqual(1, (await Query(executor, rootName, "SELECT reading FROM sensors")).Count, "the parent keeps its row");
    }

    /// <summary>
    /// The purge stops after its first batch, as a crash would stop it. The record stays, because it is
    /// deleted only after every key space is confirmed empty, and the run after a reopen finishes the purge.
    /// </summary>
    [Test]
    public async Task APurgeStoppedPartWay_IsFinishedAfterAReopen()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions with { KeyspacePurgeBatchSize = 1 });
        await SetupRobotsAsync(executor, dbname);

        TableKeys keys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        DatabaseDropper.TestInterceptAfterPurgeBatch = bucket =>
            string.Equals(bucket, keys.RowSpace, StringComparison.Ordinal)
                ? throw new InvalidOperationException("test: the node stopped in the middle of the purge")
                : Task.CompletedTask;
        try
        {
            await Ddl(executor, dbname, "DROP TABLE robots FORCE");
            await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();
        }
        finally
        {
            DatabaseDropper.TestInterceptAfterPurgeBatch = null;
        }

        Assert.AreEqual(2, await CountKeysAsync(database, keys.RowSpace), "the purge stopped after one row");
        AssertRecordNamesTheTable(await ReadPurgeRecordsAsync(database), keys);

        await executor.CloseDatabase(new CloseDatabaseTicket(dbname));
        DatabaseDescriptor reopened = await executor.OpenDatabase(dbname);

        Assert.AreEqual(1, await executor.DeferredPurgesForTests.RunDueAsync(reopened), "the run after the reopen finishes the record");
        await AssertDataGoneAsync(reopened, keys);
    }

    /// <summary>
    /// A <c>FORCE</c> drop inside a transaction writes its record with the change set; one outside a transaction
    /// writes its record in the drop's checkpoint. The two kinds of record live side by side in one database,
    /// with ids that cannot collide, and one run finishes both.
    /// </summary>
    [Test]
    public async Task RecordsOfAChangeSetAndOfAnAutocommitDrop_DoNotInterfere()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions with { TransactionalDdlEnabled = true });
        await Ddl(executor, dbname, "CREATE TABLE a (id int64 PRIMARY KEY, v int64)");
        await Ddl(executor, dbname, "CREATE TABLE b (id int64 PRIMARY KEY, v int64)");
        await NonQuery(executor, dbname, "INSERT INTO a (id, v) VALUES (1, 1), (2, 2)");
        await NonQuery(executor, dbname, "INSERT INTO b (id, v) VALUES (1, 1), (2, 2)");

        TableKeys keysA = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "a")));
        TableKeys keysB = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "b")));

        executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = true;
        try
        {
            KvTransaction tx = await database.Transactions.BeginAsync();
            tx.MarkSessionOwned();
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, "DROP TABLE a FORCE", null));
            await database.Transactions.CommitAsync(tx);

            await Ddl(executor, dbname, "DROP TABLE b FORCE");
        }
        finally
        {
            executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = false;
        }

        List<DeferredPurgeRecord> records = await ReadPurgeRecordsAsync(database);
        Assert.AreEqual(2, records.Count);

        DeferredPurgeRecord ofChangeSet = records.Single(r => r.TableId == keysA.TableId);
        DeferredPurgeRecord ofAutocommit = records.Single(r => r.TableId == keysB.TableId);
        Assert.IsNotEmpty(ofChangeSet.ChangeSetId, "the transaction's record belongs to its change set");
        Assert.AreEqual("", ofAutocommit.ChangeSetId);
        Assert.AreEqual(DeferredPurgeRecord.DroppedTablePurgeId(keysB.StorageId, keysB.TableId), ofAutocommit.PurgeId);
        Assert.AreNotEqual(ofChangeSet.PurgeId, ofAutocommit.PurgeId);

        Assert.AreEqual(2, await executor.DeferredPurgesForTests.RunDueAsync(database), "one run finishes both records");
        Assert.AreEqual(0, await CountKeysAsync(database, keysA.RowSpace));
        Assert.AreEqual(0, await CountKeysAsync(database, keysB.RowSpace));
        Assert.IsEmpty(await ReadPurgeRecordsAsync(database));
    }

    /// <summary>
    /// A table created under the same name while the purge of the old one runs gets a new table id, so it
    /// reads none of the old rows, and the purge does not touch its rows.
    /// </summary>
    [Test]
    public async Task CreateTableOfTheSameName_DuringThePurge_ReadsNoneOfTheOldRows()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await SetupRobotsAsync(executor, dbname);

        TableKeys oldKeys = KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "robots")));

        TaskCompletionSource releasePurge = new(TaskCreationOptions.RunContinuationsAsynchronously);
        executor.DeferredPurgesForTests.TestInterceptBeforePurge = () => releasePurge.Task;
        try
        {
            await Ddl(executor, dbname, "DROP TABLE robots FORCE");

            await Ddl(executor, dbname, "CREATE TABLE robots (id oid PRIMARY KEY, name string, year int64)");
            await NonQuery(executor, dbname, "INSERT INTO robots (id, name, year) VALUES (gen_id(), 'new', 1999)");

            Assert.AreNotEqual(oldKeys.TableId, database.Schema.Tables["robots"].Id, "the new table has a new id");
            Assert.AreEqual(1, (await Query(executor, dbname, "SELECT id FROM robots")).Count, "the new table reads only its own row");
        }
        finally
        {
            executor.DeferredPurgesForTests.TestInterceptBeforePurge = null;
            releasePurge.TrySetResult();
        }

        await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.AreEqual(0, await CountKeysAsync(database, oldKeys.RowSpace), "the old rows are gone");
        List<QueryResultRow> rows = await Query(executor, dbname, "SELECT name FROM robots");
        Assert.AreEqual(1, rows.Count, "the purge left the new table's row alone");
        Assert.AreEqual("new", rows[0].Row["name"].StrValue);
    }

    /// <summary>A table of 1200 rows, more than two scan pages, and its key spaces.</summary>
    private async Task<(string dbname, DatabaseDescriptor database, CommandExecutor executor, TableKeys keys)> SetupBigTableAsync()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await Ddl(executor, dbname, "CREATE TABLE big (id int64 PRIMARY KEY, v int64)");
        await NonQuery(executor, dbname, "INSERT INTO big (id, v) VALUES " + string.Join(", ", Enumerable.Range(1, BigRowCount).Select(i => $"({i}, {i})")));

        return (dbname, database, executor, KeysOf(database, await executor.OpenTable(new OpenTableTicket(dbname, "big"))));
    }

    private const int BigRowCount = 1200;

    /// <summary>
    /// A scan in a Read Committed read-only transaction takes no lock and reads at the snapshot of its
    /// statement. The purge deletes with tombstones at later timestamps, and the store keeps the earlier
    /// versions, so a scan that started before the drop returns every row, even when the purge emptied the
    /// key space before the scan read its later pages.
    /// </summary>
    [Test]
    public async Task AReadCommittedScanOpenedBeforeTheDrop_ReadsEveryRow_AfterThePurgeEmptiedTheKeySpace()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, TableKeys keys) = await SetupBigTableAsync();

        KvTransaction readTx = await database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadOnly);
        int read = 0;
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(readTx, dbname, "SELECT id FROM big", null));

            await using IAsyncEnumerator<QueryResultRow> rows = cursor.GetAsyncEnumerator();
            Assert.IsTrue(await rows.MoveNextAsync(), "the scan read its first row before the drop");
            read++;

            await Ddl(executor, dbname, "DROP TABLE big FORCE").WaitAsync(TimeSpan.FromSeconds(60));
            await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync().WaitAsync(TimeSpan.FromSeconds(60));
            Assert.AreEqual(0, await CountKeysAsync(database, keys.RowSpace), "the purge emptied the row key space");

            while (await rows.MoveNextAsync())
                read++;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(readTx);
        }

        Assert.AreEqual(BigRowCount, read, "the scan returned every row as of its snapshot");
    }

    /// <summary>
    /// A scan in a Serializable read-write transaction locks the rows it reads. The purge cannot delete a
    /// locked row, so it stops with the record kept, the scan returns every row, and a run after the
    /// transaction ended removes the data.
    /// </summary>
    [Test]
    public async Task ASerializableScanOpenedBeforeTheDrop_KeepsItsRows_AndALaterRunFinishesThePurge()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, TableKeys keys) = await SetupBigTableAsync();

        KvTransaction readTx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        int read = 0;
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(readTx, dbname, "SELECT id FROM big", null));

            await using IAsyncEnumerator<QueryResultRow> rows = cursor.GetAsyncEnumerator();
            Assert.IsTrue(await rows.MoveNextAsync(), "the scan read its first row before the drop");
            read++;

            await Ddl(executor, dbname, "DROP TABLE big FORCE").WaitAsync(TimeSpan.FromSeconds(60));
            await executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync().WaitAsync(TimeSpan.FromSeconds(120));

            Assert.Greater(await CountKeysAsync(database, keys.RowSpace), 0, "the purge did not delete rows the scan holds");
            Assert.AreEqual(1, (await ReadPurgeRecordsAsync(database)).Count, "the record stays for a later run");

            while (await rows.MoveNextAsync())
                read++;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(readTx);
        }

        Assert.AreEqual(BigRowCount, read, "the scan returned every row");

        Assert.AreEqual(1, await executor.DeferredPurgesForTests.RunDueAsync(database), "the run after the transaction ended finishes the record");
        Assert.AreEqual(0, await CountKeysAsync(database, keys.RowSpace));
        Assert.IsEmpty(await ReadPurgeRecordsAsync(database));
    }

    /// <summary>
    /// A drop in a branch database has no retention either. The record removes only the branch's own entries
    /// for the table: the inherited rows live under the parent, which still reads them.
    /// </summary>
    [Test]
    public async Task BranchDrop_WhoseDdlCommitFails_PurgesOnlyTheBranchOverlay()
    {
        (string rootName, DatabaseDescriptor root, CommandExecutor executor) = await CreateDatabase(TestOptions);
        await Ddl(executor, rootName, "CREATE TABLE sensors (id oid PRIMARY KEY, reading int64)");
        await Ddl(executor, rootName, "CREATE INDEX reading_idx ON sensors (reading)");
        await NonQuery(executor, rootName, "INSERT INTO sensors (id, reading) VALUES (gen_id(), 10)");
        await NonQuery(executor, rootName, "INSERT INTO sensors (id, reading) VALUES (gen_id(), 20)");

        string branchName = "db_" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor branch = await executor.CreateDatabase(new CreateDatabaseTicket(branchName, ifNotExists: false, branchFrom: rootName));
        TrackDatabase(branchName, executor);

        await NonQuery(executor, branchName, "INSERT INTO sensors (id, reading) VALUES (gen_id(), 99)");

        TableKeys keys = KeysOf(branch, await executor.OpenTable(new OpenTableTicket(branchName, "sensors")));
        Assert.AreEqual(1, await CountKeysAsync(branch, keys.RowSpace), "the branch holds one row of its own");

        executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = true;
        executor.TestInterceptBeforeDdlCommit = () => throw new OperationCanceledException("test: the DDL commit did not finish in time");
        try
        {
            ExecuteDDLSQLResult result = await Ddl(executor, branchName, "DROP TABLE sensors");
            Assert.IsTrue(result.Success, "the table is dropped, so the statement reports the drop");
        }
        finally
        {
            executor.TestInterceptBeforeDdlCommit = null;
            executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = false;
        }

        Assert.IsFalse(branch.Schema.Tables.ContainsKey("sensors"));
        AssertRecordNamesTheTable(await ReadPurgeRecordsAsync(branch), keys);
        Assert.AreEqual(1, await CountKeysAsync(branch, keys.RowSpace), "the statement removed nothing");

        Assert.AreEqual(1, await executor.DeferredPurgesForTests.RunDueAsync(branch));

        Assert.AreEqual(0, await CountKeysAsync(branch, keys.RowSpace), "the branch's own row is gone");
        foreach (string indexSpace in keys.IndexSpaces)
            Assert.AreEqual(0, await CountKeysAsync(branch, indexSpace), "the branch's own index entries are gone");
        Assert.IsEmpty(await ReadPurgeRecordsAsync(branch));

        Assert.AreEqual(2, (await Query(executor, rootName, "SELECT reading FROM sensors")).Count, "the parent keeps both rows");
        Assert.AreEqual(2, (await Query(executor, rootName, "SELECT reading FROM sensors WHERE reading >= 10")).Count, "and its index");
    }

    /// <summary>
    /// A <c>CREATE TABLE ... AS SELECT</c> whose load fails drops the table it created with <c>FORCE</c>. That
    /// drop leaves a purge record like any other, and the run removes the key spaces of the table.
    /// </summary>
    [Test]
    public async Task CreateTableAsSelect_ThatFailsToLoad_LeavesNoTableAndNoKeys()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateDatabase(TestOptions with { MaxMutationsPerTransaction = 2 });

        await Ddl(executor, dbname, "CREATE TABLE src (id oid PRIMARY KEY, name string)");
        for (int i = 0; i < 5; i++)
            await NonQuery(executor, dbname, $"INSERT INTO src (id, name) VALUES (gen_id(), 'row {i}')");

        executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = true;
        try
        {
            Assert.ThrowsAsync<CamusDBException>(async () => await Ddl(executor, dbname, "CREATE TABLE copied AS SELECT id, name FROM src"));
        }
        finally
        {
            executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = false;
        }

        Assert.IsFalse(database.Schema.Tables.ContainsKey("copied"), "the compensating drop removed the table");

        List<DeferredPurgeRecord> records = await ReadPurgeRecordsAsync(database);
        Assert.AreEqual(1, records.Count, "the compensating drop left a purge record");
        string rowSpace = KvKeyBuilder.RowSpaceOf(database.Id, records[0].StorageId);

        Assert.AreEqual(1, await executor.DeferredPurgesForTests.RunDueAsync(database));
        Assert.AreEqual(0, await CountKeysAsync(database, rowSpace), "no row of the failed load is left");
        Assert.IsEmpty(await ReadPurgeRecordsAsync(database));

        // The name is free again.
        await Ddl(executor, dbname, "CREATE TABLE copied (id oid PRIMARY KEY)");
        Assert.IsTrue(database.Schema.Tables.ContainsKey("copied"));
    }
}
