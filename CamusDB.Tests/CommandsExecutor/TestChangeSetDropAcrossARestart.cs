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
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A <c>DROP TABLE</c> inside a transaction whose publish checkpoint failed every attempt, and two real
/// restarts on the same RocksDB data directory. The first restart replays the publish from the schema log
/// and writes the full checkpoint after the replay; the second loads that checkpoint and skips the log up to
/// its version. The drop must be in the full checkpoint: the table key deleted, with the orphan record of a
/// deferred drop, and no second purge record for a drop without retention, whose change set wrote its own.
/// </summary>
// Serial: boots embedded Kahuna nodes on a data directory.
[TestFixture]
[NonParallelizable]
internal sealed class TestChangeSetDropAcrossARestart
{
    private static readonly TimeSpan Soon = TimeSpan.FromSeconds(60);

    /// <summary>The node before the restarts: no sweep, so nothing but the statement starts a purge.</summary>
    private static readonly CamusDBOptions BeforeTheRestart = CamusDBOptions.Default with
    {
        CoordinatorJobSweepIntervalMs = 0,
        TransactionalDdlEnabled = true,
    };

    /// <summary>The nodes after a restart: a short sweep, so a due purge runs with no test call.</summary>
    private static readonly CamusDBOptions AfterTheRestart = BeforeTheRestart with { CoordinatorJobSweepIntervalMs = 200 };

    private string dataPath = "";

    private string dbname = "";

    [SetUp]
    public void SetUp()
    {
        dataPath = Path.Combine(Path.GetTempPath(), "camusdb-changeset-drop-" + Guid.NewGuid().ToString("n"));
        Directory.CreateDirectory(dataPath);
        dbname = "csdrop" + Guid.NewGuid().ToString("n");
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

    private async Task<List<(long Id, string? Extra)>> RowsAsync(CommandExecutor executor, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

            List<(long, string?)> rows = [];
            await foreach (QueryResultRow row in cursor)
                rows.Add((row.Row["id"].LongValue, row.Row.TryGetValue("extra", out ColumnValue? extra) && extra.Type == ColumnType.String ? extra.StrValue : null));

            return rows;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>A database with table <c>gone</c> holding the ids 1, 2 and 3. Returns the id of the table.</summary>
    private async Task<string> SetupAsync(CommandExecutor executor, string columns = "id int64 PRIMARY KEY, name string")
    {
        await executor.CreateDatabase(new CreateDatabaseTicket(name: dbname, ifNotExists: false));
        await Ddl(executor, $"CREATE TABLE gone ({columns})");
        await NonQuery(executor, "INSERT INTO gone (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')");

        return (await executor.OpenTable(new OpenTableTicket(dbname, "gone"))).Id;
    }

    /// <summary>
    /// Runs <paramref name="statements"/> in one transaction and commits it while every checkpoint attempt of
    /// its publish fails. The checkpoint of the pending entry before it commits. Returns the schema version
    /// after the publish.
    /// </summary>
    private async Task<long> CommitWithTheLostPublishCheckpointAsync(CommandExecutor executor, params string[] statements)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);

        executor.Catalogs.TestFailCheckpointOf = entry => entry.Op == SchemaOp.PublishChangeSet;
        try
        {
            KvTransaction tx = await database.Transactions.BeginAsync();
            tx.MarkSessionOwned();
            try
            {
                foreach (string sql in statements)
                {
                    if (sql.StartsWith("INSERT", StringComparison.OrdinalIgnoreCase))
                        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
                    else
                        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));
                }

                await database.Transactions.CommitAsync(tx);
            }
            finally
            {
                await database.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }
        finally
        {
            executor.Catalogs.TestFailCheckpointOf = null;
        }

        Assert.IsFalse(database.Schema.Tables.ContainsKey("gone"), "the publish applied");
        Assert.IsTrue(database.SchemaSubsystemDegraded, "every attempt of the publish checkpoint failed");
        Assert.AreEqual(database.Schema.SchemaVersion - 1, await SchemaLoader.TryReadPersistedVersionAsync(database), "the persisted version is at the pending entry");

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

    private static async Task<bool> MetaKeyExistsAsync(DatabaseDescriptor database, string key)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await database.Kahuna.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None);

        return type == KeyValueResponseType.Get && entry?.Value is { Length: > 0 };
    }

    private static async Task<int> CountKeysAsync(DatabaseDescriptor database, string keySpace)
    {
        string prefix = keySpace + "/";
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

    private static async Task<int> CountPurgeRecordsAsync(DatabaseDescriptor database)
    {
        string prefix = MetaKeys.PurgeKeyPrefix(database.Id);
        int count = 0;

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in database.Kahuna.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, MetaKeys.MetaBucketPrefix(database.Id), null, true, null, true, 1000,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None))
        {
            if (key.StartsWith(prefix, StringComparison.Ordinal) && entry.Value is { Length: > 0 })
                count++;
        }

        return count;
    }

    /// <summary>
    /// Restarts on the data directory and waits until the replay reaches <paramref name="head"/> and the full
    /// checkpoint after it is on disk, then checks <paramref name="afterTheReplay"/> and restarts again. The
    /// node of the second restart loads only that checkpoint.
    /// </summary>
    private async Task<StandaloneRocksDbNode> RestartTwiceAsync(long head, Func<DatabaseDescriptor, Task>? afterTheReplay = null)
    {
        await using (StandaloneRocksDbNode replay = await StandaloneRocksDbNode.StartAsync(dataPath, AfterTheRestart))
        {
            DatabaseDescriptor database = await replay.Executor.OpenDatabase(dbname);

            await WaitUntilAsync(
                async () => database.Schema.SchemaVersion == head && await SchemaLoader.TryReadPersistedVersionAsync(database) == head,
                "the restarted node replayed the publish and wrote the full checkpoint");

            Assert.IsFalse(database.Schema.Tables.ContainsKey("gone"), "the replay keeps the table dropped");

            if (afterTheReplay is not null)
                await afterTheReplay(database);
        }

        return await StandaloneRocksDbNode.StartAsync(dataPath, AfterTheRestart);
    }

    [Test]
    public async Task ADeferredDropWhosePublishCheckpointWasLost_StaysDroppedAcrossTwoRestarts_AndRelinkBringsItsRowsBack()
    {
        string tableId;
        long head;

        await using (StandaloneRocksDbNode first = await StandaloneRocksDbNode.StartAsync(dataPath, BeforeTheRestart))
        {
            tableId = await SetupAsync(first.Executor);
            head = await CommitWithTheLostPublishCheckpointAsync(first.Executor, "DROP TABLE gone");
        }

        await using StandaloneRocksDbNode last = await RestartTwiceAsync(head);
        DatabaseDescriptor database = await last.Executor.OpenDatabase(dbname);

        Assert.IsFalse(database.Schema.Tables.ContainsKey("gone"), "the checkpoint the last node loads has no table key");
        Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.TableKey(database.Id, tableId)), "the table key is deleted");
        Assert.IsTrue(await MetaKeyExistsAsync(database, MetaKeys.OrphanKey(database.Id, tableId)), "the orphan record keeps the rows reachable");

        await Ddl(last.Executor, $"CREATE TABLE back RELINK TO '{tableId}'");
        CollectionAssert.AreEqual(new long[] { 1, 2, 3 }, (await RowsAsync(last.Executor, "SELECT id FROM back ORDER BY id")).ConvertAll(row => row.Id));
    }

    /// <summary>
    /// The transaction adds a column, writes a row with it and drops the table. The persisted table key holds
    /// the layout before the column, so the orphan record must come from the table as it was right before the
    /// drop, or the row the transaction wrote could not be read after a <c>RELINK</c>.
    /// </summary>
    [Test]
    public async Task ADeferredDropAfterAnAlterInTheSameTransaction_KeepsTheLayoutOfItsLastRow()
    {
        string tableId;
        long head;

        await using (StandaloneRocksDbNode first = await StandaloneRocksDbNode.StartAsync(dataPath, BeforeTheRestart))
        {
            tableId = await SetupAsync(first.Executor);
            head = await CommitWithTheLostPublishCheckpointAsync(first.Executor,
                "ALTER TABLE gone ADD COLUMN extra string",
                "INSERT INTO gone (id, name, extra) VALUES (4, 'd', 'x')",
                "DROP TABLE gone");
        }

        await using StandaloneRocksDbNode last = await RestartTwiceAsync(head);
        DatabaseDescriptor database = await last.Executor.OpenDatabase(dbname);

        Assert.IsFalse(database.Schema.Tables.ContainsKey("gone"));

        await Ddl(last.Executor, $"CREATE TABLE back RELINK TO '{tableId}'");
        CollectionAssert.AreEqual(
            new (long, string?)[] { (1, null), (2, null), (3, null), (4, "x") },
            await RowsAsync(last.Executor, "SELECT id, extra FROM back ORDER BY id"));
    }

    [Test]
    public async Task AForceDropWhosePublishCheckpointWasLost_StaysDroppedAcrossTwoRestarts_WithOnlyTheRecordOfItsChangeSet()
    {
        string tableId;
        string storageId;
        long head;

        await using (StandaloneRocksDbNode first = await StandaloneRocksDbNode.StartAsync(dataPath, BeforeTheRestart))
        {
            tableId = await SetupAsync(first.Executor, "id int64 PRIMARY KEY, name string, n serial");
            storageId = (await first.Executor.OpenTable(new OpenTableTicket(dbname, "gone"))).Schema.EffectiveStorageId;
            head = await CommitWithTheLostPublishCheckpointAsync(first.Executor, "DROP TABLE gone FORCE");
        }

        string autocommitRecord = "";

        await using StandaloneRocksDbNode last = await RestartTwiceAsync(head, async database =>
        {
            autocommitRecord = MetaKeys.PurgeKey(database.Id, DeferredPurgeRecord.DroppedTablePurgeId(storageId, tableId));
            Assert.IsFalse(await MetaKeyExistsAsync(database, autocommitRecord), "the full checkpoint writes no purge record of its own");
        });
        DatabaseDescriptor database = await last.Executor.OpenDatabase(dbname);

        Assert.IsFalse(database.Schema.Tables.ContainsKey("gone"), "the checkpoint the last node loads has no table key");
        Assert.IsFalse(database.Schema.Sequences.ContainsKey("gone_n_seq"), "the owned sequence stays dropped");
        Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.TableKey(database.Id, tableId)), "the table key is deleted");
        Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.OrphanKey(database.Id, tableId)), "a drop without retention keeps no orphan record");

        await WaitUntilAsync(
            async () => await CountKeysAsync(database, KvKeyBuilder.RowSpaceOf(database.Id, storageId)) == 0 && await CountPurgeRecordsAsync(database) == 0,
            "the purge of the change set removes the rows and its record");

        Assert.IsFalse(await MetaKeyExistsAsync(database, autocommitRecord), "no other purge record named the table");
    }
}
