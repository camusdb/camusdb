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
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kahuna.Shared.Sequences;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Config.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A <c>DROP TABLE … FORCE</c> and a real restart: the node stops, and a new node starts on the same RocksDB
/// data directory. The new node loads the schema checkpoint, replays the committed schema log from its WAL
/// (<c>SchemaReplicator.RestoreAsync</c>), and writes the full checkpoint after the replay. No test call
/// stands in for any of that, so these tests check the recovery that a restarted process runs: a drop whose
/// checkpoint was lost stays dropped, and a purge that the stop interrupted is finished by the next node.
/// </summary>
// Serial: boots embedded Kahuna nodes on a data directory and uses process-wide test hooks.
[TestFixture]
[NonParallelizable]
internal sealed class TestImmediateTableDropAcrossARestart
{
    private static readonly ILoggerFactory LoggerFactory =
        Microsoft.Extensions.Logging.LoggerFactory.Create(builder => builder.AddFilter("Camus", LogLevel.Warning));

    private static readonly TimeSpan Soon = TimeSpan.FromSeconds(60);

    /// <summary>Longer than <see cref="CamusDBOptions.LargeValueThresholdBytes"/>, so the cell is stored out of line.</summary>
    private static readonly string LargeBody = new('x', 3000);

    /// <summary>The node before the restart: no sweep, so only the statement starts a purge.</summary>
    private static readonly CamusDBOptions BeforeTheRestart = CamusDBOptions.Default with
    {
        CoordinatorJobSweepIntervalMs = 0,
        LargeValueCompressionEnabled = false,
        KeyspacePurgeBatchSize = 1,
    };

    /// <summary>The node after the restart: a short sweep, so the node finishes a purge with no test call.</summary>
    private static readonly CamusDBOptions AfterTheRestart = BeforeTheRestart with { CoordinatorJobSweepIntervalMs = 200 };

    private string dataPath = "";

    private string dbname = "";

    [SetUp]
    public void SetUp()
    {
        dataPath = Path.Combine(Path.GetTempPath(), "camusdb-drop-restart-" + Guid.NewGuid().ToString("n"));
        Directory.CreateDirectory(dataPath);
        dbname = "restart" + Guid.NewGuid().ToString("n");
    }

    [TearDown]
    public void TearDown()
    {
        DatabaseDropper.TestInterceptAfterPurgeBatch = null;
        try { Directory.Delete(dataPath, recursive: true); } catch { }
    }

    /// <summary>One standalone node on the data directory, its registry and its executor, closed in reverse order.</summary>
    private sealed class Node : IAsyncDisposable
    {
        private readonly EmbeddedKahuna kahuna;
        private readonly DatabaseRegistry registry;

        private Node(EmbeddedKahuna kahuna, DatabaseRegistry registry, CommandExecutor executor)
        {
            this.kahuna = kahuna;
            this.registry = registry;
            Executor = executor;
        }

        public CommandExecutor Executor { get; }

        public static async Task<Node> StartAsync(string dataPath, CamusDBOptions options)
        {
            EmbeddedKahunaOptions kahunaOptions = EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(dataPath, new KahunaOptionsConfig(), options);

            EmbeddedKahuna kahuna = new(kahunaOptions, LoggerFactory);
            await kahuna.StartAsync(CancellationToken.None);
            await kahuna.WaitForLeaderAsync("warmup", CancellationToken.None);

            DatabaseRegistry registry = await DatabaseRegistry.OpenAsync(kahuna, options);

            ILogger<ICamusDB> logger = LoggerFactory.CreateLogger<ICamusDB>();
            CommandExecutor executor = new(
                new CommandValidator(options), new CatalogsManager(logger), logger, options,
                sharedNode: kahuna, registry: registry, isClusterMode: false);

            return new Node(kahuna, registry, executor);
        }

        public async ValueTask DisposeAsync()
        {
            await Executor.DisposeAsync();
            await registry.DisposeAsync();
            await kahuna.DisposeAsync();
        }
    }

    /// <summary>The key spaces a table's data occupies, read while the table exists.</summary>
    private sealed record TableKeys(string TableId, string StorageId, string RowSpace, string LargeValueSpace, List<string> IndexSpaces, string SequenceId);

    private async Task<ExecuteDDLSQLResult> Ddl(CommandExecutor executor, string sql)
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

    private async Task NonQuery(CommandExecutor executor, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    /// <summary>
    /// A table with three rows, two secondary indexes, one out-of-line value and an identity column, whose
    /// owned sequence is <c>robots_n_seq</c>.
    /// </summary>
    private async Task<TableKeys> SetupRobotsAsync(CommandExecutor executor)
    {
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: dbname, ifNotExists: false));

        await Ddl(executor, "CREATE TABLE robots (id oid PRIMARY KEY, name string, year int64, body string, n serial)");
        await Ddl(executor, "CREATE INDEX year_idx ON robots (year)");
        await Ddl(executor, "CREATE INDEX name_idx ON robots (name)");
        await NonQuery(executor, "INSERT INTO robots (id, name, year, body) VALUES (gen_id(), 'a', 2000, 'short')");
        await NonQuery(executor, "INSERT INTO robots (id, name, year, body) VALUES (gen_id(), 'b', 2001, 'short')");
        await NonQuery(executor, $"INSERT INTO robots (id, name, year, body) VALUES (gen_id(), 'c', 2000, '{LargeBody}')");

        TableDescriptor table = await executor.OpenTable(new OpenTableTicket(dbname, "robots"));
        string storageId = table.Schema.EffectiveStorageId;
        List<string> indexSpaces = [.. table.AllIndexes.Values.Select(index => KvKeyBuilder.IndexSpaceOf(database.Id, storageId, index.KvId))];

        return new TableKeys(
            table.Id,
            storageId,
            KvKeyBuilder.RowSpaceOf(database.Id, storageId),
            KvKeyBuilder.LargeValueSpaceOf(database.Id, storageId),
            indexSpaces,
            database.Schema.Sequences["robots_n_seq"].Id!);
    }

    /// <summary>Counts the stored keys of <paramref name="keySpace"/>, with a plain read of the latest committed keys.</summary>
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

    private static async Task<bool> DataGoneAsync(DatabaseDescriptor database, TableKeys keys)
    {
        if (await CountKeysAsync(database, keys.RowSpace) != 0 || await CountKeysAsync(database, keys.LargeValueSpace) != 0)
            return false;

        foreach (string indexSpace in keys.IndexSpaces)
        {
            if (await CountKeysAsync(database, indexSpace) != 0)
                return false;
        }

        return !await MetaKeyExistsAsync(database, MetaKeys.TableKey(database.Id, keys.TableId))
            && await CountPurgeRecordsAsync(database) == 0
            && !await CounterExistsAsync(database, keys.SequenceId);
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, string what)
    {
        Stopwatch elapsed = Stopwatch.StartNew();
        while (!await condition())
        {
            if (elapsed.Elapsed > Soon)
                Assert.Fail($"timed out after {Soon.TotalSeconds} s waiting until {what}");

            await Task.Delay(50);
        }
    }

    /// <summary>
    /// The purge removes the row space first, then the out-of-line values, then the index spaces, so a purge
    /// stopped in the row space leaves every out-of-line value and index entry on disk.
    /// </summary>
    private static async Task AssertDataPresentAsync(DatabaseDescriptor database, TableKeys keys, int rows)
    {
        Assert.AreEqual(rows, await CountKeysAsync(database, keys.RowSpace), $"{rows} rows are on disk");
        Assert.AreEqual(1, await CountKeysAsync(database, keys.LargeValueSpace), "the out-of-line value is on disk");

        foreach (string indexSpace in keys.IndexSpaces)
            Assert.AreEqual(3, await CountKeysAsync(database, indexSpace), $"every entry of {indexSpace} is on disk");

        Assert.IsTrue(await CounterExistsAsync(database, keys.SequenceId), "the owned sequence's counter is on disk");
    }

    /// <summary>
    /// Every checkpoint attempt of the drop fails, so the table key stays on disk and no purge record is
    /// written. The node stops with the drop only in its schema log. The next node replays the log, and the
    /// checkpoint it writes after the replay deletes the table key and writes the purge record; its sweep
    /// then removes the data. A third node opens the database with the table still dropped.
    /// </summary>
    [Test]
    public async Task ADropWhoseCheckpointFailedEveryAttempt_StaysDroppedAfterARestart_AndTheNextNodeRemovesItsData()
    {
        TableKeys keys;

        await using (Node first = await Node.StartAsync(dataPath, BeforeTheRestart))
        {
            keys = await SetupRobotsAsync(first.Executor);
            DatabaseDescriptor database = await first.Executor.OpenDatabase(dbname);

            first.Executor.Catalogs.TestPersistCheckpointException = new InvalidOperationException("test: every checkpoint attempt fails");
            try
            {
                ExecuteDDLSQLResult result = await Ddl(first.Executor, "DROP TABLE robots FORCE");
                Assert.IsTrue(result.Success, "the committed schema change stands");
            }
            finally
            {
                first.Executor.Catalogs.TestPersistCheckpointException = null;
            }

            await first.Executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

            Assert.IsFalse(database.Schema.Tables.ContainsKey("robots"));
            Assert.IsTrue(await MetaKeyExistsAsync(database, MetaKeys.TableKey(database.Id, keys.TableId)), "the failed checkpoint left the table key");
            Assert.AreEqual(0, await CountPurgeRecordsAsync(database), "no record is on disk");
            await AssertDataPresentAsync(database, keys, rows: 3);
        }

        await using (Node second = await Node.StartAsync(dataPath, AfterTheRestart))
        {
            DatabaseDescriptor database = await second.Executor.OpenDatabase(dbname);

            await WaitUntilAsync(async () => !database.Schema.Tables.ContainsKey("robots") && await DataGoneAsync(database, keys),
                "the restarted node replays the drop, writes its record and purges the data");

            Assert.IsFalse(database.Schema.Sequences.ContainsKey("robots_n_seq"), "the owned sequence left with the table");
            Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.SequenceKey(database.Id, keys.SequenceId)), "and its catalog key");
        }

        await using (Node third = await Node.StartAsync(dataPath, AfterTheRestart))
        {
            DatabaseDescriptor database = await third.Executor.OpenDatabase(dbname);

            Assert.IsFalse(database.Schema.Tables.ContainsKey("robots"), "the checkpoint the third node loads has no table key");
            Assert.IsFalse(database.Schema.Sequences.ContainsKey("robots_n_seq"));
            Assert.IsTrue(await DataGoneAsync(database, keys), "and no data came back");

            await Ddl(third.Executor, "CREATE TABLE robots (id oid PRIMARY KEY, name string)");
            await NonQuery(third.Executor, "INSERT INTO robots (id, name) VALUES (gen_id(), 'z')");
            Assert.AreEqual(1, await CountKeysAsync(database, KvKeyBuilder.RowSpaceOf(database.Id,
                (await third.Executor.OpenTable(new OpenTableTicket(dbname, "robots"))).Schema.EffectiveStorageId)),
                "a new table of the same name holds only its own row");
        }
    }

    /// <summary>Where the first node stops the purge of the drop.</summary>
    public enum PurgeStop
    {
        /// <summary>Before the purge removes any key: the record is on disk and every key is still there.</summary>
        BeforeTheFirstKey,

        /// <summary>After the first batch of the row space: one row is gone.</summary>
        AfterTheFirstBatch,

        /// <summary>After the purge removed all of the data, before it deletes its record.</summary>
        BeforeTheRecordDelete,
    }

    /// <summary>
    /// The checkpoint of the drop writes the purge record, and the purge stops before its end, as a stop of
    /// the process would stop it. The record stays, because it is deleted only after every key space is
    /// confirmed empty. The next node finds the record and finishes the purge with no test call.
    /// </summary>
    [TestCase(PurgeStop.BeforeTheFirstKey)]
    [TestCase(PurgeStop.AfterTheFirstBatch)]
    [TestCase(PurgeStop.BeforeTheRecordDelete)]
    public async Task APurgeThatARestartStopped_IsFinishedByTheNextNode(PurgeStop stop)
    {
        TableKeys keys;

        await using (Node first = await Node.StartAsync(dataPath, BeforeTheRestart))
        {
            keys = await SetupRobotsAsync(first.Executor);
            DatabaseDescriptor database = await first.Executor.OpenDatabase(dbname);
            DeferredPurgeRunner purges = first.Executor.DeferredPurgesForTests;

            switch (stop)
            {
                case PurgeStop.BeforeTheFirstKey:
                    purges.TestInterceptBeforePurge = () => throw new InvalidOperationException("test: the node stopped before the purge");
                    break;

                case PurgeStop.AfterTheFirstBatch:
                    DatabaseDropper.TestInterceptAfterPurgeBatch = bucket =>
                        string.Equals(bucket, keys.RowSpace, StringComparison.Ordinal)
                            ? throw new InvalidOperationException("test: the node stopped in the middle of the purge")
                            : Task.CompletedTask;
                    break;

                case PurgeStop.BeforeTheRecordDelete:
                    purges.TestInterceptBeforeRecordDelete = () => throw new InvalidOperationException("test: the node stopped before the record delete");
                    break;
            }

            try
            {
                Assert.IsTrue((await Ddl(first.Executor, "DROP TABLE robots FORCE")).Success);
                await purges.WaitForScheduledRunsForTestsAsync();
            }
            finally
            {
                purges.TestInterceptBeforePurge = null;
                purges.TestInterceptBeforeRecordDelete = null;
                DatabaseDropper.TestInterceptAfterPurgeBatch = null;
            }

            Assert.IsFalse(await MetaKeyExistsAsync(database, MetaKeys.TableKey(database.Id, keys.TableId)), "the checkpoint deleted the table key");
            Assert.AreEqual(1, await CountPurgeRecordsAsync(database), "and wrote the record, which stays");

            if (stop == PurgeStop.BeforeTheRecordDelete)
            {
                Assert.AreEqual(0, await CountKeysAsync(database, keys.RowSpace), "the purge removed every row");
                foreach (string indexSpace in keys.IndexSpaces)
                    Assert.AreEqual(0, await CountKeysAsync(database, indexSpace), $"and every entry of {indexSpace}");
                Assert.IsFalse(await CounterExistsAsync(database, keys.SequenceId), "and the owned sequence's counter");
            }
            else
                await AssertDataPresentAsync(database, keys, rows: stop == PurgeStop.BeforeTheFirstKey ? 3 : 2);
        }

        await using (Node second = await Node.StartAsync(dataPath, AfterTheRestart))
        {
            DatabaseDescriptor database = await second.Executor.OpenDatabase(dbname);

            Assert.IsFalse(database.Schema.Tables.ContainsKey("robots"), "the table stays dropped");

            await WaitUntilAsync(() => DataGoneAsync(database, keys), "the restarted node finishes the purge from the record");
        }
    }
}
