/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Diagnostics;
using System.IO;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A time-travel copy whose snapshot is older than the revisions the store still keeps. The store
/// refuses the read, so the statement fails with <see cref="CamusDBErrorCodes.SnapshotTooOld"/>. The
/// warning of an empty copy depends on this: it does not name reclaimed history as a cause, so an empty
/// table in this case would mislead the operator.
///
/// <para>The in-memory backend never removes a revision, so the node runs on RocksDB. It keeps one
/// revision per key, which lets a few updates remove the history the snapshot needs.</para>
/// </summary>
[NonParallelizable]
internal sealed class TestTimeTravelCopyBelowRetention : BaseTest
{
    protected override void ConfigureNodeOptions(Kahuna.EmbeddedKahunaOptions options)
    {
        string dataDir = CamusDBConfig.DataDirectory;

        options.Storage = "rocksdb";
        options.WalStorage = "rocksdb";
        options.StoragePath = Path.Combine(dataDir, "rocks-store");
        options.WalPath = Path.Combine(dataDir, "rocks-wal");
        options.PersistentRevisionRetentionCount = 1;
        options.DirtyObjectsWriterDelay = 100;
    }

    private static async Task RunNonQuery(string dbName, DatabaseDescriptor db, CommandExecutor executor, string sql)
    {
        KvTransaction tx = await db.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbName, sql, null));
        await db.Transactions.CommitAsync(tx);
    }

    [Test]
    public async Task CopyIsRefusedAndLeavesNoTable()
    {
        CommandExecutor executor = CreateCommandExecutor();
        string dbName = "db_" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor db = await executor.CreateDatabase(new CreateDatabaseTicket(dbName, ifNotExists: false));
        TrackDatabase(dbName, executor);

        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            txnState: null!, database: dbName,
            sql: "CREATE TABLE orders (id INT64 PRIMARY KEY NOT NULL, total INT64)", parameters: null));
        await RunNonQuery(dbName, db, executor, "INSERT INTO orders (id, total) VALUES (1, 10), (2, 20)");

        await Task.Delay(60);
        long snapshotMs = TestNode!.Raft.HybridLogicalClock.SendOrLocalEvent(TestNode.Raft.GetLocalNodeId()).L;
        await Task.Delay(60);

        // The background writer removes old revisions some time after a flush, so the copy is tried until
        // the store refuses it. Until then the history is complete and each copy must return both rows.
        CamusDBException? refusal = null;
        int attempt = 0;

        for (Stopwatch elapsed = Stopwatch.StartNew(); refusal is null && elapsed.Elapsed < TimeSpan.FromSeconds(30); attempt++)
        {
            await RunNonQuery(dbName, db, executor, $"UPDATE orders SET total = {100 + attempt} WHERE id > 0");
            await TestNode.FlushAsync();
            await Task.Delay(100);

            KvTransaction tx = await db.Transactions.BeginAsync();

            try
            {
                ExecuteDDLSQLResult copy = await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
                    tx, dbName,
                    $"CREATE TABLE copy_{attempt} AS SELECT id, total FROM orders AS OF SYSTEM TIME {snapshotMs}", null));
                await db.Transactions.CommitAsync(tx);

                Assert.AreEqual(2, copy.ModifiedRows, "a copy that is not refused must be complete");
            }
            catch (CamusDBException ex)
            {
                refusal = ex;
            }
            finally
            {
                await db.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }

        Assert.IsNotNull(refusal, "the store never removed the revisions the snapshot needs");
        Assert.AreEqual(CamusDBErrorCodes.SnapshotTooOld, refusal!.Code, refusal.Message);
        Assert.IsFalse(db.Schema.Tables.ContainsKey($"copy_{attempt - 1}"), "the refused copy must not leave an empty table");
    }
}
