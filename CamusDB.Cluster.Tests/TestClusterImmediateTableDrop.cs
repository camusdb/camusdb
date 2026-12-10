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

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.Core.Storage.Kv;
using CamusDB.Tests.Cluster;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>DROP TABLE ... FORCE</c> outside a transaction in a three-node cluster. The statement removes no
/// row: the checkpoint of its schema change writes a purge record, the schema leader that ran the drop
/// schedules it, and a new schema leader finishes a record the old one did not run.
/// </summary>
[TestFixture]
public sealed class TestClusterImmediateTableDrop
{
    private const int RowCount = 20;

    private static async Task<(InProcessSchemaCluster cluster, string db, InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower, string rowSpace, string indexSpace)> PrepareAsync()
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            wireLeaderForwarder: true,
            options: CamusDBOptions.Default with { CoordinatorJobSweepIntervalMs = 0 });

        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        InProcessSchemaCluster.Node follower = cluster.Nodes.First(n => n.Index != leader.Index);

        await AutocommitAsync(leader, db, "CREATE TABLE base (id int64 PRIMARY KEY, name string)", ddl: true);
        await AutocommitAsync(leader, db, "CREATE INDEX name_idx ON base (name)", ddl: true);
        string rows = string.Join(", ", Enumerable.Range(1, RowCount).Select(i => $"({i}, 'n{i % 4}')"));
        await AutocommitAsync(leader, db, "INSERT INTO base (id, name) VALUES " + rows, ddl: false);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        TableSchema table = leader.Database!.Schema.Tables["base"];
        string rowSpace = KvKeyBuilder.RowSpaceOf(leader.Database.Id, table.EffectiveStorageId);
        string indexSpace = KvKeyBuilder.IndexSpaceOf(leader.Database.Id, table.EffectiveStorageId, table.Indexes!.First(i => i.Name == "name_idx").KvId);
        Assert.AreEqual(RowCount, await CountKeysAsync(leader.Database, rowSpace, rowSpace + "/"));
        Assert.AreEqual(RowCount, await CountKeysAsync(leader.Database, indexSpace, indexSpace + "/"));

        return (cluster, db, leader, follower, rowSpace, indexSpace);
    }

    private static Task<int> CountPurgeRecordsAsync(DatabaseDescriptor database) =>
        CountKeysAsync(database, MetaKeys.MetaBucketPrefix(database.Id), MetaKeys.PurgeKeyPrefix(database.Id));

    private static async Task<bool> TableKeyExistsAsync(DatabaseDescriptor database, string tableId)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? _) = await database.Kahuna.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, MetaKeys.TableKey(database.Id, tableId), -1, HLCTimestamp.Zero,
            KeyValueDurability.Persistent, CancellationToken.None);

        return type == KeyValueResponseType.Get;
    }

    /// <summary>
    /// Holds the schema lock of <paramref name="node"/>, so the node stays live but applies no schema entry,
    /// and returns the release.
    /// </summary>
    private static async Task<Func<Task>> HoldSchemaApplyAsync(InProcessSchemaCluster.Node node)
    {
        TaskCompletionSource held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        Task holder = Task.Run(async () =>
        {
            Schema schema = node.Database!.Schema;
            await schema.AcquireLockAsync();
            try
            {
                held.TrySetResult();
                await release.Task;
            }
            finally
            {
                schema.ReleaseLock();
            }
        });

        await held.Task.WaitAsync(TimeSpan.FromSeconds(10));

        return async () =>
        {
            release.TrySetResult();
            await holder.WaitAsync(TimeSpan.FromSeconds(10));
        };
    }

    /// <summary>
    /// Sent through a follower, which forwards the statement to the schema leader. Every node drops the table,
    /// and the purge on the leader empties the row and index key spaces and then deletes its record.
    /// </summary>
    [Test]
    public async Task AForceDropSentThroughAFollower_RemovesTheDataInTheBackground()
    {
        (InProcessSchemaCluster cluster, string db, InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower, string rowSpace, string indexSpace) = await PrepareAsync();
        await using InProcessSchemaCluster _ = cluster;

        await AutocommitAsync(follower, db, "DROP TABLE base FORCE", ddl: true);

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            await node.Executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsFalse(node.Database!.Schema.Tables.ContainsKey("base"), $"node {node.Index} dropped the table");

        Assert.AreEqual(0, await CountKeysAsync(leader.Database, rowSpace, rowSpace + "/"), "no row is left");
        Assert.AreEqual(0, await CountKeysAsync(leader.Database, indexSpace, indexSpace + "/"), "no index entry is left");
        Assert.AreEqual(0, await CountPurgeRecordsAsync(leader.Database), "the record is deleted after the data");

        // The name is free again on every node.
        await AutocommitAsync(follower, db, "CREATE TABLE base (id int64 PRIMARY KEY, name string)", ddl: true);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database.Schema.SchemaVersion);
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(0, (await QueryAsync(node, db, "SELECT * FROM base")).Count, $"node {node.Index} reads none of the old rows");
    }

    /// <summary>
    /// The schema leader drops the table and stops before the purge runs. The leadership moves, and the first
    /// sweep of the new leader runs the record that the checkpoint of the drop wrote.
    /// </summary>
    [Test]
    public async Task APurgeTheOldLeaderDidNotRun_IsRunByTheNewSchemaLeader()
    {
        (InProcessSchemaCluster cluster, string db, InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower, string rowSpace, string indexSpace) = await PrepareAsync();
        await using InProcessSchemaCluster _ = cluster;

        leader.Executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = true;
        try
        {
            await AutocommitAsync(leader, db, "DROP TABLE base FORCE", ddl: true);
        }
        finally
        {
            leader.Executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = false;
        }

        Assert.AreEqual(RowCount, await CountKeysAsync(leader.Database!, rowSpace, rowSpace + "/"), "the old leader stopped before the purge");
        Assert.AreEqual(1, await CountPurgeRecordsAsync(leader.Database!));

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);
        await cluster.TransferSchemaLeadershipAsync(db, follower);

        Assert.AreEqual(1, await follower.Executor.SweepCoordinatorJobsForTests(), "the new leader sweeps the database");

        Assert.AreEqual(0, await CountKeysAsync(follower.Database!, rowSpace, rowSpace + "/"), "the new leader purged the rows");
        Assert.AreEqual(0, await CountKeysAsync(follower.Database!, indexSpace, indexSpace + "/"), "and the index entries");
        Assert.AreEqual(0, await CountPurgeRecordsAsync(follower.Database!), "and deleted the record");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsFalse(node.Database!.Schema.Tables.ContainsKey("base"), $"node {node.Index} dropped the table");
    }

    /// <summary>
    /// The schema leader's checkpoint of the drop fails every attempt, so the table key stays on disk and no
    /// purge record is written. The other nodes applied the drop and hold it as pending. After the leadership
    /// moves, that checkpoint is written by the node that takes the leadership, when it catches up the stored
    /// version, or else by the checkpoint of the new leader's next schema change, which finds the persisted version
    /// behind it. Either write deletes the table key and writes the purge record, and the sweep purges the data.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task ADropWhoseCheckpointFailedOnTheLeader_IsCheckpointedByTheNextLeader(bool leaderCatchesUp)
    {
        (InProcessSchemaCluster cluster, string db, InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower, string rowSpace, string indexSpace) = await PrepareAsync();
        await using InProcessSchemaCluster _ = cluster;

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Executor.Catalogs.TestSkipCheckpointCatchUp = !leaderCatchesUp;

        string tableId = leader.Database!.Schema.Tables["base"].Id!;

        leader.Executor.Catalogs.TestPersistCheckpointException = new InvalidOperationException("test: every checkpoint attempt fails");
        try
        {
            await AutocommitAsync(leader, db, "DROP TABLE base FORCE", ddl: true);
        }
        finally
        {
            leader.Executor.Catalogs.TestPersistCheckpointException = null;
        }

        await leader.Executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.IsTrue(leader.Database.SchemaSubsystemDegraded, "every attempt of the checkpoint failed");

        // The degraded leader gives up the leadership, and a node that takes it may write the checkpoint at once.
        if (!leaderCatchesUp)
        {
            Assert.IsTrue(await TableKeyExistsAsync(leader.Database, tableId), "the failed checkpoint left the table key");
            Assert.AreEqual(0, await CountPurgeRecordsAsync(leader.Database), "and wrote no record");
            Assert.AreEqual(RowCount, await CountKeysAsync(leader.Database, rowSpace, rowSpace + "/"), "so no purge started");
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database.Schema.SchemaVersion);
        await cluster.TransferSchemaLeadershipAsync(db, follower);

        if (leaderCatchesUp)
        {
            long deadline = Environment.TickCount64 + 15_000;
            while (await TableKeyExistsAsync(follower.Database!, tableId) && Environment.TickCount64 < deadline)
                await Task.Delay(50);

            Assert.IsFalse(await TableKeyExistsAsync(follower.Database!, tableId), "the new leader's catch-up deleted the table key");
        }
        else
        {
            await AutocommitAsync(follower, db, "CREATE TABLE other (id int64 PRIMARY KEY)", ddl: true);

            Assert.IsFalse(await TableKeyExistsAsync(follower.Database!, tableId), "the new leader's checkpoint deleted the table key");
            Assert.AreEqual(1, await CountPurgeRecordsAsync(follower.Database!), "and wrote the purge record");
        }

        await follower.Executor.SweepCoordinatorJobsForTests();

        Assert.AreEqual(0, await CountKeysAsync(follower.Database!, rowSpace, rowSpace + "/"), "the sweep purged the rows");
        Assert.AreEqual(0, await CountKeysAsync(follower.Database!, indexSpace, indexSpace + "/"), "and the index entries");
        Assert.AreEqual(0, await CountPurgeRecordsAsync(follower.Database!));
    }

    /// <summary>
    /// A follower that has not applied the drop still has the table, and the commit check of its transaction
    /// passes against its own schema. The purge waits for every live node to acknowledge the drop, so a row
    /// such a follower commits meanwhile is removed with the rest, and no row survives the purge.
    /// </summary>
    [Test]
    public async Task AFollowerThatLagsBehindTheDrop_CannotLeaveARowBehindThePurge()
    {
        (InProcessSchemaCluster cluster, string db, InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node slow, string rowSpace, string indexSpace) = await PrepareAsync();
        await using InProcessSchemaCluster _ = cluster;

        TimeSpan backstop = leader.Kahuna.SchemaAckQuorumBackstopDelay;
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.SchemaAckQuorumBackstopDelay = TimeSpan.FromMilliseconds(200);

        // A writer on the slow node stages its row before the drop and commits after it.
        KvTransaction late = await slow.Database!.Transactions.BeginAsync();
        await slow.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(late, db, "INSERT INTO base (id, name) VALUES (1000, 'late')", null));

        Func<Task> release = await HoldSchemaApplyAsync(slow);
        try
        {
            // Settled by the quorum backstop: the slow node never acknowledges while it is held.
            await AutocommitAsync(leader, db, "DROP TABLE base FORCE", ddl: true);
            await leader.Executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

            Assert.AreEqual(RowCount, await CountKeysAsync(leader.Database!, rowSpace, rowSpace + "/"), "the purge waits for the slow node");
            Assert.AreEqual(1, await CountPurgeRecordsAsync(leader.Database!), "and keeps its record");

            Assert.IsTrue(slow.Database.Schema.Tables.ContainsKey("base"), "the slow node has not applied the drop");
            await slow.Database.Transactions.CommitAsync(late).WaitAsync(TimeSpan.FromSeconds(30));

            Assert.AreEqual(RowCount + 1, await CountKeysAsync(leader.Database!, rowSpace, rowSpace + "/"), "the slow node committed into the dropped table");
        }
        finally
        {
            await slow.Database.Transactions.RollbackIfNotCompletedAsync(late);
            await release();

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                node.Kahuna.SchemaAckQuorumBackstopDelay = backstop;
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        leader.Database.MarkDeferredPurgesDue();
        await leader.Executor.SweepCoordinatorJobsForTests();

        Assert.AreEqual(0, await CountKeysAsync(leader.Database, rowSpace, rowSpace + "/"), "no row survives the purge, the late one included");
        Assert.AreEqual(0, await CountKeysAsync(leader.Database, indexSpace, indexSpace + "/"));
        Assert.AreEqual(0, await CountPurgeRecordsAsync(leader.Database));

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsFalse(node.Database!.Schema.Tables.ContainsKey("base"), $"node {node.Index} dropped the table");
    }

    /// <summary>
    /// The wait for the other nodes' acknowledgements times out after the checkpoint of the drop committed.
    /// The drop stands, and the checkpoint marked the purges due, so the next sweep of the same leader finds
    /// the record although its flag was clear before the drop and the leadership never moved.
    /// </summary>
    [Test]
    public async Task AnAcknowledgementTimeoutAfterTheCheckpoint_LeavesThePurgeToTheNextSweep()
    {
        (InProcessSchemaCluster cluster, string db, InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node slow, string rowSpace, string indexSpace) = await PrepareAsync();
        await using InProcessSchemaCluster _ = cluster;

        // Clear the sweep flag the open set.
        await leader.Executor.SweepCoordinatorJobsForTests();

        TimeSpan backstop = leader.Kahuna.SchemaAckQuorumBackstopDelay;
        TimeSpan ackTimeout = leader.Kahuna.SchemaAckWaitTimeout;
        leader.Kahuna.SchemaAckQuorumBackstopDelay = TimeSpan.FromSeconds(60);
        leader.Kahuna.SchemaAckWaitTimeout = TimeSpan.FromMilliseconds(1500);

        Func<Task> release = await HoldSchemaApplyAsync(slow);
        try
        {
            await AutocommitAsync(leader, db, "DROP TABLE base FORCE", ddl: true);

            Assert.IsFalse(leader.Database!.Schema.Tables.ContainsKey("base"), "the drop stands");
            Assert.AreEqual(1, await CountPurgeRecordsAsync(leader.Database), "its record is on disk");
        }
        finally
        {
            await release();
            leader.Kahuna.SchemaAckQuorumBackstopDelay = backstop;
            leader.Kahuna.SchemaAckWaitTimeout = ackTimeout;
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database.Schema.SchemaVersion);

        await leader.Executor.SweepCoordinatorJobsForTests();

        Assert.AreEqual(0, await CountKeysAsync(leader.Database, rowSpace, rowSpace + "/"), "the sweep found the record and purged the rows");
        Assert.AreEqual(0, await CountKeysAsync(leader.Database, indexSpace, indexSpace + "/"));
        Assert.AreEqual(0, await CountPurgeRecordsAsync(leader.Database));
    }

    /// <summary>
    /// Two followers send <c>DROP TABLE ... FORCE</c> of one table at the same time. Both statements are
    /// forwarded to the schema leader, which runs them one after the other under its DDL gate. The first
    /// drops the table and writes one purge record. The second opened the table before the gate, finds it
    /// gone, and reports it, so no second record names the data.
    /// </summary>
    [Test]
    public async Task TwoFollowersForceDropOneTableAtTheSameTime_TheLeaderDropsItOnce()
    {
        (InProcessSchemaCluster cluster, string db, InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower, string rowSpace, string indexSpace) = await PrepareAsync();
        await using InProcessSchemaCluster _ = cluster;
        InProcessSchemaCluster.Node other = cluster.Nodes.First(n => n.Index != leader.Index && n.Index != follower.Index);

        TaskCompletionSource firstHeld = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releaseFirst = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource secondAtGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource purgeHeld = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releasePurge = new(TaskCreationOptions.RunContinuationsAsynchronously);

        leader.Executor.TestInterceptBeforeTableDropDelta = async () =>
        {
            leader.Executor.TestInterceptBeforeTableDropDelta = null;
            firstHeld.TrySetResult();
            await releaseFirst.Task;
        };
        leader.Executor.DeferredPurgesForTests.TestInterceptBeforePurge = async () =>
        {
            purgeHeld.TrySetResult();
            await releasePurge.Task;
        };

        try
        {
            Task first = AutocommitAsync(follower, db, "DROP TABLE base FORCE", ddl: true);
            await firstHeld.Task.WaitAsync(TimeSpan.FromSeconds(30));

            leader.Database!.DdlGate.TestInterceptBeforeEnter = _ =>
            {
                leader.Database.DdlGate.TestInterceptBeforeEnter = null;
                secondAtGate.TrySetResult();
                return Task.CompletedTask;
            };
            Task second = AutocommitAsync(other, db, "DROP TABLE base FORCE", ddl: true);
            await secondAtGate.Task.WaitAsync(TimeSpan.FromSeconds(30));

            releaseFirst.TrySetResult();
            await first.WaitAsync(TimeSpan.FromSeconds(30));

            CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () => await second.WaitAsync(TimeSpan.FromSeconds(30)))!;
            Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, refused.Code, "the second drop finds the table gone");

            await purgeHeld.Task.WaitAsync(TimeSpan.FromSeconds(30));
            Assert.AreEqual(1, await CountPurgeRecordsAsync(leader.Database), "one record names the data");
        }
        finally
        {
            leader.Executor.TestInterceptBeforeTableDropDelta = null;
            leader.Executor.DeferredPurgesForTests.TestInterceptBeforePurge = null;
            leader.Database!.DdlGate.TestInterceptBeforeEnter = null;
            releaseFirst.TrySetResult();
            releasePurge.TrySetResult();
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database.Schema.SchemaVersion);
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            await node.Executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();
            Assert.IsFalse(node.Database!.Schema.Tables.ContainsKey("base"), $"node {node.Index} dropped the table");
        }

        Assert.AreEqual(0, await CountKeysAsync(leader.Database, rowSpace, rowSpace + "/"), "no row is left");
        Assert.AreEqual(0, await CountKeysAsync(leader.Database, indexSpace, indexSpace + "/"), "no index entry is left");
        Assert.AreEqual(0, await CountPurgeRecordsAsync(leader.Database), "the record is deleted after the data");
    }

    /// <summary>
    /// The schema leader builds an index and holds the table for the backfill. A follower sends
    /// <c>DROP TABLE ... FORCE</c>, which is forwarded to the leader and waits there for the hold, as a
    /// statement on the leader does. The build ends, the drop then names the new index too, and the purge
    /// removes its entries with the rest of the table.
    /// </summary>
    [Test]
    // Serial: arms the static IndexBackfiller seam, which fires for an index build of any fixture running
    // alongside.
    [NonParallelizable]
    public async Task AFollowersForceDropDuringTheLeadersIndexBuild_WaitsForTheBuild_AndPurgesTheNewIndex()
    {
        (InProcessSchemaCluster cluster, string db, InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower, string rowSpace, string indexSpace) = await PrepareAsync();
        await using InProcessSchemaCluster _ = cluster;

        TaskCompletionSource backfillHeld = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releaseBackfill = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource dropAtGate = new(TaskCreationOptions.RunContinuationsAsynchronously);

        CamusDB.Core.CommandsExecutor.Controllers.DDL.IndexBackfiller.TestInterceptBeforeBatchLock = async () =>
        {
            CamusDB.Core.CommandsExecutor.Controllers.DDL.IndexBackfiller.TestInterceptBeforeBatchLock = null;
            backfillHeld.TrySetResult();
            await releaseBackfill.Task;
        };

        string newIndexSpace;
        try
        {
            Task createIndex = AutocommitAsync(leader, db, "CREATE INDEX id_name_idx ON base (id, name)", ddl: true);
            await backfillHeld.Task.WaitAsync(TimeSpan.FromSeconds(30));

            TableSchema table = leader.Database!.Schema.Tables["base"];
            newIndexSpace = KvKeyBuilder.IndexSpaceOf(leader.Database.Id, table.EffectiveStorageId, table.Indexes!.First(i => i.Name == "id_name_idx").KvId);

            leader.Database.DdlGate.TestInterceptBeforeEnter = _ =>
            {
                leader.Database.DdlGate.TestInterceptBeforeEnter = null;
                dropAtGate.TrySetResult();
                return Task.CompletedTask;
            };
            Task drop = AutocommitAsync(follower, db, "DROP TABLE base FORCE", ddl: true);
            await dropAtGate.Task.WaitAsync(TimeSpan.FromSeconds(30));

            await Task.Delay(300);
            Assert.IsFalse(drop.IsCompleted, "the forwarded drop waits for the build that holds the table");

            releaseBackfill.TrySetResult();
            await createIndex.WaitAsync(TimeSpan.FromSeconds(30));
            await drop.WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            CamusDB.Core.CommandsExecutor.Controllers.DDL.IndexBackfiller.TestInterceptBeforeBatchLock = null;
            leader.Database!.DdlGate.TestInterceptBeforeEnter = null;
            releaseBackfill.TrySetResult();
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database.Schema.SchemaVersion);
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            await node.Executor.DeferredPurgesForTests.WaitForScheduledRunsForTestsAsync();

        Assert.AreEqual(0, await CountKeysAsync(leader.Database, rowSpace, rowSpace + "/"), "no row is left");
        Assert.AreEqual(0, await CountKeysAsync(leader.Database, indexSpace, indexSpace + "/"), "no entry of the old index is left");
        Assert.AreEqual(0, await CountKeysAsync(leader.Database, newIndexSpace, newIndexSpace + "/"), "no entry of the new index is left");
        Assert.AreEqual(0, await CountPurgeRecordsAsync(leader.Database), "the record is deleted after the data");
    }
}
