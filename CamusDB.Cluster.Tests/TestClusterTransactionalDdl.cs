
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Cluster;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Schema DDL inside an explicit transaction with <c>transactional_ddl_enabled</c> on, in a three-node
/// cluster: a transaction on a follower and one on the schema leader both commit their schema changes
/// with their rows, and roll both back, and every node agrees after <c>COMMIT</c> returns.
/// </summary>
[TestFixture]
// Each test starts a cluster of its own, so the tests of this fixture also run beside each other.
[Parallelizable(ParallelScope.All)]
public sealed class TestClusterTransactionalDdl
{
    private static Task<InProcessSchemaCluster> StartClusterAsync(CamusDBOptions? options = null) =>
        InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            wireLeaderForwarder: true,
            options: options ?? CamusDBOptions.Default with { TransactionalDdlEnabled = true });

    private static async Task<(InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower)> PrepareAsync(
        InProcessSchemaCluster cluster, string db)
    {
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        InProcessSchemaCluster.Node follower = cluster.Nodes.First(n => n.Index != leader.Index);

        await AutocommitAsync(leader, db, "CREATE TABLE base (id int64 PRIMARY KEY, name string)", ddl: true);
        await AutocommitAsync(leader, db, "INSERT INTO base (id, name) VALUES (1, 'one')", ddl: false);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        return (leader, follower);
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task Commit_PublishesTheChangeSetOnEveryNode(bool onLeader)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);
        InProcessSchemaCluster.Node driver = onLeader ? leader : follower;

        KvTransaction tx = await BeginSessionAsync(driver);
        await Ddl(driver, tx, db, "CREATE TABLE fresh (id int64 PRIMARY KEY, v int64)");
        await Write(driver, tx, db, "INSERT INTO fresh (id, v) VALUES (1, 10)");
        await Write(driver, tx, db, "INSERT INTO base (id, name) VALUES (2, 'two')");
        await Ddl(driver, tx, db, "ALTER TABLE base ADD COLUMN w int64");
        await Write(driver, tx, db, "INSERT INTO base (id, name, w) VALUES (3, 'three', 30)");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsFalse(node.Database!.Schema.Tables.ContainsKey("fresh"), $"node {node.Index} must not see the table before the commit");

        await driver.Database!.Transactions.CommitAsync(tx);

        // The publish waits for every live node's ack before COMMIT returns.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.IsTrue(node.Database!.Schema.Tables.ContainsKey("fresh"), $"node {node.Index} sees the new table");
            Assert.IsNull(node.Database!.Schema.PendingChangeSet, $"node {node.Index} has nothing pending");

            List<Dictionary<string, ColumnValue>> rows = await QueryAsync(node, db, "SELECT id, w FROM base ORDER BY id");
            Assert.AreEqual(3, rows.Count, $"node {node.Index} reads all rows of base");
            Assert.AreEqual(30, rows[2]["w"].LongValue, $"node {node.Index} decodes the row written with the new layout");

            Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT * FROM fresh")).Count, $"node {node.Index} reads the new table's row");
        }
    }

    /// <summary>
    /// The schema statements outside a transaction share the DDL lock on every node. While an index build
    /// that came through one follower is in its backfill, a statement that comes through the other follower
    /// runs at once, and a transaction that changes the schema waits for the build.
    /// </summary>
    [Test]
    public async Task StatementsOfAllNodesShareTheDdlLock_ATransactionWaitsForThem()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);
        InProcessSchemaCluster.Node other = cluster.Nodes.First(n => n.Index != leader.Index && n.Index != follower.Index);

        // The seam of the backfill fires after a full batch, which is 500 rows.
        string rows = string.Join(", ", Enumerable.Range(2, 600).Select(i => $"({i}, 'n{i}')"));
        await AutocommitAsync(leader, db, "INSERT INTO base (id, name) VALUES " + rows, ddl: false);

        TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource proceed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        leader.Executor.TestInterceptAfterBackfillCheckpoint = async () =>
        {
            reached.TrySetResult();
            await proceed.Task;
        };

        KvTransaction tx = await BeginSessionAsync(other);
        Task build = AutocommitAsync(follower, db, "CREATE INDEX base_name ON base (name)", ddl: true);
        Task migration = Task.CompletedTask;

        try
        {
            await reached.Task.WaitAsync(TimeSpan.FromSeconds(20));

            await AutocommitAsync(other, db, "CREATE TABLE beside (id int64 PRIMARY KEY)", ddl: true).WaitAsync(TimeSpan.FromSeconds(20));
            Assert.IsFalse(build.IsCompleted, "the index build is still in its backfill");

            // Kahuna frees the lock for every statement when the last statement of one node ends. The node of
            // the index build takes it again at its next renewal, so a transaction still waits after that.
            await Task.Delay(TimeSpan.FromSeconds(4));
            await using (TransactionalDdlLock? taken = await TransactionalDdlLock.TryAcquireAsync(other.Database!, logger: null))
                Assert.IsNull(taken, "the index build holds the lock");

            migration = Ddl(other, tx, db, "CREATE TABLE migrated (id int64 PRIMARY KEY)");
            await Task.WhenAny(migration, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.IsFalse(migration.IsCompleted, "the transaction waits for the index build");
        }
        finally
        {
            proceed.TrySetResult();
            leader.Executor.TestInterceptAfterBackfillCheckpoint = null;
        }

        await build.WaitAsync(TimeSpan.FromSeconds(30));
        await migration.WaitAsync(TimeSpan.FromSeconds(30));

        // An open transaction holds the lock, so a statement through another node waits for it.
        Task waits = AutocommitAsync(follower, db, "CREATE TABLE after_migration (id int64 PRIMARY KEY)", ddl: true);
        await Task.WhenAny(waits, Task.Delay(TimeSpan.FromSeconds(1)));
        Assert.IsFalse(waits.IsCompleted, "the statement waits for the transaction");

        await other.Database!.Transactions.CommitAsync(tx);
        await waits.WaitAsync(TimeSpan.FromSeconds(30));

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);
            CollectionAssert.IsSubsetOf(new[] { "beside", "migrated", "after_migration" }, node.Database!.Schema.Tables.Keys.ToArray(), $"node {node.Index}");
        }
    }

    /// <summary>
    /// The statements of a node lose the DDL lock to a transaction, because the lock was freed under them, as
    /// it is when the statement mark of their node could not be read. When the transaction ends and a
    /// statement of the other node takes it first, the node sees that the statements have it again, and its
    /// next statement does not wait.
    /// </summary>
    [Test]
    public async Task ALostStatementLock_IsUsableAgain_WhenAnotherNodeTakesItFirst()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        TimeSpan wait = TimeSpan.FromSeconds(30);
        await using StatementDdlLock.Share longStatement = await follower.Database!.StatementDdlLock.EnterAsync(follower.Database!, wait, logger: null);

        // A statement of the leader comes and goes while the follower's statement runs, and the lock stays with
        // the statements: the leader sees the mark of the follower.
        await (await leader.Database!.StatementDdlLock.EnterAsync(leader.Database!, wait, logger: null)).DisposeAsync();
        Assert.IsNull(await TransactionalDdlLock.TryAcquireAsync(leader.Database!, logger: null), "the statement of the follower keeps the lock");

        // The unlock that every statement shares, sent with their owner value.
        await leader.Database!.Kahuna.Kahuna.LocateAndTryUnlock(
            TransactionalDdlLock.ResourceOf(leader.Database!.Id), "ddl:statement"u8.ToArray(),
            Kahuna.Shared.Locks.LockDurability.Persistent, CancellationToken.None);

        TransactionalDdlLock? transaction = await TransactionalDdlLock.TryAcquireAsync(leader.Database!, logger: null);
        Assert.IsNotNull(transaction, "a transaction takes the lock that was freed under the statement");

        // The renewer of the follower runs every two seconds and finds the transaction.
        await Task.Delay(TimeSpan.FromSeconds(5));
        Task<StatementDdlLock.Share> waits = follower.Database!.StatementDdlLock.EnterAsync(follower.Database!, wait, logger: null);
        await Task.Delay(TimeSpan.FromSeconds(1));
        Assert.IsFalse(waits.IsCompleted, "a new statement of the follower waits for the transaction");

        await transaction!.ReleaseAsync();
        await using StatementDdlLock.Share first = await leader.Database!.StatementDdlLock.EnterAsync(leader.Database!, wait, logger: null);

        await using StatementDdlLock.Share second = await waits.WaitAsync(TimeSpan.FromSeconds(10));
    }

    /// <summary>
    /// A staged change can run with no DDL lock: the next schema leader drives it after a leader change, and a
    /// statement can lose its lock. A transaction on a follower then changes the same table. It is refused, or
    /// the staged change ends without it; the table, its rows and the index agree either way.
    /// </summary>
    [Test]
    public async Task AStagedChangeWithoutTheDdlLock_AndATransactionOnItsTable(
        [Values(
            "ALTER TABLE base RENAME TO renamed",
            "DROP TABLE base",
            "ALTER TABLE base DROP COLUMN extra",
            "ALTER TABLE base DROP COLUMN name",
            "DROP INDEX base_name ON base",
            "ALTER TABLE base RENAME COLUMN name TO title",
            "ALTER TABLE base ADD COLUMN w int64",
            "ALTER TABLE base ADD COLUMN f int64 NOT NULL DEFAULT (5)",
            "CREATE INDEX base_extra ON base (extra)",
            "ALTER TABLE base ADD CONSTRAINT positive CHECK (id > 0)",
            "CREATE TABLE unrelated (id int64 PRIMARY KEY)")] string statement)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        await AutocommitAsync(leader, db, "ALTER TABLE base ADD COLUMN extra int64", ddl: true);
        string rows = string.Join(", ", Enumerable.Range(2, 600).Select(i => $"({i}, 'n{i}', {i})"));
        await AutocommitAsync(leader, db, "INSERT INTO base (id, name, extra) VALUES " + rows, ddl: false);

        TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource proceed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        leader.Executor.TestInterceptAfterBackfillCheckpoint = async () =>
        {
            reached.TrySetResult();
            await proceed.Task;
        };

        // Runs like a resume: the ticket goes to the leader's executor, past the statement's DDL lock.
        Task build = leader.Executor.AlterIndex(new AlterIndexTicket(
            databaseName: db, tableName: "base", indexName: "base_name", columns: [new ColumnIndexInfo("name", OrderType.Ascending)],
            operation: AlterIndexOperation.AddIndex));

        KvTransaction tx = await BeginSessionAsync(follower);
        string outcome;
        string entries;

        try
        {
            await Task.WhenAny(reached.Task, build).WaitAsync(TimeSpan.FromSeconds(20));
            Assert.IsTrue(reached.Task.IsCompleted, "the build reaches its backfill");

            TableSchema shared = leader.Database!.Schema.Tables["base"];
            entries = $"{leader.Database!.Id}:{shared.EffectiveStorageId}|i:{shared.Indexes!.First(ix => ix.Name == "base_name").KvId}";
            Assert.Greater(await CountKeysAsync(leader.Database!, entries, entries), 0, "the first batch wrote its entries");

            try
            {
                await Ddl(follower, tx, db, statement).WaitAsync(TimeSpan.FromSeconds(20));
                await follower.Database!.Transactions.CommitAsync(tx).WaitAsync(TimeSpan.FromSeconds(20));
                outcome = "committed";
            }
            catch (CamusDBException ex)
            {
                outcome = $"{ex.Code} {ex.Message}";
            }
            catch (TimeoutException)
            {
                outcome = "waits";
            }
        }
        finally
        {
            proceed.TrySetResult();
            leader.Executor.TestInterceptAfterBackfillCheckpoint = null;
        }

        string built;
        try
        {
            await build.WaitAsync(TimeSpan.FromSeconds(60));
            built = "built";
        }
        catch (Exception ex)
        {
            built = $"{ex.GetType().Name} {ex.Message}";
        }

        await follower.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        await TestContext.Progress.WriteLineAsync($"{statement}: transaction {outcome}; index {built}");

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);
        Assert.AreEqual(0, await CountKeysAsync(
            leader.Database!, MetaKeys.MetaBucketPrefix(leader.Database!.Id), MetaKeys.CoordinatorKeyPrefix(leader.Database!.Id)), "no job is left");

        bool committed = outcome == "committed";
        TableSchema? table = leader.Database!.Schema.Tables.GetValueOrDefault("base");

        if (statement.StartsWith("DROP TABLE", StringComparison.Ordinal) && committed)
        {
            Assert.IsNull(table, outcome);
            return;
        }

        Assert.IsNotNull(table, outcome);

        if (statement.StartsWith("DROP INDEX", StringComparison.Ordinal) && committed)
        {
            StringAssert.Contains("Unknown index", built);
            Assert.IsFalse(table!.Indexes!.Exists(ix => ix.Name == "base_name"));

            int left = 0;
            for (int attempt = 0; attempt < 100 && (left = await CountKeysAsync(leader.Database!, entries, entries)) > 0; attempt++)
                await Task.Delay(100);

            Assert.AreEqual(0, left, "the dropped index keeps no entry that the build wrote");
            return;
        }

        Assert.AreEqual("built", built, "a change of the table does not end the build");
        Assert.IsTrue(table!.Indexes!.TrueForAll(ix => ix.State == SchemaElementState.Public), "no element is left half-built");
        Assert.IsTrue(table.Columns!.TrueForAll(c => c.State == SchemaElementState.Public), "no element is left half-built");

        string name = table.Columns!.Exists(c => c.Name == "title") ? "title" : "name";
        await AutocommitAsync(leader, db, $"INSERT INTO base (id, {name}) VALUES (5000, 'later')", ddl: false);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.AreEqual(602, (await QueryAsync(node, db, "SELECT id FROM base")).Count, $"node {node.Index}");
            Assert.AreEqual(602, (await QueryAsync(node, db, $"SELECT id FROM base@{{FORCE_INDEX=base_name}} WHERE {name} >= ''")).Count, $"node {node.Index}: one index entry per row");
            Assert.AreEqual(1, (await QueryAsync(node, db, $"SELECT id FROM base@{{FORCE_INDEX=base_name}} WHERE {name} = 'n601'")).Count, $"node {node.Index}");
        }
    }

    /// <summary>
    /// Keeps <paramref name="node"/> from applying a schema entry, as a follower that is slow but reachable:
    /// it answers the probes of an acknowledgement gate with its old version. Returns the action that lets it
    /// go on. The lock is held in a flow of its own, so the caller's flow never counts as the holder.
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
    /// The rows of a transaction commit only after every live node fenced the tables its change set touches.
    /// A node that did not apply the pending entry would read them with the schema from before it, so a
    /// quorum of acknowledgements is not enough, also after the time that a schema change waits for the rest.
    /// </summary>
    [Test]
    public async Task Commit_WaitsForEveryLiveNodeToFenceTheChangeSet()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);
        InProcessSchemaCluster.Node slow = cluster.Nodes.First(n => n.Index != leader.Index && n.Index != follower.Index);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.SchemaAckQuorumBackstopDelay = TimeSpan.FromMilliseconds(200);

        KvTransaction tx = await BeginSessionAsync(leader);
        await Ddl(leader, tx, db, "CREATE TABLE fresh (id int64 PRIMARY KEY)");
        await Write(leader, tx, db, "INSERT INTO fresh (id) VALUES (1)");

        Func<Task> release = await HoldSchemaApplyAsync(slow);
        Task commit = Task.Run(() => leader.Database!.Transactions.CommitAsync(tx));
        try
        {
            await Task.Delay(1_500);

            Assert.IsNull(slow.Database!.Schema.PendingChangeSet, "the slow node did not apply the pending entry");
            Assert.AreNotEqual(KvTransactionStatus.Committed, tx.Status, "no row commits before every node fences the change set");
            Assert.IsFalse(commit.IsCompleted);
        }
        finally
        {
            await release();
        }

        await commit.WaitAsync(TimeSpan.FromSeconds(30));

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT * FROM fresh")).Count, $"node {node.Index} reads the new table's row");
    }

    /// <summary>
    /// A live node that does not fence the change set in time refuses the commit with the retryable code.
    /// Nothing committed, and the change set ends once the node caught up, so the schema can change again.
    /// </summary>
    [Test]
    public async Task Commit_IsRefusedRetryably_WhenALiveNodeDoesNotFenceInTime()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync(
            CamusDBOptions.Default with { TransactionalDdlEnabled = true, TransactionalDdlResolveAfterMs = 1_000 });
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);
        InProcessSchemaCluster.Node slow = cluster.Nodes.First(n => n.Index != leader.Index && n.Index != follower.Index);

        KvTransaction tx = await BeginSessionAsync(leader);
        await Ddl(leader, tx, db, "CREATE TABLE fresh (id int64 PRIMARY KEY)");
        await Write(leader, tx, db, "INSERT INTO base (id, name) VALUES (2, 'two')");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            node.Kahuna.SchemaAckQuorumBackstopDelay = TimeSpan.FromMilliseconds(100);
            node.Kahuna.SchemaAckWaitTimeout = TimeSpan.FromSeconds(1);
        }

        Func<Task> release = await HoldSchemaApplyAsync(slow);
        try
        {
            CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await leader.Database!.Transactions.CommitAsync(tx));
            Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, refused!.Code);
            Assert.AreEqual(KvTransactionStatus.RolledBack, tx.Status);
        }
        finally
        {
            await release();
        }

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.SchemaAckWaitTimeout = TimeSpan.FromSeconds(30);

        for (int i = 0; i < 200 && cluster.Nodes.Any(n => n.Database!.Schema.PendingChangeSet is not null); i++)
            await Task.Delay(100);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.IsNull(node.Database!.Schema.PendingChangeSet, $"node {node.Index} has nothing pending");
            Assert.IsFalse(node.Database!.Schema.Tables.ContainsKey("fresh"));
            Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT * FROM base")).Count, $"node {node.Index}: no row committed");
        }

        await AutocommitAsync(leader, db, "CREATE TABLE later (id int64 PRIMARY KEY)", ddl: true);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);
    }

    /// <summary>
    /// A successful COMMIT says that every live node sees the schema changes, also a COMMIT that is retried
    /// after the rows committed and the publish was not confirmed.
    /// </summary>
    [Test]
    public async Task CommitRetry_WaitsForEveryLiveNodeToApplyThePublish()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);
        InProcessSchemaCluster.Node slow = cluster.Nodes.First(n => n.Index != leader.Index && n.Index != follower.Index);

        KvTransaction tx = await BeginSessionAsync(leader);
        await Ddl(leader, tx, db, "CREATE TABLE fresh (id int64 PRIMARY KEY)");
        await Write(leader, tx, db, "INSERT INTO fresh (id) VALUES (1)");

        ChangeSetCommitter committer = ((TransactionSchemaOverlay)tx.SchemaChanges!).Committer;
        committer.TestAtStep = step => step == ChangeSetStep.RowsCommitted
            ? throw new InvalidOperationException("the publish is lost")
            : Task.CompletedTask;
        CamusDBException? unconfirmed = Assert.ThrowsAsync<CamusDBException>(async () => await leader.Database!.Transactions.CommitAsync(tx));
        Assert.AreEqual(CamusDBErrorCodes.TransactionFinalizeUnresolved, unconfirmed!.Code);
        committer.TestAtStep = null;

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.SchemaAckQuorumBackstopDelay = TimeSpan.FromMilliseconds(200);

        Func<Task> release = await HoldSchemaApplyAsync(slow);
        Task retry = Task.Run(() => leader.Database!.Transactions.CommitAsync(tx));
        try
        {
            await Task.Delay(1_500);

            Assert.IsFalse(slow.Database!.Schema.Tables.ContainsKey("fresh"), "the slow node did not apply the publish");
            Assert.IsFalse(retry.IsCompleted, "a COMMIT that returned would promise a table that a live node cannot see");
        }
        finally
        {
            await release();
        }

        await retry.WaitAsync(TimeSpan.FromSeconds(30));

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsTrue(node.Database!.Schema.Tables.ContainsKey("fresh"), $"node {node.Index} sees the new table");
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task Rollback_LeavesNothingOnAnyNode(bool onLeader)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);
        InProcessSchemaCluster.Node driver = onLeader ? leader : follower;
        long versionBefore = leader.Database!.Schema.SchemaVersion;

        KvTransaction tx = await BeginSessionAsync(driver);
        await Ddl(driver, tx, db, "CREATE TABLE fresh (id int64 PRIMARY KEY)");
        await Ddl(driver, tx, db, "ALTER TABLE base ADD COLUMN w int64");
        await Ddl(driver, tx, db, "DROP TABLE base");
        await driver.Database!.Transactions.RollbackAsync(tx);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.AreEqual(versionBefore, node.Database!.Schema.SchemaVersion, $"node {node.Index}: a rollback before COMMIT writes no schema entry");
            Assert.IsFalse(node.Database!.Schema.Tables.ContainsKey("fresh"));
            Assert.IsTrue(node.Database!.Schema.Tables.ContainsKey("base"));
            Assert.IsFalse(node.Database!.Schema.Tables["base"].Columns!.Exists(c => c.Name == "w"));
            Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT * FROM base")).Count);
        }

        // The DDL lock is free again: another node's DDL transaction runs at once.
        InProcessSchemaCluster.Node other = onLeader ? follower : leader;
        KvTransaction next = await BeginSessionAsync(other);
        await Ddl(other, next, db, "CREATE TABLE later (id int64 PRIMARY KEY)").WaitAsync(TimeSpan.FromSeconds(10));
        await other.Database!.Transactions.CommitAsync(next);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsTrue(node.Database!.Schema.Tables.ContainsKey("later"), $"node {node.Index} sees the next transaction's table");
    }

    [Test]
    public async Task ParentDeleteOnAFollower_DuringThePendingWindow_MeetsTheNewForeignKey()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        KvTransaction tx = await BeginSessionAsync(leader);
        await Ddl(leader, tx, db, "CREATE TABLE children (id int64 PRIMARY KEY, base_id int64 REFERENCES base (id))");
        await Write(leader, tx, db, "INSERT INTO children (id, base_id) VALUES (10, 1)");

        // The rows commit in KV; the driver stops before the publish.
        CamusDB.Core.Catalogs.Transactional.TransactionSchemaOverlay overlay =
            (CamusDB.Core.Catalogs.Transactional.TransactionSchemaOverlay)tx.SchemaChanges!;
        await overlay.PrepareCommitAsync(tx, System.Threading.CancellationToken.None);
        await leader.Database!.Kahuna.Kahuna.LocateAndCommitTransaction(tx.Handle, System.Threading.CancellationToken.None);
        overlay.OutcomeUnknown = true;
        await overlay.CloseAsync();

        Assert.IsNotNull(follower.Database!.Schema.PendingChangeSet, "the follower applied the pending entry before the KV commit");

        Task deleteOnFollower = AutocommitAsync(follower, db, "DELETE FROM base WHERE id = 1", ddl: false);

        await Task.Delay(300);
        Assert.IsFalse(deleteOnFollower.IsCompleted, "the follower holds the statement on the fenced parent");

        Assert.AreEqual(true, await leader.Executor.ResolvePendingChangeSetForTests(leader.Database!));

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await deleteOnFollower.WaitAsync(TimeSpan.FromSeconds(30)));
        Assert.AreEqual(CamusDBErrorCodes.ForeignKeyRestrictDelete, refused!.Code);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT * FROM base")).Count, $"node {node.Index} keeps the parent row");
    }

    /// <summary>
    /// Stops the driver of <paramref name="tx"/> after its pending entry, the way a crashed node or a lost
    /// client leaves it. With <paramref name="kvCommitted"/> the rows commit in KV first and only the publish
    /// is missing; without it the KV transaction ends without a commit. Either way the driver no longer
    /// ends the change set, and its DDL lock is free.
    /// </summary>
    private static async Task StopDriverAfterThePendingEntryAsync(InProcessSchemaCluster.Node driver, KvTransaction tx, bool kvCommitted)
    {
        CamusDB.Core.Catalogs.Transactional.TransactionSchemaOverlay overlay =
            (CamusDB.Core.Catalogs.Transactional.TransactionSchemaOverlay)tx.SchemaChanges!;
        await overlay.PrepareCommitAsync(tx, System.Threading.CancellationToken.None);

        overlay.OutcomeUnknown = true;

        if (kvCommitted)
        {
            await driver.Database!.Kahuna.Kahuna.LocateAndCommitTransaction(tx.Handle, System.Threading.CancellationToken.None);
            await overlay.CloseAsync();
        }
        else
        {
            await driver.Database!.Transactions.RollbackAsync(tx);
        }
    }

    private static async Task WaitUntilNothingIsPendingAsync(InProcessSchemaCluster cluster, int timeoutMs = 30_000)
    {
        long deadline = Environment.TickCount64 + timeoutMs;
        while (cluster.Nodes.Any(n => n.Database!.Schema.PendingChangeSet is not null) && Environment.TickCount64 < deadline)
            await Task.Delay(100);
    }

    /// <summary>
    /// Checks the end state of a change set that created the table <paramref name="table"/> with one row:
    /// nothing is pending on any node, and every node has the table and its row exactly when the
    /// transaction's KV commit landed.
    /// </summary>
    private static async Task AssertResolvedOnEveryNodeAsync(InProcessSchemaCluster cluster, string db, string table, bool kvCommitted)
    {
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.IsNull(node.Database!.Schema.PendingChangeSet, $"node {node.Index} has nothing pending");
            Assert.AreEqual(kvCommitted, node.Database!.Schema.Tables.ContainsKey(table),
                $"node {node.Index}: the change set follows the KV outcome of its transaction");

            if (kvCommitted)
                Assert.AreEqual(1, (await QueryAsync(node, db, $"SELECT * FROM {table}")).Count, $"node {node.Index} reads the row of the transaction");
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task LostDriver_IsResolvedOnEveryNodeWithTheCoordinatorSweepOff(bool kvCommitted)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync(CamusDBOptions.Default with
        {
            TransactionalDdlEnabled = true,
            CoordinatorJobSweepIntervalMs = 0,
            TransactionalDdlResolveAfterMs = 0,
        });
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        KvTransaction tx = await BeginSessionAsync(follower);
        await Ddl(follower, tx, db, "CREATE TABLE lost (id int64 PRIMARY KEY)");
        await Write(follower, tx, db, "INSERT INTO lost (id) VALUES (1)");

        // The leader's watcher reads the decision key: it publishes after the KV commit and aborts
        // without one. A watcher run that meets the transaction's lock on the key tries again later.
        await StopDriverAfterThePendingEntryAsync(follower, tx, kvCommitted);

        await WaitUntilNothingIsPendingAsync(cluster);
        await AssertResolvedOnEveryNodeAsync(cluster, db, "lost", kvCommitted);
    }

    /// <summary>
    /// The schema leadership moves while a change set is pending. The old leader stops acting on it, and
    /// the watcher of the new leader ends it from the decision key.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task LeaderMovesWhileAChangeSetIsPending_TheNewLeaderResolvesIt(bool kvCommitted)
    {
        // Long enough that no watcher acts before the move ends; the move takes well under a second.
        const int ResolveAfterMs = 8_000;

        await using InProcessSchemaCluster cluster = await StartClusterAsync(CamusDBOptions.Default with
        {
            TransactionalDdlEnabled = true,
            CoordinatorJobSweepIntervalMs = 0,
            TransactionalDdlResolveAfterMs = ResolveAfterMs,
        });
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        KvTransaction tx = await BeginSessionAsync(leader);
        await Ddl(leader, tx, db, "CREATE TABLE moved (id int64 PRIMARY KEY)");
        await Write(leader, tx, db, "INSERT INTO moved (id) VALUES (1)");

        long stoppedAt = Environment.TickCount64;
        await StopDriverAfterThePendingEntryAsync(leader, tx, kvCommitted);

        await cluster.TransferSchemaLeadershipAsync(db, follower);
        long moveMs = Environment.TickCount64 - stoppedAt;

        // Still pending on every node, so the old leader did not end it before the move.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsNotNull(node.Database!.Schema.PendingChangeSet,
                $"node {node.Index}: the change set must still be pending after the move ({moveMs} ms of {ResolveAfterMs} ms)");

        await WaitUntilNothingIsPendingAsync(cluster, timeoutMs: ResolveAfterMs + 30_000);
        await AssertResolvedOnEveryNodeAsync(cluster, db, "moved", kvCommitted);

        // The schema accepts changes again, and the DDL lock is free.
        await AutocommitAsync(leader, db, "CREATE TABLE after_move (id int64 PRIMARY KEY)", ddl: true)
            .WaitAsync(TimeSpan.FromSeconds(30));
        Assert.IsTrue(follower.Database!.Schema.Tables.ContainsKey("after_move"));
    }

    /// <summary>
    /// The lock order: an autocommit DDL statement takes the DDL lock before the DDL gate. A DDL transaction
    /// on a follower holds the DDL lock, and its <c>COMMIT</c> needs the DDL gate of the leader for its
    /// pending entry. A statement on the leader that held the gate while it waited for the DDL lock would
    /// stop that <c>COMMIT</c> until the statement gave up after its 30 s lock wait.
    /// </summary>
    [Test]
    public async Task AutocommitDdlOnTheLeader_WaitsForAFollowersDdlTransaction_WithoutHoldingTheGate()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        KvTransaction tx = await BeginSessionAsync(follower);
        await Ddl(follower, tx, db, "CREATE TABLE from_transaction (id int64 PRIMARY KEY)");
        await Write(follower, tx, db, "INSERT INTO from_transaction (id) VALUES (1)");

        Task statementOnLeader = AutocommitAsync(leader, db, "CREATE TABLE from_leader (id int64 PRIMARY KEY)", ddl: true);

        await Task.Delay(500);
        Assert.IsFalse(statementOnLeader.IsCompleted, "the statement on the leader waits for the DDL lock of the transaction");

        // Far below the 30 s lock wait: the commit does not queue behind the waiting statement.
        await follower.Database!.Transactions.CommitAsync(tx).WaitAsync(TimeSpan.FromSeconds(10));

        await statementOnLeader.WaitAsync(TimeSpan.FromSeconds(30));
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.IsTrue(node.Database!.Schema.Tables.ContainsKey("from_transaction"), $"node {node.Index} sees the table of the transaction");
            Assert.IsTrue(node.Database!.Schema.Tables.ContainsKey("from_leader"), $"node {node.Index} sees the table of the statement");
        }
    }

    /// <summary>
    /// The committing node publishes a change set that drops an index and stops before it removes the
    /// entries. The schema leadership moves, and the coordinator-job sweep of the new leader removes them
    /// from the purge record the transaction committed. The old leader's sweep does nothing.
    /// </summary>
    [Test]
    public async Task DroppedIndexEntries_LeftByTheCommittingNode_AreRemovedByTheNewSchemaLeader()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync(CamusDBOptions.Default with
        {
            TransactionalDdlEnabled = true,
            CoordinatorJobSweepIntervalMs = 0,
        });
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        await AutocommitAsync(leader, db, "CREATE INDEX name_idx ON base (name)", ddl: true);
        await AutocommitAsync(leader, db, "INSERT INTO base (id, name) VALUES (2, 'two'), (3, 'three')", ddl: false);

        TableSchema table = leader.Database!.Schema.Tables["base"];
        TableIndexSchema index = table.Indexes!.First(i => i.Name == "name_idx");
        string indexSpace = KvKeyBuilder.IndexSpaceOf(leader.Database!.Id, table.EffectiveStorageId, index.KvId);
        string purgePrefix = MetaKeys.PurgeKeyPrefix(leader.Database!.Id);
        string metaBucket = MetaKeys.MetaBucketPrefix(leader.Database!.Id);

        Assert.AreEqual(3, await CountKeysAsync(leader.Database!, indexSpace, indexSpace + "/"));

        leader.Executor.DeferredPurgesForTests.TestSkipRunsAfterPublish = true;

        KvTransaction tx = await BeginSessionAsync(leader);
        await Ddl(leader, tx, db, "DROP INDEX name_idx ON base");
        await leader.Database!.Transactions.CommitAsync(tx);

        Assert.AreEqual(3, await CountKeysAsync(leader.Database!, indexSpace, indexSpace + "/"), "the committing node stopped before its removal");
        Assert.AreEqual(1, await CountKeysAsync(leader.Database!, metaBucket, purgePrefix));

        await cluster.TransferSchemaLeadershipAsync(db, follower);

        await leader.Executor.SweepCoordinatorJobsForTests();
        Assert.AreEqual(3, await CountKeysAsync(leader.Database!, indexSpace, indexSpace + "/"), "a node that does not lead the schema log removes nothing");

        Assert.AreEqual(1, await follower.Executor.SweepCoordinatorJobsForTests(), "the new leader sweeps the database");

        Assert.AreEqual(0, await CountKeysAsync(follower.Database!, indexSpace, indexSpace + "/"), "the new leader removed the entries");
        Assert.AreEqual(0, await CountKeysAsync(follower.Database!, metaBucket, purgePrefix), "and the record");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(3, (await QueryAsync(node, db, "SELECT * FROM base")).Count, $"node {node.Index} keeps every row");
    }

    /// <summary>
    /// A transaction on a follower creates an index on a shared table with rows. The staged build runs at
    /// the statement and leaves the index WriteOnly on every node, the leader's sweep leaves the owned job
    /// alone, and a write on the leader meanwhile is indexed. COMMIT publishes the index on every node;
    /// ROLLBACK removes it from every node.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task StagedIndexOnASharedTable_FromAFollower_EndsWithTheTransactionOnEveryNode(bool commit)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        await AutocommitAsync(leader, db,
            "INSERT INTO base (id, name) VALUES " + string.Join(", ", Enumerable.Range(2, 299).Select(i => $"({i}, 'n{i}')")),
            ddl: false);

        KvTransaction tx = await BeginSessionAsync(follower);
        await Ddl(follower, tx, db, "CREATE INDEX base_name ON base (name)");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(SchemaElementState.WriteOnly, node.Database!.Schema.Tables["base"].Indexes!.Single(i => i.Name == "base_name").State,
                $"node {node.Index} maintains the staged index and cannot read it");

        await AutocommitAsync(leader, db, "INSERT INTO base (id, name) VALUES (1000, 'late')", ddl: false);

        await leader.Executor.SweepCoordinatorJobsForTests();
        Assert.AreEqual(SchemaElementState.WriteOnly, leader.Database!.Schema.Tables["base"].Indexes!.Single(i => i.Name == "base_name").State,
            "the leader's sweep does not drive the job of an open transaction");

        if (commit)
            await follower.Database!.Transactions.CommitAsync(tx);
        else
            await follower.Database!.Transactions.RollbackAsync(tx);

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            TableIndexSchema? index = node.Database!.Schema.Tables["base"].Indexes!.Find(i => i.Name == "base_name");

            if (commit)
            {
                Assert.AreEqual(SchemaElementState.Public, index?.State, $"node {node.Index} reads the published index");
                Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT * FROM base WHERE name = 'late'")).Count, $"node {node.Index} finds the row written while the index was staged");
                Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT * FROM base WHERE name = 'n150'")).Count, $"node {node.Index} finds a backfilled row");
            }
            else
            {
                Assert.IsNull(index, $"node {node.Index} no longer has the index");
            }
        }

        Assert.AreEqual(0, await CountKeysAsync(leader.Database!, MetaKeys.MetaBucketPrefix(leader.Database!.Id), MetaKeys.CoordinatorKeyPrefix(leader.Database!.Id)),
            "no job record is left");
    }
    /// <summary>Adds the rows <c>(i, 'n{i}')</c> for i in 2..<paramref name="lastId"/> to <c>base</c>.</summary>
    private static string InsertBaseRowsSql(int lastId) =>
        "INSERT INTO base (id, name) VALUES " + string.Join(", ", Enumerable.Range(2, lastId - 1).Select(i => $"({i}, 'n{i}')"));

    // More rows than one backfill batch, so the backfill stops at a checkpoint before it ends.
    private const int BackfillRows = 700;

    /// <summary>
    /// A transaction on the schema leader creates an index on a shared table with more rows than one
    /// backfill batch, and the schema leadership moves after the first batch. The backfill stops, and the
    /// statement fails with the retryable code. The rollback then leaves no index, no entry and no job
    /// record on any node, and the same CREATE INDEX runs again afterwards.
    /// </summary>
    [Test]
    public async Task StagedIndexOnASharedTable_LeaderMovesDuringTheBackfill_FailsRetryably_AndTheRollbackLeavesNothing()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        await AutocommitAsync(leader, db, InsertBaseRowsSql(BackfillRows), ddl: false);

        TaskCompletionSource firstBatchDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource leaderMoved = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource leadershipLost = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int checkpoints = 0;

        leader.Executor.TestInterceptAfterBackfillCheckpoint = async () =>
        {
            if (Interlocked.Increment(ref checkpoints) != 1)
                return;

            firstBatchDone.TrySetResult();
            await leaderMoved.Task;
        };

        using IDisposable watch = leader.Kahuna.RegisterSchemaLeadershipLostCallback(leader.Database!.Id, _ =>
        {
            leadershipLost.TrySetResult();
            return Task.CompletedTask;
        });

        string tableId = leader.Database!.Schema.Tables["base"].Id!;
        string storageId = leader.Database!.Schema.Tables["base"].EffectiveStorageId;
        string indexSpace;

        try
        {
            KvTransaction tx = await BeginSessionAsync(leader);
            Task statement = Ddl(leader, tx, db, "CREATE INDEX base_name ON base (name)");

            await firstBatchDone.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await cluster.TransferSchemaLeadershipAsync(db, follower, timeout: TimeSpan.FromSeconds(30));
            await leadershipLost.Task.WaitAsync(TimeSpan.FromSeconds(15));

            // The coordinator's own leadership callback runs on the thread pool, as the one above does.
            await Task.Delay(200);
            leaderMoved.TrySetResult();

            CamusDBException? failed = Assert.ThrowsAsync<CamusDBException>(async () => await statement.WaitAsync(TimeSpan.FromSeconds(30)));
            Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, failed!.Code, failed.Message);

            PersistedCoordinatorJob? record = await leader.Executor.Catalogs.TryLoadCoordinatorJobAsync(leader.Database!, tableId, "base_name");
            Assert.IsNotNull(record?.IndexId, "the job record stays for the rollback");

            indexSpace = KvKeyBuilder.IndexSpaceOf(leader.Database!.Id, storageId, record!.IndexId!);
            Assert.That(await CountKeysAsync(leader.Database!, indexSpace, indexSpace + "/"), Is.GreaterThan(0), "the first batch wrote entries");

            await leader.Database!.Transactions.RollbackAsync(tx);
        }
        finally
        {
            leader.Executor.TestInterceptAfterBackfillCheckpoint = null;
            leaderMoved.TrySetResult();
        }

        await cluster.WaitForSchemaConvergenceAsync(db, follower.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsFalse(node.Database!.Schema.Tables["base"].Indexes!.Exists(i => i.Name == "base_name"), $"node {node.Index} has no index");

        Assert.AreEqual(0, await CountKeysAsync(follower.Database!, indexSpace, indexSpace + "/"), "the rollback removed the entries");
        Assert.AreEqual(0, await CountKeysAsync(follower.Database!, MetaKeys.MetaBucketPrefix(follower.Database!.Id), MetaKeys.CoordinatorKeyPrefix(follower.Database!.Id)),
            "and the job record");

        await AutocommitAsync(follower, db, "CREATE INDEX base_name ON base (name)", ddl: true);
        await cluster.WaitForSchemaConvergenceAsync(db, follower.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT * FROM base WHERE name = 'n600'")).Count, $"node {node.Index} reads through the index built again");
    }

    /// <summary>
    /// A transaction on a follower creates an index on a shared table with more rows than one backfill
    /// batch, and the schema leadership moves to the third node after the first batch. The backfill of a
    /// follower does not stop for a change of the leader, so the statement ends, and the commit publishes
    /// the index, with an entry for every row, through the new leader.
    /// </summary>
    [Test]
    public async Task StagedIndexOnASharedTable_FromAFollower_LeaderMovesDuringTheBackfill_TheCommitPublishesTheIndex()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);
        InProcessSchemaCluster.Node third = cluster.Nodes.First(n => n.Index != leader.Index && n.Index != follower.Index);

        await AutocommitAsync(leader, db, InsertBaseRowsSql(BackfillRows), ddl: false);

        TaskCompletionSource firstBatchDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource leaderMoved = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int checkpoints = 0;

        follower.Executor.TestInterceptAfterBackfillCheckpoint = async () =>
        {
            if (Interlocked.Increment(ref checkpoints) != 1)
                return;

            firstBatchDone.TrySetResult();
            await leaderMoved.Task;
        };

        KvTransaction tx = await BeginSessionAsync(follower);

        try
        {
            Task statement = Ddl(follower, tx, db, "CREATE INDEX base_name ON base (name)");

            await firstBatchDone.Task.WaitAsync(TimeSpan.FromSeconds(30));
            await cluster.TransferSchemaLeadershipAsync(db, third, timeout: TimeSpan.FromSeconds(30));
            leaderMoved.TrySetResult();

            await statement.WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            follower.Executor.TestInterceptAfterBackfillCheckpoint = null;
            leaderMoved.TrySetResult();
        }

        await follower.Database!.Transactions.CommitAsync(tx);
        await cluster.WaitForSchemaConvergenceAsync(db, third.Database!.Schema.SchemaVersion);

        TableSchema table = third.Database!.Schema.Tables["base"];
        TableIndexSchema? published = table.Indexes!.Find(i => i.Name == "base_name");
        Assert.AreEqual(SchemaElementState.Public, published?.State);

        string indexSpace = KvKeyBuilder.IndexSpaceOf(third.Database!.Id, table.EffectiveStorageId, published!.KvId);
        Assert.AreEqual(BackfillRows, await CountKeysAsync(third.Database!, indexSpace, indexSpace + "/"), "every row has its entry");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.AreEqual(SchemaElementState.Public, node.Database!.Schema.Tables["base"].Indexes!.Single(i => i.Name == "base_name").State, $"node {node.Index} reads the index");
            Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT * FROM base WHERE name = 'n650'")).Count, $"node {node.Index} finds a row of the second batch");
        }

        Assert.AreEqual(0, await CountKeysAsync(third.Database!, MetaKeys.MetaBucketPrefix(third.Database!.Id), MetaKeys.CoordinatorKeyPrefix(third.Database!.Id)),
            "no job record is left");
    }
    /// <summary>
    /// A transaction on a follower stages a CHECK on one shared table and a foreign key from another shared
    /// table. Every node enforces both on the leader's writes before the commit. COMMIT keeps them on every
    /// node, with the foreign key published; ROLLBACK removes both, and the backing index, from every node.
    /// No job record is left.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task StagedConstraintsOnSharedTables_FromAFollower_AreEnforcedAtOnce_AndEndWithTheTransaction(bool commit)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        await AutocommitAsync(leader, db, "CREATE TABLE other (id int64 PRIMARY KEY, v int64)", ddl: true);
        await AutocommitAsync(leader, db, "INSERT INTO other (id, v) VALUES (1, 10), (2, 20)", ddl: false);
        await AutocommitAsync(leader, db, "CREATE TABLE kids (id int64 PRIMARY KEY, base_id int64)", ddl: true);
        await AutocommitAsync(leader, db, "INSERT INTO kids (id, base_id) VALUES (1, 1), (2, NULL)", ddl: false);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        KvTransaction tx = await BeginSessionAsync(follower);
        await Ddl(follower, tx, db, "ALTER TABLE other ADD CONSTRAINT v_positive CHECK (v > 0)");
        await Ddl(follower, tx, db, "ALTER TABLE kids ADD CONSTRAINT kids_base FOREIGN KEY (base_id) REFERENCES base (id)");

        await cluster.WaitForSchemaConvergenceAsync(db, follower.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.IsTrue(node.Database!.Schema.Tables["other"].CheckConstraints?.Exists(c => c.Name == "v_positive") == true, $"node {node.Index} enforces the CHECK");
            Assert.AreEqual(SchemaElementState.WriteOnly, node.Database!.Schema.Tables["kids"].ForeignKeys!.Single(fk => fk.Name == "kids_base").State,
                $"node {node.Index} enforces the foreign key and does not show it as checked");
        }

        CamusDBException? check = Assert.ThrowsAsync<CamusDBException>(async () =>
            await AutocommitAsync(leader, db, "INSERT INTO other (id, v) VALUES (3, -1)", ddl: false));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, check!.Code, "a write on the leader meets the CHECK before the commit");

        CamusDBException? orphan = Assert.ThrowsAsync<CamusDBException>(async () =>
            await AutocommitAsync(leader, db, "INSERT INTO kids (id, base_id) VALUES (3, 99)", ddl: false));
        Assert.AreEqual(CamusDBErrorCodes.ForeignKeyViolation, orphan!.Code, "and the foreign key");

        if (commit)
            await follower.Database!.Transactions.CommitAsync(tx);
        else
            await follower.Database!.Transactions.RollbackAsync(tx);

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            TableSchema other = node.Database!.Schema.Tables["other"];
            TableSchema kids = node.Database!.Schema.Tables["kids"];

            if (commit)
            {
                Assert.IsTrue(other.CheckConstraints?.Exists(c => c.Name == "v_positive") == true, $"node {node.Index} keeps the CHECK");
                Assert.AreEqual(SchemaElementState.Public, kids.ForeignKeys!.Single(fk => fk.Name == "kids_base").State, $"node {node.Index} shows the foreign key as checked");
            }
            else
            {
                Assert.IsFalse(other.CheckConstraints?.Exists(c => c.Name == "v_positive") == true, $"node {node.Index} has no CHECK");
                Assert.IsTrue(kids.ForeignKeys is null or { Count: 0 }, $"node {node.Index} has no foreign key");
                Assert.IsFalse(kids.Indexes?.Exists(i => i.Name == "~fk_kids_base") == true, $"node {node.Index} has no backing index");
            }
        }

        if (!commit)
            await AutocommitAsync(leader, db, "INSERT INTO kids (id, base_id) VALUES (3, 99)", ddl: false);

        Assert.AreEqual(0, await CountKeysAsync(leader.Database!, MetaKeys.MetaBucketPrefix(leader.Database!.Id), MetaKeys.CoordinatorKeyPrefix(leader.Database!.Id)),
            "no job record is left");
    }

    /// <summary>
    /// A transaction on a follower stages a constraint on a shared table and loses the DDL lock, as it does
    /// when its node stops for longer than the lease. A transaction on the leader then adds the same
    /// constraint and commits. The first transaction ends after that. Every node must keep the committed
    /// constraint and refuse a row that breaks it, and no job record may be left.
    /// </summary>
    [TestCase("ALTER TABLE kids ALTER COLUMN v SET NOT NULL", "INSERT INTO kids (id, base_id, v) VALUES ({0}, 1, NULL)", CamusDBErrorCodes.NotNullViolation, false)]
    [TestCase("ALTER TABLE kids ALTER COLUMN v SET NOT NULL", "INSERT INTO kids (id, base_id, v) VALUES ({0}, 1, NULL)", CamusDBErrorCodes.NotNullViolation, true)]
    [TestCase("ALTER TABLE kids ADD CONSTRAINT v_positive CHECK (v > 0)", "INSERT INTO kids (id, base_id, v) VALUES ({0}, 1, -1)", CamusDBErrorCodes.CheckConstraintViolation, false)]
    [TestCase("ALTER TABLE kids ADD CONSTRAINT kids_base FOREIGN KEY (base_id) REFERENCES base (id)", "INSERT INTO kids (id, base_id, v) VALUES ({0}, 99, 5)", CamusDBErrorCodes.ForeignKeyViolation, false)]
    public async Task StagedConstraint_OfATransactionThatLostTheDdlLock_GivesWayToTheOneAnotherNodeCommits(
        string constraint, string brokenRow, string refusalCode, bool firstCommits)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        await AutocommitAsync(leader, db, "CREATE TABLE kids (id int64 PRIMARY KEY, base_id int64, v int64 NULL)", ddl: true);
        await AutocommitAsync(leader, db, "INSERT INTO kids (id, base_id, v) VALUES (1, 1, 5)", ddl: false);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        KvTransaction first = await BeginSessionAsync(follower);
        await Ddl(follower, first, db, constraint);
        await ((TransactionSchemaOverlay)first.SchemaChanges!).ReleaseDdlLockForTestsAsync();
        await cluster.WaitForSchemaConvergenceAsync(db, follower.Database!.Schema.SchemaVersion);

        KvTransaction second = await BeginSessionAsync(leader);
        await Ddl(leader, second, db, constraint);
        await leader.Database!.Transactions.CommitAsync(second);

        if (firstCommits)
        {
            CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await follower.Database!.Transactions.CommitAsync(first));
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused!.Code, "the transaction that lost the lock cannot commit");
        }
        else
        {
            await follower.Database!.Transactions.RollbackAsync(first);
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        int id = 100;
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            string row = string.Format(System.Globalization.CultureInfo.InvariantCulture, brokenRow, id++);

            CamusDBException? refusal = Assert.ThrowsAsync<CamusDBException>(async () => await AutocommitAsync(node, db, row, ddl: false));
            Assert.AreEqual(refusalCode, refusal!.Code, $"node {node.Index} enforces the committed constraint after the first transaction ended");
        }

        Assert.AreEqual(0, await CountKeysAsync(leader.Database!, MetaKeys.MetaBucketPrefix(leader.Database!.Id), MetaKeys.CoordinatorKeyPrefix(leader.Database!.Id)),
            "no job record is left");
    }

    /// <summary>
    /// A transaction on a follower holds the DDL lock, loses it before it stages anything, and a transaction
    /// on the leader takes the lock. The first one then tries to stage a constraint on a shared table. It is
    /// refused and no node gets the constraint, so the rows it would refuse are accepted until the second
    /// transaction adds the constraint and commits.
    /// </summary>
    [TestCase("ALTER TABLE kids ALTER COLUMN v SET NOT NULL", "INSERT INTO kids (id, base_id, v) VALUES ({0}, 1, NULL)", CamusDBErrorCodes.NotNullViolation)]
    [TestCase("ALTER TABLE kids ADD CONSTRAINT v_positive CHECK (v > 0)", "INSERT INTO kids (id, base_id, v) VALUES ({0}, 1, -1)", CamusDBErrorCodes.CheckConstraintViolation)]
    public async Task Constraint_IsNotStaged_ByATransactionThatLostTheDdlLock_WhileAnotherNodeHoldsIt(
        string constraint, string brokenRow, string refusalCode)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        await AutocommitAsync(leader, db, "CREATE TABLE kids (id int64 PRIMARY KEY, base_id int64, v int64 NULL)", ddl: true);
        await AutocommitAsync(leader, db, "INSERT INTO kids (id, base_id, v) VALUES (1, 1, 5)", ddl: false);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        KvTransaction first = await BeginSessionAsync(follower);
        await Ddl(follower, first, db, "CREATE TABLE first_own (id int64 PRIMARY KEY)");
        await ((TransactionSchemaOverlay)first.SchemaChanges!).ReleaseDdlLockForTestsAsync();

        KvTransaction second = await BeginSessionAsync(leader);
        await Ddl(leader, second, db, "CREATE TABLE second_own (id int64 PRIMARY KEY)");

        long versionBefore = leader.Database!.SharedSchema.SchemaVersion;

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await Ddl(follower, first, db, constraint));
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused!.Code, "a transaction without the DDL lock cannot stage");
        Assert.AreEqual(versionBefore, leader.Database!.SharedSchema.SchemaVersion, "nothing was proposed to the schema log");

        await follower.Database!.Transactions.RollbackAsync(first);

        int id = 100;
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            await AutocommitAsync(node, db, string.Format(System.Globalization.CultureInfo.InvariantCulture, brokenRow, id++), ddl: false);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            await AutocommitAsync(node, db, "DELETE FROM kids WHERE id >= 100", ddl: false);

        await Ddl(leader, second, db, constraint);
        await leader.Database!.Transactions.CommitAsync(second);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        id = 200;
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            string row = string.Format(System.Globalization.CultureInfo.InvariantCulture, brokenRow, id++);

            CamusDBException? refusal = Assert.ThrowsAsync<CamusDBException>(async () => await AutocommitAsync(node, db, row, ddl: false));
            Assert.AreEqual(refusalCode, refusal!.Code, $"node {node.Index} enforces the constraint the second transaction committed");
        }

        Assert.AreEqual(0, await CountKeysAsync(leader.Database!, MetaKeys.MetaBucketPrefix(leader.Database!.Id), MetaKeys.CoordinatorKeyPrefix(leader.Database!.Id)),
            "no job record is left");
    }

    /// <summary>
    /// Two schema statements land on the shared schema while a transaction with a private schema is open,
    /// which can happen when the statements of another node still run as the transaction takes the DDL lock.
    /// The transaction's next statement must be told to roll back. The check that refuses a table on a node
    /// that is behind the schema log reads the version of the private copy inside the transaction, and it
    /// answered "the schema is catching up, retry the operation", which no retry in that transaction ends.
    /// </summary>
    [Test]
    public async Task Statement_OfATransactionWhoseBaseMovedByTwoVersions_IsRefusedAsAConflict()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        KvTransaction tx = await BeginSessionAsync(follower);
        await Ddl(follower, tx, db, "CREATE TABLE own (id int64 PRIMARY KEY)");
        await ((TransactionSchemaOverlay)tx.SchemaChanges!).ReleaseDdlLockForTestsAsync();

        // The private copy is one version past its base after the CREATE TABLE, so three statements put the
        // schema log two versions past it, which is the gap that the check refuses.
        for (int i = 1; i <= 3; i++)
            await AutocommitAsync(leader, db, $"CREATE TABLE beside_{i} (id int64 PRIMARY KEY)", ddl: true);

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        Assert.Greater(
            follower.Database!.HeadSchemaVersion - ((TransactionSchemaOverlay)tx.SchemaChanges!).Schema.SchemaVersion, 1,
            "the schema log is more than one version past the transaction's private copy");

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(
            async () => await Ddl(follower, tx, db, "ALTER TABLE base ADD COLUMN extra int64"));
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused!.Code, refused.Message);

        await follower.Database!.Transactions.RollbackAsync(tx);
    }

    /// <summary>
    /// Schema statements outside a transaction run on two nodes and share the DDL lock under one owner value.
    /// The statements of one node end. The lock must stay with the statements of the other node: an unlock
    /// would free it for both, and a transaction that waits would take it while those statements still run.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task StatementsOfOneNode_KeepTheDdlLock_WhenTheStatementsOfAnotherNodeEnd(bool leaderEndsFirst)
    {
        TimeSpan soon = TimeSpan.FromSeconds(20);

        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);
        InProcessSchemaCluster.Node other = cluster.Nodes.First(node => node != leader && node != follower);

        TransactionalDdlLock onLeader = await TransactionalDdlLock.AcquireForStatementsAsync(leader.Database!, soon, logger: null);
        TransactionalDdlLock onFollower = await TransactionalDdlLock.AcquireForStatementsAsync(follower.Database!, soon, logger: null);

        (TransactionalDdlLock first, TransactionalDdlLock last) = leaderEndsFirst ? (onLeader, onFollower) : (onFollower, onLeader);

        Task<TransactionalDdlLock> transaction = TransactionalDdlLock.AcquireAsync(other.Database!, soon, logger: null);
        await UntilInTheWaiterSlotAsync(other, soon);

        await first.ReleaseAsync();

        await Task.Delay(500);
        Assert.IsFalse(transaction.IsCompleted, "the transaction waits while the statements of the other node run");
        Assert.IsNull(await TransactionalDdlLock.TryAcquireAsync(other.Database!, logger: null), "the statements still hold the lock");

        await last.ReleaseAsync();

        await using TransactionalDdlLock taken = await transaction.WaitAsync(soon);
        Assert.IsFalse(taken.IsLost);
    }

    private static async Task UntilInTheWaiterSlotAsync(InProcessSchemaCluster.Node node, TimeSpan soon)
    {
        System.Diagnostics.Stopwatch waited = System.Diagnostics.Stopwatch.StartNew();
        string slot = TransactionalDdlLock.WaiterSlotOf(node.Database!.Id, node.Database!.Kahuna.Raft.GetLocalEndpoint());

        while (true)
        {
            (Kahuna.Shared.Locks.LockResponseType type, _) = await node.Database!.Kahuna.Kahuna.LocateAndGetLock(
                slot, Kahuna.Shared.Locks.LockDurability.Persistent, CancellationToken.None);

            if (type == Kahuna.Shared.Locks.LockResponseType.Got)
                return;

            Assert.Less(waited.Elapsed, soon, $"the waiter of node {node.Index} took the slot of its node");
            await Task.Delay(10);
        }
    }

    /// <summary>
    /// A transaction on the leader holds the DDL lock and a transaction on a follower waits for it. Each time
    /// the holder commits, a new transaction begins on the leader at once and asks for the lock, as a client
    /// does that runs one migration after another. The follower's waiter must get the lock first: its slot
    /// tells the leader's new transaction that another node waits.
    /// </summary>
    [Test]
    public async Task TransactionThatBeginsOnAnotherNodeWhileOneWaits_GetsTheDdlLockAfterIt()
    {
        TimeSpan soon = TimeSpan.FromSeconds(20);

        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        KvTransaction holder = await BeginSessionAsync(leader);
        await Ddl(leader, holder, db, "CREATE TABLE held_0 (id int64 PRIMARY KEY)");

        KvTransaction waiter = await BeginSessionAsync(follower);
        Task waiting = Ddl(follower, waiter, db, "CREATE TABLE waited_0 (id int64 PRIMARY KEY)");
        await UntilInTheWaiterSlotAsync(follower, soon);

        for (int round = 1; round <= 4; round++)
        {
            Assert.IsFalse(waiting.IsCompleted, "the waiter waits for the holder");

            await leader.Database!.Transactions.CommitAsync(holder);

            KvTransaction next = await BeginSessionAsync(leader);
            Task arrived = Ddl(leader, next, db, $"CREATE TABLE held_{round} (id int64 PRIMARY KEY)");

            await waiting.WaitAsync(soon);
            Assert.IsFalse(arrived.IsCompleted, $"round {round}: the transaction that began later waits behind the waiter of the other node");

            await follower.Database!.Transactions.CommitAsync(waiter);
            await arrived.WaitAsync(soon);

            holder = next;
            waiter = await BeginSessionAsync(follower);
            waiting = Ddl(follower, waiter, db, $"CREATE TABLE waited_{round} (id int64 PRIMARY KEY)");
            await UntilInTheWaiterSlotAsync(follower, soon);
        }

        await leader.Database!.Transactions.CommitAsync(holder);
        await waiting.WaitAsync(soon);
        await follower.Database!.Transactions.CommitAsync(waiter);
    }

    /// <summary>
    /// Transactions wait for the DDL lock on all three nodes, two on each, and arrive one after another on a
    /// different node each time. They must get the lock in the order in which they arrived: a waiter reads
    /// the slots of the other nodes and gives way to an earlier arrival.
    /// </summary>
    [Test]
    public async Task Waiters_OnDifferentNodes_GetTheDdlLock_InTheOrderTheyArrived()
    {
        TimeSpan soon = TimeSpan.FromSeconds(20);

        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);
        InProcessSchemaCluster.Node other = cluster.Nodes.First(node => node != leader && node != follower);

        KvTransaction holder = await BeginSessionAsync(leader);
        await Ddl(leader, holder, db, "CREATE TABLE held (id int64 PRIMARY KEY)");

        InProcessSchemaCluster.Node[] arrivalNodes = [follower, other, leader, other, follower, leader];
        List<(InProcessSchemaCluster.Node Node, KvTransaction Tx, Task Statement)> waiters = [];

        for (int i = 0; i < arrivalNodes.Length; i++)
        {
            InProcessSchemaCluster.Node node = arrivalNodes[i];
            KvTransaction tx = await BeginSessionAsync(node);

            waiters.Add((node, tx, Ddl(node, tx, db, $"CREATE TABLE waited_{i} (id int64 PRIMARY KEY)")));

            // The first waiter of a node shows in its slot. The second one stands behind it in the node's line.
            await UntilInTheWaiterSlotAsync(node, soon);
            await Task.Delay(100);
        }

        KvTransaction current = holder;
        InProcessSchemaCluster.Node currentNode = leader;

        for (int i = 0; i < waiters.Count; i++)
        {
            for (int waiting = i; waiting < waiters.Count; waiting++)
                Assert.IsFalse(waiters[waiting].Statement.IsCompleted, $"waiter {waiting} waits while waiter {i - 1} or the first holder has the lock");

            await currentNode.Database!.Transactions.CommitAsync(current);

            Task first = await Task.WhenAny(waiters.Skip(i).Select(waiter => waiter.Statement)).WaitAsync(soon);
            Assert.AreSame(waiters[i].Statement, first, $"waiter {i} (node {waiters[i].Node.Index}) is the next holder");
            await first;

            (currentNode, current, _) = waiters[i];
        }

        await currentNode.Database!.Transactions.CommitAsync(current);
    }

    /// <summary>
    /// Functions, procedures, triggers and extensions have no statement forward: outside a transaction a follower refuses
    /// them. Inside one, every object kind runs on the node that holds the transaction, and the commit
    /// publishes it on every node.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task OtherObjects_FromAFollower_EndWithTheTransactionOnEveryNode(bool commit)
    {
        const string db = "txddlobjects";

        await using InProcessSchemaCluster cluster = await StartClusterAsync(
            CamusDBOptions.Default with { TransactionalDdlEnabled = true, InlineFunctionsEnabled = true, InlineTriggersEnabled = true, InlineProceduresEnabled = true });
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        await AutocommitAsync(leader, db, "ALTER TABLE base ADD CONSTRAINT named CHECK (name <> 'nobody')", ddl: true);
        await AutocommitAsync(leader, db, "CREATE SEQUENCE old_s CACHE 1", ddl: true);
        await AutocommitAsync(leader, db, "CREATE VIEW v AS SELECT id FROM base", ddl: true);
        Assert.AreEqual(1, (await QueryAsync(follower, db, "SELECT nextval('old_s') AS v"))[0]["v"].LongValue);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        KvTransaction tx = await BeginSessionAsync(follower);
        await Ddl(follower, tx, db, "CREATE FUNCTION twice(x INT64) RETURNS INT64 LANGUAGE csharp AS $$ return x * 2; $$");
        await Ddl(follower, tx, db, "CREATE TRIGGER upper_name ON base BEFORE INSERT LANGUAGE csharp AS $$ if (NEW!.name is { } name) NEW.name = name.ToUpperInvariant() + twice(4); $$");
        await Ddl(follower, tx, db, "ALTER TABLE base DROP CONSTRAINT named");
        await Ddl(follower, tx, db, "CREATE SEQUENCE new_s START WITH 7 CACHE 1");
        await Ddl(follower, tx, db, "ALTER SEQUENCE old_s INCREMENT BY 10");
        await Ddl(follower, tx, db, "COMMENT ON VIEW v IS 'ids'");
        await Ddl(follower, tx, db, "CREATE TABLE copy AS SELECT id, name FROM base");
        await Ddl(follower, tx, db, "CREATE PROCEDURE add_base(id INT64) LANGUAGE csharp AS $$ await Sql.Set(\"id\", twice(id)).ExecuteAsync(\"INSERT INTO base (id, name) VALUES (@id, 'called')\"); $$");
        await Write(follower, tx, db, "INSERT INTO base (id, name) VALUES (2, 'nobody')");
        await Write(follower, tx, db, "CALL add_base(1000)");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Schema schema = node.Database!.Schema;
            Assert.IsEmpty(schema.Functions, "no node sees the change set before the commit");
            Assert.IsEmpty(schema.Procedures);
            Assert.IsFalse(schema.Sequences.ContainsKey("new_s"));
            Assert.IsFalse(schema.Tables.ContainsKey("copy"));
        }

        if (commit)
            await follower.Database!.Transactions.CommitAsync(tx);
        else
            await follower.Database!.Transactions.RollbackAsync(tx);

        if (commit)
            await cluster.WaitForSchemaConvergenceAsync(db, follower.Database!.Schema.SchemaVersion);

        long expectedDraw = commit ? 11 : 2;
        long row = 10;

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Schema schema = node.Database!.Schema;

            Assert.AreEqual(commit, schema.Functions.ContainsKey("twice"));
            Assert.AreEqual(commit, schema.Procedures.ContainsKey("add_base"));
            Assert.AreEqual(commit ? 1 : 0, schema.Tables["base"].Triggers?.Count ?? 0);
            Assert.AreEqual(commit ? 0 : 1, schema.Tables["base"].CheckConstraints?.Count ?? 0);
            Assert.AreEqual(commit ? "ids" : null, schema.Views["v"].Comment);
            Assert.AreEqual(commit, schema.Tables.ContainsKey("copy"));
            Assert.AreEqual(commit, schema.Sequences.ContainsKey("new_s"));

            Assert.AreEqual(expectedDraw, (await QueryAsync(node, db, "SELECT nextval('old_s') AS v"))[0]["v"].LongValue);
            expectedDraw += commit ? 10 : 1;

            await AutocommitAsync(node, db, $"INSERT INTO base (id, name) VALUES ({++row}, 'x')", ddl: false);
            Assert.AreEqual(commit ? "X8" : "x", (await QueryAsync(node, db, $"SELECT name FROM base WHERE id = {row}"))[0]["name"].StrValue);

            if (commit)
            {
                Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT id FROM copy")).Count);

                await AutocommitAsync(node, db, $"CALL add_base({2000 + row})", ddl: false);
                Assert.AreEqual("CALLED8", (await QueryAsync(node, db, $"SELECT name FROM base WHERE id = {2 * (2000 + row)}"))[0]["name"].StrValue);
            }
        }

        Assert.AreEqual(commit ? 1 : 0, (await QueryAsync(leader, db, "SELECT id FROM base WHERE id = 2")).Count);
        Assert.AreEqual(commit ? 1 : 0, (await QueryAsync(leader, db, "SELECT id FROM base WHERE id = 2000")).Count);
    }

    private static async Task<string> RefusalCode(Func<Task> action, string statement)
    {
        try
        {
            await action();
        }
        catch (CamusDBException refused)
        {
            return refused.Code;
        }

        Assert.Fail($"accepted: {statement}");
        return "";
    }

    /// <summary>
    /// Outside a transaction the schema leader checks a schema statement, and a follower forwards it there.
    /// Inside a transaction the node that holds the transaction checks it. A transaction on a follower meets
    /// the refusals of the leader, on committed objects and on its own objects, and its rollback leaves
    /// nothing on any node.
    /// </summary>
    [Test]
    public async Task ARefusalOfTheLeader_AlsoHappensInATransactionOnAFollower()
    {
        const string db = "txddlrefusals";

        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        string[] objects =
        [
            "CREATE TABLE p (id int64 PRIMARY KEY, code int64, UNIQUE KEY uk (code))",
            "CREATE TABLE c (id int64 PRIMARY KEY, p int64, KEY kp (p), CONSTRAINT fk FOREIGN KEY (p) REFERENCES p (id))",
            "CREATE TABLE t (id int64 PRIMARY KEY, v int64, name string, KEY k (v))",
            "CREATE VIEW w AS SELECT id, v FROM t",
        ];
        const string rows = "INSERT INTO t (id, v) VALUES (1, 1), (2, 1)";

        (string Statement, string Code)[] refusals =
        [
            ("CREATE TABLE t (id int64 PRIMARY KEY)", CamusDBErrorCodes.TableAlreadyExists),
            ("CREATE TABLE d (id int64 PRIMARY KEY, p int64 REFERENCES missing (id))", CamusDBErrorCodes.TableDoesntExist),
            ("DROP TABLE t", CamusDBErrorCodes.DependentObjectsExist),
            ("DROP TABLE p", CamusDBErrorCodes.DependentObjectsExist),
            ("DROP TABLE missing", CamusDBErrorCodes.TableDoesntExist),
            ("ALTER TABLE t RENAME TO p", CamusDBErrorCodes.TableAlreadyExists),
            ("ALTER TABLE t RENAME COLUMN v TO id", CamusDBErrorCodes.DuplicateColumn),
            ("ALTER TABLE t RENAME INDEX missing TO x", CamusDBErrorCodes.InvalidInput),
            ("ALTER TABLE t ADD COLUMN v int64", CamusDBErrorCodes.InvalidInput),
            ("ALTER TABLE t ADD COLUMN x int64 NOT NULL", CamusDBErrorCodes.NotNullViolation),
            ("ALTER TABLE t ADD COLUMN x int64 DEFAULT(nextval('missing'))", CamusDBErrorCodes.SequenceDoesntExist),
            ("ALTER TABLE t DROP COLUMN v", CamusDBErrorCodes.DependentObjectsExist),
            ("ALTER TABLE p DROP COLUMN code", CamusDBErrorCodes.InvalidInput),
            ("CREATE INDEX k ON t (id)", CamusDBErrorCodes.InvalidInput),
            ("CREATE INDEX x ON t (missing)", CamusDBErrorCodes.InvalidInput),
            ("CREATE UNIQUE INDEX x ON t (v)", CamusDBErrorCodes.DuplicateUniqueKeyValue),
            ("DROP INDEX kp ON c", CamusDBErrorCodes.DependentObjectsExist),
            ("ALTER TABLE t ADD CONSTRAINT x CHECK (v > 5)", CamusDBErrorCodes.CheckConstraintViolation),
            ("ALTER TABLE c ADD CONSTRAINT fk CHECK (p > 5)", CamusDBErrorCodes.InvalidInput),
            ("ALTER TABLE t ALTER COLUMN name SET NOT NULL", CamusDBErrorCodes.NotNullViolation),
            ("ALTER TABLE t ADD CONSTRAINT x FOREIGN KEY (v) REFERENCES p (id)", CamusDBErrorCodes.ForeignKeyViolation),
            ("ALTER TABLE c ADD CONSTRAINT x FOREIGN KEY (p) REFERENCES w (id)", CamusDBErrorCodes.InvalidForeignKeyDefinition),
            ("ALTER TABLE p ADD CONSTRAINT x FOREIGN KEY (code) REFERENCES c (id)", CamusDBErrorCodes.ForeignKeyCycle),
            ("ALTER TABLE t SET (ttl_expiration_expression = 'missing')", CamusDBErrorCodes.UnknownColumn),
            ("COMMENT ON COLUMN t.missing IS 'x'", CamusDBErrorCodes.UnknownColumn),
            ("CREATE VIEW t AS SELECT 1 AS a", CamusDBErrorCodes.TableAlreadyExists),
        ];

        // The objects exist only in the private schema of a transaction on the follower.
        foreach ((string statement, string code) in refusals)
        {
            KvTransaction tx = await BeginSessionAsync(follower);
            foreach (string sql in objects)
                await Ddl(follower, tx, db, sql);
            await Write(follower, tx, db, rows);

            Assert.AreEqual(code, await RefusalCode(() => Ddl(follower, tx, db, statement), statement), $"on objects of the transaction: {statement}");
            await follower.Database!.Transactions.RollbackAsync(tx);
        }

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(new[] { "base" }, node.Database!.Schema.Tables.Keys.ToArray(), $"node {node.Index}");

        // The objects are committed.
        foreach (string sql in objects)
            await AutocommitAsync(leader, db, sql, ddl: true);
        await AutocommitAsync(leader, db, rows, ddl: false);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        foreach ((string statement, string code) in refusals)
        {
            Assert.AreEqual(code, await RefusalCode(() => AutocommitAsync(leader, db, statement, ddl: true), statement), $"outside, on the leader: {statement}");

            KvTransaction tx = await BeginSessionAsync(follower);
            Assert.AreEqual(code, await RefusalCode(() => Ddl(follower, tx, db, statement), statement), $"inside, on a follower: {statement}");
            await follower.Database!.Transactions.RollbackAsync(tx);
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Schema schema = node.Database!.Schema;

            Assert.AreEqual(new[] { "base", "c", "p", "t" }, schema.Tables.Keys.Order().ToArray(), $"node {node.Index}");
            Assert.AreEqual(new[] { "id", "name", "v" }, schema.Tables["t"].Columns!.Select(c => c.Name).Order().ToArray());
            Assert.AreEqual(new[] { "k" }, schema.Tables["t"].Indexes!.Select(i => i.Name).Where(n => !n.StartsWith('~')).ToArray());
            Assert.IsTrue(schema.Tables["t"].Columns!.TrueForAll(c => c.Name == "id" || !c.NotNull));
            Assert.AreEqual(0, schema.Tables.Values.Sum(t => t.CheckConstraints?.Count ?? 0));
            Assert.AreEqual(1, schema.Tables.Values.Sum(t => t.ForeignKeys?.Count ?? 0));
        }

        Assert.AreEqual(0, await CountKeysAsync(leader.Database!, MetaKeys.MetaBucketPrefix(leader.Database!.Id), MetaKeys.CoordinatorKeyPrefix(leader.Database!.Id)),
            "no job record is left");
    }

    /// <summary>
    /// A transaction on one node reads a table, and its first schema statement then waits for the DDL lock
    /// that a transaction on another node holds. The holder adds a column to that table and commits, which
    /// publishes its change set on every node. The statement that waited must be refused on its own node:
    /// its transaction read the table before that column, and would add its own column after it.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task FirstSchemaStatement_ThatWaitedForTheDdlLock_IsRefused_WhenAnotherNodeChangedATableItRead(bool holderOnLeader)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);
        InProcessSchemaCluster.Node holderNode = holderOnLeader
            ? leader
            : cluster.Nodes.First(n => n.Index != leader.Index && n.Index != follower.Index);

        KvTransaction reader = await BeginSessionAsync(follower);
        KvTransaction holder = await BeginSessionAsync(holderNode);

        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await follower.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, db, "SELECT * FROM base WHERE id = 1", null));

            int read = 0;
            await foreach (QueryResultRow _ in cursor)
                read++;

            Assert.AreEqual(1, read);

            await Ddl(holderNode, holder, db, "ALTER TABLE base ADD COLUMN held int64 NULL");

            Task waiting = Task.Run(() => Ddl(follower, reader, db, "ALTER TABLE base ADD COLUMN late int64 NULL"));

            await Task.Delay(500);
            Assert.IsFalse(waiting.IsCompleted, "the first schema statement waits for the DDL lock of the other node's transaction");

            // The publish waits for every live node, so the reader's node holds the new table when this returns.
            await holderNode.Database!.Transactions.CommitAsync(holder);

            string code = await RefusalCode(() => waiting.WaitAsync(TimeSpan.FromSeconds(60)), "ALTER TABLE base ADD COLUMN late");
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, code);
        }
        finally
        {
            await follower.Database!.Transactions.RollbackIfNotCompletedAsync(reader);
            await holderNode.Database!.Transactions.RollbackIfNotCompletedAsync(holder);
        }

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            List<string> columns = node.Database!.Schema.Tables["base"].Columns!.Select(c => c.Name).ToList();
            CollectionAssert.Contains(columns, "held", $"node {node.Index} holds the committed column");
            CollectionAssert.DoesNotContain(columns, "late", $"node {node.Index} holds no column of the refused transaction");
        }
    }

    /// <summary>
    /// A transaction on a follower reads a view and then replaces it. A transaction on another node reads
    /// the same view, replaces it and commits first. The follower's first schema statement must be refused
    /// on its own node, whether it ran after that commit or waited for the DDL lock of that transaction:
    /// its new body would drop the change the other transaction committed.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task FirstSchemaStatement_IsRefused_WhenAnotherNodeReplacedAViewItRead(bool waitsForTheDdlLock)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node follower) = await PrepareAsync(cluster, db);

        await AutocommitAsync(leader, db, "CREATE VIEW chain AS SELECT 'a' AS l", ddl: true);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        KvTransaction reader = await BeginSessionAsync(follower);
        KvTransaction holder = await BeginSessionAsync(leader);

        try
        {
            Assert.AreEqual("a", await ReadListAsync(follower, reader, db));
            Assert.AreEqual("a", await ReadListAsync(leader, holder, db));

            await Ddl(leader, holder, db, "COMMENT ON TABLE base IS 'holder'");
            await Ddl(leader, holder, db, "CREATE OR REPLACE VIEW chain AS SELECT 'a,holder' AS l");

            Task first;

            if (waitsForTheDdlLock)
            {
                first = Task.Run(() => Ddl(follower, reader, db, "COMMENT ON TABLE base IS 'reader'"));

                await Task.Delay(500);
                Assert.IsFalse(first.IsCompleted, "the first schema statement waits for the DDL lock of the other node's transaction");

                // The publish waits for every live node, so the reader's node holds the new view when this returns.
                await leader.Database!.Transactions.CommitAsync(holder);
            }
            else
            {
                await leader.Database!.Transactions.CommitAsync(holder);

                first = Ddl(follower, reader, db, "COMMENT ON TABLE base IS 'reader'");
            }

            string code = await RefusalCode(() => first.WaitAsync(TimeSpan.FromSeconds(60)), "COMMENT ON TABLE base");
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, code);
        }
        finally
        {
            await follower.Database!.Transactions.RollbackIfNotCompletedAsync(reader);
            await leader.Database!.Transactions.RollbackIfNotCompletedAsync(holder);
        }

        // The retry from BEGIN reads the committed list and keeps it.
        KvTransaction retry = await BeginSessionAsync(follower);
        try
        {
            string? list = await ReadListAsync(follower, retry, db);

            await Ddl(follower, retry, db, "COMMENT ON TABLE base IS 'retry'");
            await Ddl(follower, retry, db, $"CREATE OR REPLACE VIEW chain AS SELECT '{list},retry' AS l");
            await follower.Database!.Transactions.CommitAsync(retry);
        }
        finally
        {
            await follower.Database!.Transactions.RollbackIfNotCompletedAsync(retry);
        }

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(
                "a,holder,retry",
                (await QueryAsync(node, db, "SELECT l FROM chain")).Single()["l"].StrValue,
                $"node {node.Index} holds both committed entries");
    }

    private static async Task<string?> ReadListAsync(InProcessSchemaCluster.Node node, KvTransaction tx, string db)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await node.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, "SELECT l FROM chain", null));

        string? list = null;
        await foreach (QueryResultRow row in cursor)
            list = row.Row["l"].StrValue;

        return list;
    }
}
