/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;
using Kommander.Time;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// The deploy that schema editions exist for, on a cluster of three nodes under load. Three client groups write at
/// a constant rate through every node: one names the previous edition, one names no edition, and one names the new
/// edition from the moment the migration starts. Some of their transactions hold two statements. The edition block
/// runs on a follower while the first two groups write. It adds a NOT NULL column with <c>USING</c>, changes the
/// type of an indexed column that a CHECK and a view read, drops a column with <c>DOWN USING</c>, and renames a
/// column and the table.
///
/// <para>While the edition is <c>Active</c>, both editions read each row in agreement through the expressions.
/// The migration then ends while all groups write: by the completion, by the rollback, or by the deadline, which
/// closes the previous edition until a new deadline opens it, and then the completion. Each group stops or changes
/// names only when the end of the migration explains it. A failure that nothing explains fails the test. After the
/// end, every node reopens the database, and every committed write is in the rows and in the index on each node.</para>
///
/// <para>The totals are exact in both types: the previous edition writes <c>k + 0.25</c> and the new edition writes
/// multiples of 25, so <c>new = old × 100</c> holds for every row whichever edition wrote it last.</para>
/// </summary>
[TestFixture]
[NonParallelizable] // The test counts unexpected failures under load; the load of a parallel fixture would starve its nodes.
public sealed class TestClusterEditionDeploy
{
    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger = sharedLoggerFactory.CreateLogger<ICamusDB>();

    // A use of the previous edition inside this window refuses the completion without FORCE.
    private const long RecentUseMs = 2_000;

    private static readonly CamusDBOptions options = CamusDBOptions.Default with
    {
        TransactionalDdlEnabled = true,
        EditionRecentUseMs = RecentUseMs,
    };

    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(90);

    private const int SeededRows = 300;

    /// <summary>How the migration ends.</summary>
    public enum Ending
    {
        Completion,
        Rollback,
        Deadline,
    }

    [TestCase(Ending.Completion)]
    [TestCase(Ending.Rollback)]
    [TestCase(Ending.Deadline)]
    public async Task Deploy_UnderLoadOfThreeClientGroups_KeepsEveryCommittedWrite(Ending ending)
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 1, loggerFactory: sharedLoggerFactory, logger: logger, options: options, wireLeaderForwarder: true);

        Workload? workload = null;

        try
        {
            string db = cluster.NextSchemaLogDatabaseName();
            await cluster.OpenDatabaseOnAllNodesAsync(db);

            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node follower = cluster.Nodes.First(n => n.Index != leader.Index);

            workload = new Workload(cluster, db, ending);
            await CreateSchemaAsync(cluster, leader, db, workload);

            workload.Start(Group.Previous);
            workload.Start(Group.Unnamed);
            await workload.WaitForCommitsAsync(Group.Previous, 20);
            await workload.WaitForCommitsAsync(Group.Unnamed, 20);

            // The block runs on a follower while two groups write. Its fill computes USING for the rows that they wrote.
            workload.SetPhase(Phase.Block);
            await RunBlockAsync(follower, db);
            workload.SetPhase(Phase.Active);
            await cluster.WaitForSchemaConvergenceAsync(db, follower.Database!.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                Assert.AreEqual(EditionState.Active, node.Database!.SharedSchema.Editions!.Find("v2")!.State, $"node {node.Index}");

            workload.Start(Group.New);
            await workload.WaitForCommitsAsync(Group.New, 20);
            await workload.WaitForMoreCommitsAsync(30);

            // Each node counts its own use; the statement asks every node.
            CamusDBException inUse = await RefusedAsync(() => LifecycleAsync(follower, db, $"ALTER DATABASE {db} COMPLETE EDITION 'v2'"));
            Assert.AreEqual(CamusDBErrorCodes.EditionInUse, inUse.Code, inUse.Message);

            // With every group stopped, each row reads the same through the two editions, on every node.
            await workload.PauseAllAsync();
            await RequireEditionsAgreeAsync(cluster, db, workload);
            await RequireLossyRoundTripKeptAsync(cluster, db);
            workload.ResumeAll();
            await workload.WaitForMoreCommitsAsync(30);

            switch (ending)
            {
                case Ending.Completion:
                    workload.SetPhase(Phase.Completing);
                    await LifecycleAsync(follower, db, $"ALTER DATABASE {db} COMPLETE EDITION 'v2' FORCE");
                    break;

                case Ending.Rollback:
                    workload.SetPhase(Phase.RollingBack);
                    await LifecycleAsync(follower, db, $"ALTER DATABASE {db} ROLLBACK EDITION 'v2'");
                    break;

                case Ending.Deadline:
                    await CloseAndOpenAtTheDeadlineAsync(cluster, db, workload);
                    workload.SetPhase(Phase.Completing);
                    await LifecycleAsync(follower, db, $"ALTER DATABASE {db} COMPLETE EDITION 'v2' FORCE");
                    break;
            }

            workload.SetPhase(Phase.Ended);
            await cluster.WaitForSchemaConvergenceAsync(db, follower.Database!.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));
            await workload.WaitForMoreCommitsAsync(30);
            await workload.StopAllAsync();

            TestContext.Progress.WriteLine(workload.Report());
            Assert.That(workload.Unexpected, Is.Empty, workload.Report());

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                await cluster.ReopenDatabaseAsync(node.Index, db);

            if (ending == Ending.Rollback)
                await RequireRolledBackAsync(cluster, db, workload);
            else
                await RequireCompletedAsync(cluster, db, workload);
        }
        finally
        {
            if (workload is not null)
                await workload.StopAllAsync();

            await cluster.DisposeAsync();
        }
    }

    private static async Task CreateSchemaAsync(InProcessSchemaCluster cluster, InProcessSchemaCluster.Node leader, string db, Workload workload)
    {
        await ClusterStatements.AutocommitAsync(leader, db,
            "CREATE TABLE orders (id INT64 PRIMARY KEY, total FLOAT64 NOT NULL, note STRING NULL, " +
            "legacy_flag BOOL NOT NULL DEFAULT (true), CHECK (total >= 0))", ddl: true).WaitAsync(Wait);
        await ClusterStatements.AutocommitAsync(leader, db, "CREATE INDEX orders_total ON orders (total)", ddl: true).WaitAsync(Wait);
        await ClusterStatements.AutocommitAsync(leader, db, "CREATE VIEW order_totals AS SELECT id, total, note FROM orders", ddl: true).WaitAsync(Wait);

        for (int start = 1; start <= SeededRows; start += 50)
        {
            List<string> values = [];

            for (long id = start; id < start + 50; id++)
            {
                long k = id % 997;
                values.Add($"({id}, {k}.25, 's{id}')");
                workload.Rows[id] = new RowState(100 * k + 25, $"s{id}", NewShape: false);
            }

            await ClusterStatements.AutocommitAsync(leader, db, "INSERT INTO orders (id, total, note) VALUES " + string.Join(", ", values), ddl: false).WaitAsync(Wait);
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));
    }

    private static async Task RunBlockAsync(InProcessSchemaCluster.Node node, string db)
    {
        KvTransaction tx = await ClusterStatements.BeginSessionAsync(node);
        try
        {
            foreach (string sql in new[]
            {
                "BEGIN EDITION 'v2' WITH (DEADLINE = '2 days')",
                "ALTER TABLE orders ADD COLUMN region STRING NOT NULL USING ('unknown')",
                "ALTER TABLE orders ALTER COLUMN total TYPE INT64 USING (CAST(total * 100 AS int64)) DOWN USING (CAST(total AS float64) / 100)",
                "ALTER TABLE orders DROP COLUMN legacy_flag DOWN USING (false)",
                "ALTER TABLE orders RENAME COLUMN note TO remark",
                "ALTER TABLE orders RENAME TO customer_orders",
            })
                await ClusterStatements.Ddl(node, tx, db, sql).WaitAsync(Wait);

            await node.Database!.Transactions.CommitAsync(tx).WaitAsync(Wait);
        }
        finally
        {
            await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>
    /// The deadline pass of every node runs at an instant after the deadline. Only the schema leader proposes, so one
    /// node closes the previous edition. The two groups that read it get <c>CADB0858</c> until a new deadline opens it.
    /// </summary>
    private static async Task CloseAndOpenAtTheDeadlineAsync(InProcessSchemaCluster cluster, string db, Workload workload)
    {
        HLCTimestamp deadline = cluster.Nodes[0].Database!.SharedSchema.Editions!.Find("v2")!.Deadline;
        HLCTimestamp after = new(deadline.N, deadline.L + 1, 0);

        workload.SetPhase(Phase.Closed);

        int closed = 0;
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            closed += await node.Executor.RunEditionDeadlinePassAsync(after).WaitAsync(Wait);

        Assert.AreEqual(1, closed, "only the schema leader closes the previous edition");

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

        long refusedBefore = workload.Count("deadline-refused");
        await workload.WaitForAsync(() => workload.Count("deadline-refused") >= refusedBefore + 10, "refusals at the deadline");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            CamusDBException refused = await RefusedAsync(() => ClusterStatements.QueryAsync(node, db + "@base", "SELECT id FROM orders WHERE id = 1"));
            Assert.AreEqual(CamusDBErrorCodes.EditionPreviousRefused, refused.Code, $"node {node.Index}: {refused.Message}");
        }

        await LifecycleAsync(cluster.Nodes.First(n => n.Index != leader.Index), db, $"ALTER DATABASE {db} ALTER EDITION 'v2' SET (DEADLINE = '1 day')");
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

        // A request that a node refused before it applied the new deadline can still fail with CADB0858.
        await Task.Delay(500);
        workload.SetPhase(Phase.Active);

        long previous = workload.Commits(Group.Previous);
        long unnamed = workload.Commits(Group.Unnamed);
        await workload.WaitForAsync(() => workload.Commits(Group.Previous) > previous + 10 && workload.Commits(Group.Unnamed) > unnamed + 10,
            "writes of the previous edition after the new deadline");
    }

    /// <summary>
    /// Reads every row through both editions on every node. The totals agree through the expressions, the remark is
    /// the note, the new column holds the <c>USING</c> value for a row that the previous edition inserted, and the
    /// dropped column holds the <c>DOWN USING</c> value for a row that the new edition inserted.
    /// </summary>
    private static async Task RequireEditionsAgreeAsync(InProcessSchemaCluster cluster, string db, Workload workload)
    {
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Dictionary<long, Dictionary<string, ColumnValue>> previous = ById(await ClusterStatements.QueryAsync(
                node, db + "@base", "SELECT id, total, note, legacy_flag FROM orders").WaitAsync(Wait));
            Dictionary<long, Dictionary<string, ColumnValue>> next = ById(await ClusterStatements.QueryAsync(
                node, db + "@v2", "SELECT id, total, remark, region FROM customer_orders").WaitAsync(Wait));

            Assert.That(previous.Keys, Is.EquivalentTo(workload.Rows.Keys), $"node {node.Index}: rows of the previous edition");
            Assert.That(next.Keys, Is.EquivalentTo(workload.Rows.Keys), $"node {node.Index}: rows of the new edition");

            foreach ((long id, RowState expected) in workload.Rows)
            {
                string where = $"node {node.Index}, row {id}";
                Assert.AreEqual(expected.NewTotal, next[id]["total"].LongValue, where + ": total of the new edition");
                Assert.AreEqual(expected.NewTotal / 100.0, previous[id]["total"].FloatValue, where + ": total of the previous edition");
                Assert.AreEqual(expected.Note, next[id]["remark"].StrValue, where + ": remark");
                Assert.AreEqual(expected.Note, previous[id]["note"].StrValue, where + ": note");
                Assert.AreEqual(expected.NewShape ? "eu" : "unknown", next[id]["region"].StrValue, where + ": region");
                Assert.AreEqual(!expected.NewShape, previous[id]["legacy_flag"].BoolValue, where + ": legacy_flag");
            }

            // The index copy of each edition holds an entry for every row.
            Assert.AreEqual(workload.Rows.Count, (await ClusterStatements.QueryAsync(
                node, db + "@v2", "SELECT id FROM customer_orders@{FORCE_INDEX=orders_total} WHERE total >= 0").WaitAsync(Wait)).Count, $"node {node.Index}: index of the new edition");
            Assert.AreEqual(workload.Rows.Count, (await ClusterStatements.QueryAsync(
                node, db + "@base", "SELECT id FROM orders@{FORCE_INDEX=orders_total} WHERE total >= 0").WaitAsync(Wait)).Count, $"node {node.Index}: index of the previous edition");
            Assert.AreEqual(workload.Rows.Count, (await ClusterStatements.QueryAsync(node, db + "@base", "SELECT id FROM order_totals").WaitAsync(Wait)).Count);
            Assert.AreEqual(workload.Rows.Count, (await ClusterStatements.QueryAsync(node, db + "@v2", "SELECT id FROM order_totals").WaitAsync(Wait)).Count);

            // The CHECK holds in each edition.
            Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, (await RefusedAsync(() => ClusterStatements.AutocommitAsync(
                node, db + "@base", "INSERT INTO orders (id, total) VALUES (999999001, -1.25)", ddl: false))).Code);
            Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, (await RefusedAsync(() => ClusterStatements.AutocommitAsync(
                node, db + "@v2", "INSERT INTO customer_orders (id, total, region) VALUES (999999001, -25, 'eu')", ddl: false))).Code);
        }
    }

    /// <summary>
    /// A value of the new edition that the previous type cannot hold exactly stays as it was through an update of the
    /// previous edition that does not change it: only an update of the total computes the total again.
    /// </summary>
    private static async Task RequireLossyRoundTripKeptAsync(InProcessSchemaCluster cluster, string db)
    {
        const long id = 999999002;
        await ClusterStatements.AutocommitAsync(cluster.Nodes[0], db + "@v2",
            $"INSERT INTO customer_orders (id, total, remark, region) VALUES ({id}, 1234567, 'lossy', 'eu')", ddl: false).WaitAsync(Wait);
        await ClusterStatements.AutocommitAsync(cluster.Nodes[1], db + "@base",
            $"UPDATE orders SET note = 'touched' WHERE id = {id}", ddl: false).WaitAsync(Wait);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Dictionary<string, ColumnValue> row = (await ClusterStatements.QueryAsync(
                node, db + "@v2", $"SELECT total, remark FROM customer_orders WHERE id = {id}").WaitAsync(Wait)).Single();
            Assert.AreEqual(1234567, row["total"].LongValue, $"node {node.Index}");
            Assert.AreEqual("touched", row["remark"].StrValue, $"node {node.Index}");
        }

        await ClusterStatements.AutocommitAsync(cluster.Nodes[2], db + "@v2", $"DELETE FROM customer_orders WHERE id = {id}", ddl: false).WaitAsync(Wait);
    }

    private static async Task RequireCompletedAsync(InProcessSchemaCluster cluster, string db, Workload workload)
    {
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.AreEqual(EditionState.Current, node.Database!.SharedSchema.Editions!.Find("v2")!.State, $"node {node.Index}");

            CamusDBException retired = await RefusedAsync(() => ClusterStatements.QueryAsync(node, db + "@base", "SELECT id FROM orders"));
            Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, retired.Code, $"node {node.Index}: {retired.Message}");

            CamusDBException gone = await RefusedAsync(() => ClusterStatements.QueryAsync(node, db, "SELECT id FROM orders"));
            Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, gone.Code, $"node {node.Index}: {gone.Message}");

            List<Dictionary<string, ColumnValue>> rows = await ClusterStatements.QueryAsync(node, db, "SELECT * FROM customer_orders").WaitAsync(Wait);
            Assert.That(rows[0].Keys, Is.EquivalentTo(new[] { "id", "total", "remark", "region" }), $"node {node.Index}");

            Dictionary<long, Dictionary<string, ColumnValue>> byId = ById(rows);
            Assert.That(byId.Keys, Is.EquivalentTo(workload.Rows.Keys), $"node {node.Index}: rows");

            foreach ((long id, RowState expected) in workload.Rows)
            {
                Assert.AreEqual(expected.NewTotal, byId[id]["total"].LongValue, $"node {node.Index}, row {id}: total");
                Assert.AreEqual(expected.Note, byId[id]["remark"].StrValue, $"node {node.Index}, row {id}: remark");
                Assert.AreEqual(expected.NewShape ? "eu" : "unknown", byId[id]["region"].StrValue, $"node {node.Index}, row {id}: region");
            }

            Assert.AreEqual(workload.Rows.Count, (await ClusterStatements.QueryAsync(
                node, db, "SELECT id FROM customer_orders@{FORCE_INDEX=orders_total} WHERE total >= 0").WaitAsync(Wait)).Count, $"node {node.Index}: index");

            Dictionary<long, Dictionary<string, ColumnValue>> view = ById(await ClusterStatements.QueryAsync(node, db, "SELECT id, total FROM order_totals").WaitAsync(Wait));
            Assert.AreEqual(workload.Rows.Count, view.Count, $"node {node.Index}: view");
            Assert.AreEqual(workload.Rows[1].NewTotal, view[1]["total"].LongValue, $"node {node.Index}: the view reads the new column");
        }
    }

    private static async Task RequireRolledBackAsync(InProcessSchemaCluster cluster, string db, Workload workload)
    {
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.AreEqual(EditionState.RolledBack, node.Database!.SharedSchema.Editions!.Find("v2")!.State, $"node {node.Index}");

            CamusDBException refused = await RefusedAsync(() => ClusterStatements.QueryAsync(node, db + "@v2", "SELECT id FROM customer_orders"));
            Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, refused.Code, $"node {node.Index}: {refused.Message}");

            List<Dictionary<string, ColumnValue>> rows = await ClusterStatements.QueryAsync(node, db, "SELECT * FROM orders").WaitAsync(Wait);
            Assert.That(rows[0].Keys, Is.EquivalentTo(new[] { "id", "total", "note", "legacy_flag" }), $"node {node.Index}");

            Dictionary<long, Dictionary<string, ColumnValue>> byId = ById(rows);
            Assert.That(byId.Keys, Is.EquivalentTo(workload.Rows.Keys), $"node {node.Index}: rows");

            // The writes of the new edition stay, as DOWN USING computed them.
            foreach ((long id, RowState expected) in workload.Rows)
            {
                Assert.AreEqual(expected.NewTotal / 100.0, byId[id]["total"].FloatValue, $"node {node.Index}, row {id}: total");
                Assert.AreEqual(expected.Note, byId[id]["note"].StrValue, $"node {node.Index}, row {id}: note");
                Assert.AreEqual(!expected.NewShape, byId[id]["legacy_flag"].BoolValue, $"node {node.Index}, row {id}: legacy_flag");
            }

            Assert.AreEqual(workload.Rows.Count, (await ClusterStatements.QueryAsync(
                node, db, "SELECT id FROM orders@{FORCE_INDEX=orders_total} WHERE total >= 0").WaitAsync(Wait)).Count, $"node {node.Index}: index");
            Assert.AreEqual(workload.Rows.Count, (await ClusterStatements.QueryAsync(node, db, "SELECT id FROM order_totals").WaitAsync(Wait)).Count, $"node {node.Index}: view");
        }
    }

    private static Task LifecycleAsync(InProcessSchemaCluster.Node node, string db, string sql) =>
        ClusterStatements.AutocommitAsync(node, db, sql, ddl: true).WaitAsync(Wait);

    private static Dictionary<long, Dictionary<string, ColumnValue>> ById(List<Dictionary<string, ColumnValue>> rows) =>
        rows.ToDictionary(r => r["id"].LongValue);

    private static async Task<CamusDBException> RefusedAsync(Func<Task> action)
    {
        try
        {
            await action().WaitAsync(Wait);
        }
        catch (CamusDBException e)
        {
            return e;
        }

        Assert.Fail("the statement must be refused");
        return null!;
    }

    private enum Group
    {
        Previous,
        Unnamed,
        New,
    }

    /// <summary>The part of the migration that explains a refusal. The test sets it before the statement that starts the part.</summary>
    private enum Phase
    {
        Block,
        Active,
        Closed,
        Completing,
        RollingBack,
        Ended,
    }

    /// <summary>A committed row: its total in the units of the new edition, its note, and whether the new edition inserted it.</summary>
    private sealed record RowState(long NewTotal, string Note, bool NewShape);

    /// <summary>
    /// The client groups. Each group runs two workers. A worker sends each transaction to the next node and owns its
    /// rows: the rows that it inserted, and the seeded rows whose id modulo 6 is its slot. So each row has one writer,
    /// and the expected state of a row is the state of its last commit.
    /// </summary>
    private sealed class Workload
    {
        private static readonly HashSet<string> RetryCodes =
        [
            CamusDBErrorCodes.TransactionConflict,
            CamusDBErrorCodes.SchemaCatchingUp,
            CamusDBErrorCodes.TransactionMustRetry,
            CamusDBErrorCodes.TransactionLifetimeExceeded,
            CamusDBErrorCodes.ConcurrentSchemaChange,
        ];

        private readonly InProcessSchemaCluster cluster;

        private readonly string db;

        private readonly Ending ending;

        private readonly Dictionary<Group, (CancellationTokenSource Stop, Task[] Workers)> running = [];

        private readonly ConcurrentDictionary<string, long> counts = new(StringComparer.Ordinal);

        private int phase = (int)Phase.Active;

        private volatile TaskCompletionSource? resume;

        private int paused;

        public Workload(InProcessSchemaCluster cluster, string db, Ending ending)
        {
            this.cluster = cluster;
            this.db = db;
            this.ending = ending;
        }

        public ConcurrentDictionary<long, RowState> Rows { get; } = new();

        public ConcurrentQueue<string> Unexpected { get; } = new();

        public void SetPhase(Phase next) => Volatile.Write(ref phase, (int)next);

        private Phase Current => (Phase)Volatile.Read(ref phase);

        public long Count(string key) => counts.TryGetValue(key, out long value) ? value : 0;

        public long Commits(Group group) => Count($"{group}:commit");

        public void Start(Group group)
        {
            CancellationTokenSource stop = new();
            Task[] workers = [RunWorkerAsync(group, 0, stop.Token), RunWorkerAsync(group, 1, stop.Token)];
            running[group] = (stop, workers);
        }

        public async Task StopAllAsync()
        {
            ResumeAll();

            foreach ((CancellationTokenSource stop, Task[] workers) in running.Values)
            {
                stop.Cancel();
                await Task.WhenAll(workers);
            }

            running.Clear();
        }

        /// <summary>Stops every worker at its next transaction and waits until each one is idle.</summary>
        public async Task PauseAllAsync()
        {
            resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int workers = running.Values.Sum(r => r.Workers.Count(w => !w.IsCompleted));
            await WaitForAsync(() => Volatile.Read(ref paused) >= running.Values.Sum(r => r.Workers.Count(w => !w.IsCompleted)), $"{workers} workers to pause");
        }

        public void ResumeAll()
        {
            TaskCompletionSource? gate = resume;
            resume = null;
            gate?.TrySetResult();
        }

        public Task WaitForCommitsAsync(Group group, long commits) =>
            WaitForAsync(() => Commits(group) >= commits, $"{commits} commits of {group}");

        public Task WaitForMoreCommitsAsync(long commits)
        {
            long start = running.Keys.Sum(Commits);
            return WaitForAsync(() => running.Keys.Sum(Commits) >= start + commits, $"{commits} more commits");
        }

        public async Task WaitForAsync(Func<bool> condition, string what)
        {
            long deadline = Environment.TickCount64 + (long)Wait.TotalMilliseconds;

            while (!condition())
            {
                if (Environment.TickCount64 > deadline)
                    Assert.Fail($"Timed out waiting for {what}. {Report()}");

                await Task.Delay(20);
            }
        }

        public string Report() =>
            "Outcomes: " + string.Join(", ", counts.OrderBy(c => c.Key, StringComparer.Ordinal).Select(c => $"{c.Key}={c.Value}")) +
            (Unexpected.IsEmpty ? "" : "\nUnexpected:\n" + string.Join("\n", Unexpected.Take(20)));

        private void Add(string key) => counts.AddOrUpdate(key, 1, static (_, n) => n + 1);

        private async Task RunWorkerAsync(Group group, int worker, CancellationToken stop)
        {
            await Task.Yield();

            int slot = (int)group * 2 + worker;
            long nextId = 1_000_000L * (slot + 1);
            List<long> own = [];
            Random random = new(slot * 7919 + 17);
            long[] seeded = [.. Enumerable.Range(1, SeededRows).Select(i => (long)i).Where(id => id % 6 == slot)];
            bool newNames = group == Group.New;
            string name = group switch { Group.Previous => db + "@base", Group.New => db + "@v2", _ => db };
            int turn = slot;
            long sequence = 0;

            while (!stop.IsCancellationRequested)
            {
                if (resume is { } gate)
                {
                    Interlocked.Increment(ref paused);
                    await gate.Task;
                    Interlocked.Decrement(ref paused);
                    continue;
                }

                int choice = random.Next(10);
                long id = nextId;
                long seededId = seeded[random.Next(seeded.Length)];
                long ownId = own.Count > 0 ? own[random.Next(own.Count)] : -1;
                int value = random.Next(1, 4000);
                string note = $"w{slot}-{++sequence}";

                for (int attempt = 0; ; attempt++)
                {
                    InProcessSchemaCluster.Node node = cluster.Nodes[turn++ % cluster.Nodes.Length];
                    List<(string Sql, Action OnCommit)> statements = [];

                    if (choice < 5 || choice == 9)
                    {
                        statements.Add(Insert(id, value, newNames, own));
                        if (choice == 9)
                            statements.Add(Annotate(seededId, note, newNames));
                    }
                    else if (choice < 7 && ownId >= 0)
                        statements.Add(SetTotal(ownId, value, newNames));
                    else
                        statements.Add(Annotate(seededId, note, newNames));

                    Decision decision = await RunAsync(group, node, name, statements, newNames);

                    if (decision == Decision.Committed)
                    {
                        if (choice < 5 || choice == 9)
                            nextId++;
                        break;
                    }

                    if (decision == Decision.Stop)
                        return;

                    if (decision == Decision.UseNewNames)
                    {
                        newNames = true;
                        continue;
                    }

                    if (decision == Decision.Skip || attempt >= 50)
                    {
                        if (attempt >= 50)
                            Unexpected.Enqueue($"{group}: gave up after {attempt} retries");
                        break;
                    }

                    await Task.Delay(Math.Min(200, 10 * (attempt + 1)), CancellationToken.None);
                }

                await Task.Delay(5, CancellationToken.None);
            }
        }

        private (string, Action) Insert(long id, int value, bool newNames, List<long> own)
        {
            if (newNames)
            {
                long total = 25L * value;
                return ($"INSERT INTO customer_orders (id, total, remark, region) VALUES ({id}, {total}, 'n{id}', 'eu')",
                    () => { Rows[id] = new RowState(total, $"n{id}", NewShape: true); own.Add(id); });
            }

            return ($"INSERT INTO orders (id, total, note, legacy_flag) VALUES ({id}, {value.ToString(CultureInfo.InvariantCulture)}.25, 'p{id}', true)",
                () => { Rows[id] = new RowState(100L * value + 25, $"p{id}", NewShape: false); own.Add(id); });
        }

        private (string, Action) SetTotal(long id, int value, bool newNames) =>
            newNames
                ? ($"UPDATE customer_orders SET total = {25L * value} WHERE id = {id}", () => Rows[id] = Rows[id] with { NewTotal = 25L * value })
                : ($"UPDATE orders SET total = {value.ToString(CultureInfo.InvariantCulture)}.25 WHERE id = {id}", () => Rows[id] = Rows[id] with { NewTotal = 100L * value + 25 });

        private (string, Action) Annotate(long id, string note, bool newNames) =>
            ($"UPDATE {(newNames ? "customer_orders SET remark" : "orders SET note")} = '{note}' WHERE id = {id}", () => Rows[id] = Rows[id] with { Note = note });

        private async Task<Decision> RunAsync(Group group, InProcessSchemaCluster.Node node, string name, List<(string Sql, Action OnCommit)> statements, bool newNames)
        {
            KvTransaction tx = await node.Database!.Transactions.BeginAsync();
            try
            {
                foreach ((string sql, Action _) in statements)
                    await ClusterStatements.Write(node, tx, name, sql).WaitAsync(Wait);

                await node.Database!.Transactions.CommitAsync(tx).WaitAsync(Wait);

                foreach ((string _, Action onCommit) in statements)
                    onCommit();

                Add($"{group}:commit");
                if (statements.Count > 1)
                    Add($"{group}:commit-two-statements");

                return Decision.Committed;
            }
            catch (CamusDBException e)
            {
                Decision decision = Classify(group, e, newNames);
                Add(decision switch
                {
                    Decision.Retry => $"{group}:retry:{e.Code}",
                    Decision.Unexpected => $"{group}:unexpected:{e.Code}",
                    Decision.Skip => "deadline-refused",
                    _ => $"{group}:{decision}:{e.Code}",
                });

                if (decision == Decision.Unexpected)
                {
                    Unexpected.Enqueue($"{group} ({Current}, node {node.Index}, {name}): {e.Code} {e.Message} | {string.Join("; ", statements.Select(s => s.Sql))}\n{e.StackTrace}");
                    return Decision.Retry;
                }

                return decision;
            }
            catch (TimeoutException e)
            {
                Unexpected.Enqueue($"{group} ({Current}, node {node.Index}): timeout {e.Message}");
                return Decision.Stop;
            }
            finally
            {
                await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }

        /// <summary>
        /// The rule for a failed transaction. Write-shape and transaction conflicts are retried in every phase. Any other
        /// failure is allowed only by the end of the migration: the deadline refuses the previous edition and requests with
        /// no edition; the completion retires the previous edition, and moves requests with no edition to the new names;
        /// the rollback retires the new edition.
        /// </summary>
        private Decision Classify(Group group, CamusDBException e, bool newNames)
        {
            if (RetryCodes.Contains(e.Code))
                return Decision.Retry;

            Phase now = Current;
            bool oldNames = group == Group.Previous || (group == Group.Unnamed && !newNames);
            bool namesGone = e.Code is CamusDBErrorCodes.TableDoesntExist or CamusDBErrorCodes.UnknownColumn;

            switch (now)
            {
                case Phase.Closed when oldNames && e.Code == CamusDBErrorCodes.EditionPreviousRefused:
                    return Decision.Skip;

                case Phase.Completing or Phase.Ended when ending != Ending.Rollback:
                    if (group == Group.Previous && (e.Code == CamusDBErrorCodes.EditionNotSelectable || namesGone))
                        return Decision.Stop;

                    if (group == Group.Unnamed && oldNames && (namesGone || e.Code == CamusDBErrorCodes.EditionNotSelectable))
                        return Decision.UseNewNames;

                    // A transaction that a statement with no edition bound before the completion.
                    if (group == Group.Unnamed && e.Code is CamusDBErrorCodes.EditionNotSelectable or CamusDBErrorCodes.InvalidInput)
                        return Decision.Retry;
                    break;

                case Phase.RollingBack or Phase.Ended when ending == Ending.Rollback:
                    if (group == Group.New && (e.Code == CamusDBErrorCodes.EditionNotSelectable || namesGone))
                        return Decision.Stop;

                    if (group == Group.Unnamed && e.Code is CamusDBErrorCodes.EditionNotSelectable or CamusDBErrorCodes.InvalidInput)
                        return Decision.Retry;
                    break;
            }

            return Decision.Unexpected;
        }
    }

    private enum Decision
    {
        Committed,
        Retry,
        Skip,
        UseNewNames,
        Stop,
        Unexpected,
    }
}
