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

using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Cluster;

using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A schema change whose checkpoint the schema leader could not write. The leader marks itself degraded and
/// gives up the leadership, and the next leader writes the checkpoint of a later change. A node that opens the
/// database after that loads the KV checkpoint and skips the schema log up to its version, so that checkpoint
/// must hold the lost change too. Each test reopens the database on a third node, which reads only the KV
/// checkpoint, and checks that the lost change is there.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterLostSchemaCheckpoint
{
    private sealed record Setup(InProcessSchemaCluster Cluster, string Db, InProcessSchemaCluster.Node Leader, InProcessSchemaCluster.Node Next, InProcessSchemaCluster.Node Reader);

    private static async Task<Setup> StartAsync()
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            wireLeaderForwarder: true,
            options: CamusDBOptions.Default with { CoordinatorJobSweepIntervalMs = 0, TransactionalDdlEnabled = true });

        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        InProcessSchemaCluster.Node[] others = [.. cluster.Nodes.Where(n => n.Index != leader.Index)];

        await AutocommitAsync(leader, db, "CREATE TABLE base (id int64 PRIMARY KEY, name string)", ddl: true);
        await AutocommitAsync(leader, db, "INSERT INTO base (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')", ddl: false);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        return new Setup(cluster, db, leader, others[0], others[1]);
    }

    /// <summary>
    /// Runs <paramref name="sql"/> on <paramref name="node"/>, the schema leader, while the checkpoint of each
    /// entry that <paramref name="lose"/> matches fails every attempt. The statement succeeds: its change is
    /// committed in the schema log and applied on every node.
    /// </summary>
    private static async Task LoseCheckpointAsync(InProcessSchemaCluster.Node node, string db, string sql, Func<SchemaChangeLogEntry, bool> lose)
    {
        node.Executor.Catalogs.TestFailCheckpointOf = lose;
        try
        {
            await AutocommitAsync(node, db, sql, ddl: true);
        }
        finally
        {
            node.Executor.Catalogs.TestFailCheckpointOf = null;
        }

        Assert.IsTrue(node.Database!.SchemaSubsystemDegraded, "every attempt of the checkpoint failed");
    }

    /// <summary>
    /// Moves the schema leadership to <paramref name="next"/>, which runs <paramref name="laterSql"/> and writes
    /// its checkpoint, and then reopens the database on <paramref name="reader"/>. Returns how many checkpoints
    /// of <paramref name="next"/> found the persisted version behind them.
    /// </summary>
    private static async Task<int> CheckpointOnTheNextLeaderAndReopenAsync(
        Setup setup, InProcessSchemaCluster.Node lostOn, InProcessSchemaCluster.Node next, InProcessSchemaCluster.Node reader,
        string laterSql = "CREATE TABLE later (id int64 PRIMARY KEY)")
    {
        await setup.Cluster.WaitForSchemaConvergenceAsync(setup.Db, lostOn.Database!.Schema.SchemaVersion);
        await setup.Cluster.TransferSchemaLeadershipAsync(setup.Db, next);

        int gapsBefore = next.Executor.Catalogs.CheckpointsThatClosedAGapForTesting;

        await AutocommitAsync(next, setup.Db, laterSql, ddl: true);
        await setup.Cluster.WaitForSchemaConvergenceAsync(setup.Db, next.Database!.Schema.SchemaVersion);

        int gapsClosed = next.Executor.Catalogs.CheckpointsThatClosedAGapForTesting - gapsBefore;

        await setup.Cluster.ReopenDatabaseAsync(reader.Index, setup.Db);

        Assert.AreEqual(next.Database.Schema.SchemaVersion, reader.Database!.Schema.SchemaVersion,
            "the reopened node loaded the checkpoint at the head");

        return gapsClosed;
    }

    private static void AssertTheGapWasClosedOnce(int gapsClosed) =>
        Assert.AreEqual(1, gapsClosed, "the first checkpoint of the next leader found the persisted version behind it and wrote the full schema");

    private static bool IsPublishOf(SchemaChangeLogEntry entry, SchemaElementKind kind) =>
        entry.Op == SchemaOp.SetElementState
        && SchemaDeltaApplier.DecodePayload<SchemaElementStatePayload>(entry) is { State: SchemaElementState.Public } payload
        && payload.ElementKind == kind;

    private static async Task<List<long>> IdsAsync(InProcessSchemaCluster.Node node, string db, string sql) =>
        [.. (await QueryAsync(node, db, sql)).Select(row => row["id"].LongValue)];

    private static async Task<bool> MetaKeyExistsAsync(DatabaseDescriptor database, string key)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await database.Kahuna.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None);

        return type == KeyValueResponseType.Get && entry?.Value is { Length: > 0 };
    }

    [Test]
    public async Task ALostCreateTable_IsInTheCheckpointOfTheNextLeader_WithItsRows()
    {
        Setup setup = await StartAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;

        await LoseCheckpointAsync(setup.Leader, setup.Db, "CREATE TABLE lost (id int64 PRIMARY KEY, name string)", e => e.Op == SchemaOp.CreateTable);
        await AutocommitAsync(setup.Leader, setup.Db, "INSERT INTO lost (id, name) VALUES (1, 'x'), (2, 'y')", ddl: false);

        int gapsClosed = await CheckpointOnTheNextLeaderAndReopenAsync(setup, setup.Leader, setup.Next, setup.Reader);

        Assert.IsTrue(setup.Reader.Database!.Schema.Tables.ContainsKey("lost"), "the table is in the checkpoint");
        CollectionAssert.AreEqual(new[] { 1L, 2L }, await IdsAsync(setup.Reader, setup.Db, "SELECT id FROM lost ORDER BY id"), "and its rows are readable");
        AssertTheGapWasClosedOnce(gapsClosed);
    }

    /// <summary>
    /// The checkpoint of the step that makes the column public is lost. A row written after that step has the
    /// layout of that step, and the next leader changes the layout again, so the reopened node decodes the row
    /// only if the checkpoint also holds the layout of the lost step.
    /// </summary>
    [Test]
    public async Task ALostAddColumn_IsInTheCheckpointOfTheNextLeader_WithTheLayoutOfItsRows()
    {
        Setup setup = await StartAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;

        await LoseCheckpointAsync(setup.Leader, setup.Db, "ALTER TABLE base ADD COLUMN year int64", e => IsPublishOf(e, SchemaElementKind.Column));
        await AutocommitAsync(setup.Leader, setup.Db, "UPDATE base SET year = 2001 WHERE id = 1", ddl: false);

        int gapsClosed = await CheckpointOnTheNextLeaderAndReopenAsync(setup, setup.Leader, setup.Next, setup.Reader, "ALTER TABLE base ADD COLUMN extra string");

        TableColumnSchema year = setup.Reader.Database!.Schema.Tables["base"].Columns.Single(c => c.Name == "year");
        Assert.AreEqual(SchemaElementState.Public, year.State, "the column is public in the checkpoint");

        List<Dictionary<string, ColumnValue>> rows = await QueryAsync(setup.Reader, setup.Db, "SELECT id, year FROM base WHERE id = 1");
        Assert.AreEqual(2001L, rows.Single()["year"].LongValue, "and the row written under the lost layout decodes");
        AssertTheGapWasClosedOnce(gapsClosed);
    }

    [Test]
    public async Task ALostCreateIndex_IsInTheCheckpointOfTheNextLeader()
    {
        Setup setup = await StartAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;

        await LoseCheckpointAsync(setup.Leader, setup.Db, "CREATE INDEX name_idx ON base (name)", e => IsPublishOf(e, SchemaElementKind.Index));

        int gapsClosed = await CheckpointOnTheNextLeaderAndReopenAsync(setup, setup.Leader, setup.Next, setup.Reader);

        TableIndexSchema index = setup.Reader.Database!.Schema.Tables["base"].Indexes!.Single(i => i.Name == "name_idx");
        Assert.AreEqual(SchemaElementState.Public, index.State, "the index is public in the checkpoint");
        CollectionAssert.AreEqual(new[] { 2L }, await IdsAsync(setup.Reader, setup.Db, "SELECT id FROM base WHERE name = 'b'"));
        AssertTheGapWasClosedOnce(gapsClosed);
    }

    [Test]
    public async Task ALostCreateView_IsInTheCheckpointOfTheNextLeader()
    {
        Setup setup = await StartAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;

        await LoseCheckpointAsync(setup.Leader, setup.Db, "CREATE VIEW v AS SELECT id FROM base WHERE id > 1", e => e.Op == SchemaOp.CreateView);

        int gapsClosed = await CheckpointOnTheNextLeaderAndReopenAsync(setup, setup.Leader, setup.Next, setup.Reader);

        Assert.IsTrue(setup.Reader.Database!.Schema.Views.ContainsKey("v"), "the view is in the checkpoint");
        CollectionAssert.AreEqual(new[] { 2L, 3L }, await IdsAsync(setup.Reader, setup.Db, "SELECT id FROM v ORDER BY id"));
        AssertTheGapWasClosedOnce(gapsClosed);
    }

    [Test]
    public async Task ALostDropView_IsInTheCheckpointOfTheNextLeader()
    {
        Setup setup = await StartAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;

        await AutocommitAsync(setup.Leader, setup.Db, "CREATE VIEW v AS SELECT id FROM base", ddl: true);
        await LoseCheckpointAsync(setup.Leader, setup.Db, "DROP VIEW v", e => e.Op == SchemaOp.DropView);

        int gapsClosed = await CheckpointOnTheNextLeaderAndReopenAsync(setup, setup.Leader, setup.Next, setup.Reader);

        Assert.IsFalse(setup.Reader.Database!.Schema.Views.ContainsKey("v"), "the dropped view does not come back");
        AssertTheGapWasClosedOnce(gapsClosed);
    }

    [Test]
    public async Task ALostCreateSequence_IsInTheCheckpointOfTheNextLeader()
    {
        Setup setup = await StartAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;

        await LoseCheckpointAsync(setup.Leader, setup.Db, "CREATE SEQUENCE sq", e => e.Op == SchemaOp.CreateSequence);

        int gapsClosed = await CheckpointOnTheNextLeaderAndReopenAsync(setup, setup.Leader, setup.Next, setup.Reader);

        Assert.IsTrue(setup.Reader.Database!.Schema.Sequences.ContainsKey("sq"), "the sequence is in the checkpoint");
        AssertTheGapWasClosedOnce(gapsClosed);
    }

    [Test]
    public async Task ALostDropSequence_IsInTheCheckpointOfTheNextLeader()
    {
        Setup setup = await StartAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;

        await AutocommitAsync(setup.Leader, setup.Db, "CREATE SEQUENCE sq", ddl: true);
        await LoseCheckpointAsync(setup.Leader, setup.Db, "DROP SEQUENCE sq", e => e.Op == SchemaOp.DropSequence);

        int gapsClosed = await CheckpointOnTheNextLeaderAndReopenAsync(setup, setup.Leader, setup.Next, setup.Reader);

        Assert.IsFalse(setup.Reader.Database!.Schema.Sequences.ContainsKey("sq"), "the dropped sequence does not come back");
        AssertTheGapWasClosedOnce(gapsClosed);
    }

    /// <summary>
    /// A transaction drops a table, and the checkpoint of its publish is lost. The next leader applied the
    /// publish live, so its first checkpoint deletes the table key and writes the orphan record of the drop.
    /// </summary>
    [Test]
    public async Task ALostPublishOfADropTable_IsInTheCheckpointOfTheNextLeader_WithItsOrphanRecord()
    {
        Setup setup = await StartAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;

        string tableId = setup.Leader.Database!.Schema.Tables["base"].Id!;

        setup.Leader.Executor.Catalogs.TestFailCheckpointOf = e => e.Op == SchemaOp.PublishChangeSet;
        try
        {
            KvTransaction tx = await BeginSessionAsync(setup.Leader);
            try
            {
                await Ddl(setup.Leader, tx, setup.Db, "DROP TABLE base");
                await setup.Leader.Database!.Transactions.CommitAsync(tx);
            }
            finally
            {
                await setup.Leader.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }
        finally
        {
            setup.Leader.Executor.Catalogs.TestFailCheckpointOf = null;
        }

        Assert.IsTrue(setup.Leader.Database!.SchemaSubsystemDegraded, "every attempt of the publish checkpoint failed");

        int gapsClosed = await CheckpointOnTheNextLeaderAndReopenAsync(setup, setup.Leader, setup.Next, setup.Reader);

        Assert.IsFalse(setup.Reader.Database!.Schema.Tables.ContainsKey("base"), "the dropped table does not come back");
        Assert.IsFalse(await MetaKeyExistsAsync(setup.Reader.Database, MetaKeys.TableKey(setup.Reader.Database.Id, tableId)), "its table key is deleted");
        Assert.IsTrue(await MetaKeyExistsAsync(setup.Reader.Database, MetaKeys.OrphanKey(setup.Reader.Database.Id, tableId)), "its orphan record is on disk");
        AssertTheGapWasClosedOnce(gapsClosed);

        await AutocommitAsync(setup.Next, setup.Db, $"CREATE TABLE back RELINK TO '{tableId}'", ddl: true);
        CollectionAssert.AreEqual(new[] { 1L, 2L, 3L }, await IdsAsync(setup.Next, setup.Db, "SELECT id FROM back ORDER BY id"), "the orphan record brings the rows back");
    }

    /// <summary>
    /// Two leaders in a row lose the checkpoint of their change, so the persisted version is 2 entries behind
    /// when the third leader writes its checkpoint.
    /// </summary>
    [Test]
    public async Task TwoLostCheckpointsInARow_AreBothInTheCheckpointOfTheThirdLeader()
    {
        Setup setup = await StartAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;

        await LoseCheckpointAsync(setup.Leader, setup.Db, "CREATE TABLE first_lost (id int64 PRIMARY KEY)", e => e.Op == SchemaOp.CreateTable);

        await setup.Cluster.WaitForSchemaConvergenceAsync(setup.Db, setup.Leader.Database!.Schema.SchemaVersion);
        await setup.Cluster.TransferSchemaLeadershipAsync(setup.Db, setup.Next);

        await LoseCheckpointAsync(setup.Next, setup.Db, "CREATE TABLE second_lost (id int64 PRIMARY KEY)", e => e.Op == SchemaOp.CreateTable);

        // The first leader reopens: a new descriptor is not degraded, and it reads only the checkpoint.
        int gapsClosed = await CheckpointOnTheNextLeaderAndReopenAsync(setup, setup.Next, setup.Reader, setup.Leader);

        Assert.IsTrue(setup.Leader.Database!.Schema.Tables.ContainsKey("first_lost"));
        Assert.IsTrue(setup.Leader.Database.Schema.Tables.ContainsKey("second_lost"));
        AssertTheGapWasClosedOnce(gapsClosed);
    }

    /// <summary>A checkpoint that finds the persisted version at its own base version writes only its own change.</summary>
    [Test]
    public async Task ACheckpointWithNoLostEntryBeforeIt_WritesOnlyItsOwnChange()
    {
        Setup setup = await StartAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;

        int gapsBefore = setup.Leader.Executor.Catalogs.CheckpointsThatClosedAGapForTesting;

        await AutocommitAsync(setup.Leader, setup.Db, "CREATE TABLE plain (id int64 PRIMARY KEY)", ddl: true);
        await AutocommitAsync(setup.Leader, setup.Db, "CREATE VIEW pv AS SELECT id FROM plain", ddl: true);

        Assert.AreEqual(gapsBefore, setup.Leader.Executor.Catalogs.CheckpointsThatClosedAGapForTesting);
        Assert.IsFalse(setup.Leader.Database!.SchemaSubsystemDegraded);
    }
}
