/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// <c>ALTER TABLE t RENAME INDEX a TO b</c> in an edition block on a cluster of three nodes. One node runs the block;
/// every node then finds the index under its previous name in the previous edition and under its new name in the new
/// edition, also a node that cached a plan of the hint before the block. After the completion every node finds the
/// new name only. A second edition that renames the index again and rolls back leaves every node with the name from
/// before it.
/// </summary>
[TestFixture]
public sealed class TestClusterEditionIndexNames
{
    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger = sharedLoggerFactory.CreateLogger<ICamusDB>();

    // The test completes the edition right after it used the previous edition; the guard on that has its own tests.
    private static readonly CamusDBOptions options = CamusDBOptions.Default with { TransactionalDdlEnabled = true, EditionRecentUseMs = 0 };

    private const string HintOld = "SELECT id FROM prices@{FORCE_INDEX=prices_amount} WHERE amount = 10";

    private const string HintNew = "SELECT id FROM prices@{FORCE_INDEX=prices_by_amount} WHERE amount = 10";

    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(60);

    [Test]
    public async Task RenameIndex_InABlock_EveryNodeFindsTheIndexUnderTheNameOfTheEditionOfTheRequest()
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 1, loggerFactory: sharedLoggerFactory, logger: logger, options: options, wireLeaderForwarder: true);

        try
        {
            string db = cluster.NextSchemaLogDatabaseName();
            await cluster.OpenDatabaseOnAllNodesAsync(db);

            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            await ClusterStatements.AutocommitAsync(leader, db, "CREATE TABLE prices (id INT64 PRIMARY KEY, amount INT64)", ddl: true).WaitAsync(Wait);
            await ClusterStatements.AutocommitAsync(leader, db, "CREATE INDEX prices_amount ON prices (amount)", ddl: true).WaitAsync(Wait);
            await ClusterStatements.AutocommitAsync(leader, db, "INSERT INTO prices (id, amount) VALUES (1, 10), (2, 20)", ddl: false).WaitAsync(Wait);
            await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

            // Each node plans the hint before the block, so its caches hold a plan of the shared schema.
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                Assert.AreEqual(1, await IdAsync(node, db, HintOld), $"node {node.Index} before the block");

            InProcessSchemaCluster.Node runner = cluster.Nodes.First(n => n.Index != leader.Index);
            KvTransaction tx = await ClusterStatements.BeginSessionAsync(runner);
            try
            {
                await ClusterStatements.Ddl(runner, tx, db, "BEGIN EDITION 'v1'").WaitAsync(Wait);
                await ClusterStatements.Ddl(runner, tx, db, "ALTER TABLE prices RENAME INDEX prices_amount TO prices_by_amount").WaitAsync(Wait);
                await runner.Database!.Transactions.CommitAsync(tx).WaitAsync(Wait);
            }
            finally
            {
                await runner.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
            }

            await cluster.WaitForSchemaConvergenceAsync(db, runner.Database.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Assert.AreEqual(1, await IdAsync(node, db + "@base", HintOld), $"node {node.Index}, previous edition");
                Assert.AreEqual(1, await IdAsync(node, db, HintOld), $"node {node.Index}, no edition");
                Assert.AreEqual(1, await IdAsync(node, db + "@v1", HintNew), $"node {node.Index}, new edition");
                await RequireUnknownKeyAsync(node, db + "@v1", HintOld, "prices_amount");
                await RequireUnknownKeyAsync(node, db + "@base", HintNew, "prices_by_amount");
            }

            await ClusterStatements.AutocommitAsync(leader, db, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'", ddl: true).WaitAsync(Wait);
            await cluster.WaitForSchemaConvergenceAsync(db, leader.Database.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Assert.AreEqual(1, await IdAsync(node, db, HintNew), $"node {node.Index} after the completion");
                await RequireUnknownKeyAsync(node, db, HintOld, "prices_amount");
            }

            // A second edition renames the index again, each node plans the hint of the new edition, and the edition
            // rolls back: each node finds the index under its name before the second edition only.
            const string HintV2 = "SELECT id FROM prices@{FORCE_INDEX=prices_v2} WHERE amount = 10";

            tx = await ClusterStatements.BeginSessionAsync(runner);
            try
            {
                await ClusterStatements.Ddl(runner, tx, db, "BEGIN EDITION 'v2'").WaitAsync(Wait);
                await ClusterStatements.Ddl(runner, tx, db, "ALTER TABLE prices RENAME INDEX prices_by_amount TO prices_v2").WaitAsync(Wait);
                await runner.Database.Transactions.CommitAsync(tx).WaitAsync(Wait);
            }
            finally
            {
                await runner.Database.Transactions.RollbackIfNotCompletedAsync(tx);
            }

            await cluster.WaitForSchemaConvergenceAsync(db, runner.Database.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                Assert.AreEqual(1, await IdAsync(node, db + "@v2", HintV2), $"node {node.Index}, edition v2");

            await ClusterStatements.AutocommitAsync(leader, db, $"ALTER DATABASE {db} ROLLBACK EDITION 'v2'", ddl: true).WaitAsync(Wait);
            await cluster.WaitForSchemaConvergenceAsync(db, leader.Database.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Assert.AreEqual(1, await IdAsync(node, db, HintNew), $"node {node.Index} after the rollback");
                await RequireUnknownKeyAsync(node, db, HintV2, "prices_v2");
            }
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    private static async Task<long> IdAsync(InProcessSchemaCluster.Node node, string name, string sql) =>
        (await ClusterStatements.QueryAsync(node, name, sql).WaitAsync(Wait)).Single()["id"].LongValue;

    private static async Task RequireUnknownKeyAsync(InProcessSchemaCluster.Node node, string name, string sql, string index)
    {
        try
        {
            await ClusterStatements.QueryAsync(node, name, sql).WaitAsync(Wait);
        }
        catch (CamusDBException e)
        {
            Assert.AreEqual(CamusDBErrorCodes.UnknownKey, e.Code, $"node {node.Index}, {name}: {e.Message}");
            StringAssert.Contains(index, e.Message);
            return;
        }

        Assert.Fail($"node {node.Index}, {name}: the hint on '{index}' must be refused");
    }
}
