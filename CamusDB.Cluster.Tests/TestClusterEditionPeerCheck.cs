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
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// The build check of <c>BEGIN EDITION</c> on a cluster of three nodes. The statement asks every other node of the
/// roster which schema operations its build knows. It refuses with <see cref="CamusDBErrorCodes.NodeBuildTooOld"/>
/// when a node does not know the edition operations, and also when a node does not answer, because that node can run
/// any build. It asks again at the <c>COMMIT</c> of the block, before the block publishes. A node that the check
/// missed would stop at the first edition entry and apply no later schema change of the database.
/// </summary>
[TestFixture]
public sealed class TestClusterEditionPeerCheck
{
    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger = sharedLoggerFactory.CreateLogger<ICamusDB>();

    private static readonly CamusDBOptions options = CamusDBOptions.Default with { TransactionalDdlEnabled = true };

    private const string OldBuildText = "does not know schema editions";

    private const string SilentText = "did not answer";

    [Test]
    public async Task BeginEdition_IsRefused_WhileANodeRunsAnOlderBuildOrDoesNotAnswer_AndRunsWhenEveryNodeKnowsEditions()
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 1, loggerFactory: sharedLoggerFactory, logger: logger, options: options, wireLeaderForwarder: true);

        try
        {
            string db = cluster.NextSchemaLogDatabaseName();
            await cluster.OpenDatabaseOnAllNodesAsync(db);

            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            await leader.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db, "CREATE TABLE orders (id INT64 PRIMARY KEY, total INT64)", null))
                .WaitAsync(TimeSpan.FromSeconds(60));
            long version = leader.Database!.SharedSchema.SchemaVersion;
            await cluster.WaitForSchemaConvergenceAsync(db, version, timeout: TimeSpan.FromSeconds(30));

            InProcessSchemaCluster.Node old = cluster.Nodes.First(n => n.Index != leader.Index);
            string oldEndpoint = old.Kahuna.Raft.GetLocalEndpoint();

            // A build that knows the schema operations up to the changes for PUBLIC, and not the edition operations.
            cluster.ReportSchemaOps(old.Index, SchemaOpsProbeAnswer.Knows((int)SchemaOp.SetProcedurePublicExecute));
            AssertBuildTooOld(await RefusedAsync(() => BlockAsync(leader, db)), oldEndpoint, OldBuildText, "a build before editions");

            // A build before the probe endpoint answers 404.
            cluster.ReportSchemaOps(old.Index, SchemaOpsProbeAnswer.OldBuild);
            AssertBuildTooOld(await RefusedAsync(() => BlockAsync(leader, db)), oldEndpoint, OldBuildText, "a build before the probe");

            // A node that does not answer can run any build.
            cluster.ReportSchemaOps(old.Index, null);
            cluster.SetSchemaCallsReachable(old.Index, reachable: false);
            try
            {
                AssertBuildTooOld(await RefusedAsync(() => BlockAsync(leader, db)), oldEndpoint, SilentText, "a node that does not answer");
            }
            finally
            {
                cluster.SetSchemaCallsReachable(old.Index, reachable: true);
            }

            AssertNoEdition(cluster, version, "after the refusals of the statement");

            // The node changes to an older build while the block is open: the COMMIT refuses, and nothing publishes.
            KvTransaction tx = await ClusterStatements.BeginSessionAsync(leader);
            try
            {
                await ClusterStatements.Ddl(leader, tx, db, "BEGIN EDITION 'v1'");
                await ClusterStatements.Ddl(leader, tx, db, "ALTER TABLE orders RENAME COLUMN total TO amount");

                cluster.ReportSchemaOps(old.Index, SchemaOpsProbeAnswer.OldBuild);

                CamusDBException atCommit = await RefusedAsync(() => leader.Database.Transactions.CommitAsync(tx).WaitAsync(TimeSpan.FromSeconds(60)));
                AssertBuildTooOld(atCommit, oldEndpoint, OldBuildText, "the COMMIT of the block");
            }
            finally
            {
                await leader.Database.Transactions.RollbackIfNotCompletedAsync(tx);
            }

            AssertNoEdition(cluster, version, "after the refusal at the COMMIT");

            // Every node answers as this build: the block publishes, and every node has the edition.
            cluster.ReportSchemaOps(old.Index, null);
            await BlockAsync(leader, db, "ALTER TABLE orders RENAME COLUMN total TO amount");

            long published = leader.Database.SharedSchema.SchemaVersion;
            Assert.Greater(published, version, "the block published");
            await cluster.WaitForSchemaConvergenceAsync(db, published, timeout: TimeSpan.FromSeconds(30));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                Assert.AreEqual(EditionState.Active, node.Database!.SharedSchema.Editions?.Find("v1")?.State, $"node {node.Index}");
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    /// <summary>Runs <c>BEGIN EDITION 'v1'</c> and <paramref name="statements"/> in one transaction, and commits it.</summary>
    private static async Task BlockAsync(InProcessSchemaCluster.Node node, string db, params string[] statements)
    {
        KvTransaction tx = await ClusterStatements.BeginSessionAsync(node);
        try
        {
            await ClusterStatements.Ddl(node, tx, db, "BEGIN EDITION 'v1'").WaitAsync(TimeSpan.FromSeconds(60));

            foreach (string sql in statements)
                await ClusterStatements.Ddl(node, tx, db, sql).WaitAsync(TimeSpan.FromSeconds(60));

            await node.Database!.Transactions.CommitAsync(tx).WaitAsync(TimeSpan.FromSeconds(60));
        }
        finally
        {
            await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<CamusDBException> RefusedAsync(Func<Task> action)
    {
        try
        {
            await action();
        }
        catch (CamusDBException e)
        {
            return e;
        }

        Assert.Fail("the statement was not refused");
        return null!;
    }

    private static void AssertBuildTooOld(CamusDBException refused, string endpoint, string text, string because)
    {
        Assert.AreEqual(CamusDBErrorCodes.NodeBuildTooOld, refused.Code, $"{because}: {refused.Message}");
        StringAssert.Contains(endpoint, refused.Message, because);
        StringAssert.Contains(text, refused.Message, because);
    }

    private static void AssertNoEdition(InProcessSchemaCluster cluster, long version, string because)
    {
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            SchemaEditions? editions = node.Database!.SharedSchema.Editions;
            Assert.IsNull(editions?.Migration, $"node {node.Index}, {because}: no migration is live");
            Assert.IsNull(editions?.Find("v1"), $"node {node.Index}, {because}: no edition was created");
            Assert.IsNull(node.Database.Schema.PendingChangeSet, $"node {node.Index}, {because}: no change set was announced");
            Assert.AreEqual(version, node.Database.SharedSchema.SchemaVersion, $"node {node.Index}, {because}");
        }
    }
}
