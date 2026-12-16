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
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// The build check of the statements on an inline procedure, on a cluster of three nodes. A node of a build without
/// inline procedures stops at their schema changes and applies no later schema change of the database, so
/// <c>CREATE</c>, <c>CREATE OR REPLACE</c>, <c>DROP</c> and <c>ALTER PROCEDURE … OWNER TO</c> are refused with
/// <see cref="CamusDBErrorCodes.NodeBuildTooOld"/> while such a node answers, as a statement and at the
/// <c>COMMIT</c> of a transaction. With every node on this build, the four statements return only when every live
/// node applied the change.
/// </summary>
[TestFixture]
public sealed class TestClusterProcedurePeerCheck
{
    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger = sharedLoggerFactory.CreateLogger<ICamusDB>();

    private static readonly CamusDBOptions options = CamusDBOptions.Default with
    {
        InlineFunctionsEnabled = true,
        InlineProceduresEnabled = true,
        AuthenticationEnabled = true,
        AccessTokenServerKey = "test-key-padded-to-meet-the-32-byte-secret-floor",
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-pw",
        PasswordHashIterations = 1000,
    };

    private const string Create = "CREATE PROCEDURE fresh() LANGUAGE csharp AS $$ return; $$";

    private const string CreateOrReplaceNew = "CREATE OR REPLACE PROCEDURE fresh() LANGUAGE csharp AS $$ return; $$";

    private const string Replace = "CREATE OR REPLACE PROCEDURE kept(n INT64) LANGUAGE csharp AS $$ return; $$";

    private const string Drop = "DROP PROCEDURE kept";

    private const string DropIfExists = "DROP PROCEDURE IF EXISTS kept";

    private const string ChangeOwner = "ALTER PROCEDURE kept OWNER TO app";

    /// <summary>Each statement proposes one change of an inline procedure, when <c>kept</c> exists and <c>fresh</c> does not.</summary>
    private static readonly string[] changes = [Create, CreateOrReplaceNew, Replace, Drop, DropIfExists, ChangeOwner];

    private static async Task<Principal> LoginAsync(InProcessSchemaCluster.Node node, string user, string password) =>
        await node.Executor.ResolvePrincipalAsync((await node.Executor.LoginAsync(user, password)).Token);

    private static Task DdlAsync(InProcessSchemaCluster.Node node, KvTransaction? tx, string db, string sql, Principal principal) =>
        node.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx!, db, sql, null, principal)).WaitAsync(TimeSpan.FromSeconds(60));

    /// <summary>
    /// A cluster with authentication on, a user <c>app</c> that may create procedures, and a procedure <c>kept</c> that
    /// <c>root</c> owns, applied on every node.
    /// </summary>
    private static async Task<(InProcessSchemaCluster Cluster, string Db, Principal Root)> StartAsync()
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 1, loggerFactory: sharedLoggerFactory, logger: logger, options: options, wireLeaderForwarder: true);

        try
        {
            string db = cluster.NextSchemaLogDatabaseName();
            await cluster.OpenDatabaseOnAllNodesAsync(db);

            InProcessSchemaCluster.Node first = cluster.Nodes[0];
            await first.Executor.EnsureBootstrapSuperuserAsync("root", "root-pw");
            Principal root = await LoginAsync(first, "root", "root-pw");
            await DdlAsync(first, null, db, "CREATE USER app IDENTIFIED BY 'pw'", root);
            await DdlAsync(first, null, db, $"GRANT SELECT, CREATE ON {db}.* TO app", root);

            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            await DdlAsync(leader, null, db, "CREATE PROCEDURE kept(n INT64) LANGUAGE csharp AS $$ if (n < 0) return; $$", root);
            await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

            return (cluster, db, root);
        }
        catch
        {
            await cluster.DisposeAsync();
            throw;
        }
    }

    private static void AssertBuildTooOld(Func<Task> action, string endpoint, string because)
    {
        CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () => await action(), because)!;
        Assert.AreEqual(CamusDBErrorCodes.NodeBuildTooOld, refused.Code, $"{because}: {refused.Message}");
        StringAssert.Contains(endpoint, refused.Message, because);
    }

    private static void AssertNothingProposed(InProcessSchemaCluster cluster, long version, string because)
    {
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Schema schema = node.Database!.Schema;
            Assert.AreEqual(version, schema.SchemaVersion, $"{because}, node {node.Index}: nothing was proposed");
            Assert.IsNull(schema.PendingChangeSet, $"{because}, node {node.Index}: no change set was announced");
            CollectionAssert.AreEquivalent(new[] { "kept" }, schema.Procedures.Keys, $"{because}, node {node.Index}");
            Assert.AreEqual("root", schema.Procedures["kept"].Owner, $"{because}, node {node.Index}");
            Assert.AreEqual(0, schema.Procedures["kept"].Generation, $"{because}, node {node.Index}");
        }
    }

    /// <summary>
    /// Outside a transaction, and as the first statement of one, each statement is refused before it proposes
    /// anything and before it takes the DDL lock. A statement that proposes nothing gives its own answer, and a caller
    /// without the right to change the procedure gets the privilege error, which names no node. A node that does not
    /// answer is skipped.
    /// </summary>
    [Test]
    public async Task EachStatement_IsRefusedWhileANodeRunsAnOlderBuild_AndNothingIsProposed()
    {
        (InProcessSchemaCluster cluster, string db, Principal root) = await StartAsync();

        try
        {
            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node old = cluster.Nodes.First(n => n.Index != leader.Index);
            InProcessSchemaCluster.Node other = cluster.Nodes.First(n => n.Index != leader.Index && n.Index != old.Index);
            string oldEndpoint = old.Kahuna.Raft.GetLocalEndpoint();
            long version = leader.Database!.Schema.SchemaVersion;

            // A build before the probe endpoint answers 404; the other build answers, and knows no procedure op.
            foreach (SchemaOpsProbeAnswer answer in new[] { SchemaOpsProbeAnswer.OldBuild, SchemaOpsProbeAnswer.Knows((int)SchemaOp.AbortChangeSet) })
            {
                cluster.ReportSchemaOps(old.Index, answer);

                foreach (string sql in changes)
                    AssertBuildTooOld(() => DdlAsync(leader, null, db, sql, root), oldEndpoint, $"{answer.Outcome}: {sql}");
            }

            // In a transaction, also on a node that does not lead the schema log.
            foreach (string sql in changes)
            {
                KvTransaction tx = await ClusterStatements.BeginSessionAsync(other);
                try
                {
                    AssertBuildTooOld(() => DdlAsync(other, tx, db, sql, root), oldEndpoint, $"in a transaction: {sql}");
                    Assert.IsNull(tx.SchemaChanges, $"{sql}: refused before the transaction took the DDL lock");
                }
                finally
                {
                    await other.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
                }
            }

            // Statements that propose nothing.
            await DdlAsync(leader, null, db, "DROP PROCEDURE IF EXISTS missing", root);

            foreach (string sql in new[] { "DROP PROCEDURE missing", "ALTER PROCEDURE missing OWNER TO app" })
            {
                CamusDBException missing = Assert.CatchAsync<CamusDBException>(() => DdlAsync(leader, null, db, sql, root), sql)!;
                Assert.AreEqual(CamusDBErrorCodes.ProcedureNotFound, missing.Code, $"{sql}: {missing.Message}");
            }

            // A user who does not own the procedure.
            Principal app = await LoginAsync(leader, "app", "pw");

            foreach (string sql in new[] { Replace, Drop, ChangeOwner })
            {
                CamusDBException denied = Assert.CatchAsync<CamusDBException>(() => DdlAsync(leader, null, db, sql, app), sql)!;
                Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, denied.Code, $"{sql}: {denied.Message}");
                StringAssert.DoesNotContain(oldEndpoint, denied.Message, sql);
            }

            AssertNothingProposed(cluster, version, "after the refusals");

            // A node that does not answer is skipped. This one runs this build, so it applies the change.
            cluster.SetSchemaCallsReachable(old.Index, reachable: false);
            try
            {
                await DdlAsync(leader, null, db, Create, root);
            }
            finally
            {
                cluster.SetSchemaCallsReachable(old.Index, reachable: true);
            }

            // Every node answers as this build.
            cluster.ReportSchemaOps(old.Index, null);
            await DdlAsync(leader, null, db, Replace, root);
            await DdlAsync(leader, null, db, ChangeOwner, root);

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Schema schema = node.Database!.Schema;
                Assert.IsTrue(schema.Procedures.ContainsKey("fresh"), $"node {node.Index}");
                Assert.AreEqual(1, schema.Procedures["kept"].Generation, $"node {node.Index}");
                Assert.AreEqual("app", schema.Procedures["kept"].Owner, $"node {node.Index}");
            }

            await DdlAsync(leader, null, db, Drop, root);

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                Assert.IsFalse(node.Database!.Schema.Procedures.ContainsKey("kept"), $"node {node.Index}");
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    /// <summary>
    /// The changes of a transaction reach the schema log at its <c>COMMIT</c>. When a node answers as an older build by
    /// then, the <c>COMMIT</c> is refused for each of the four changes, although the statement passed, and nothing is
    /// announced. With every node on this build, the same transaction commits.
    /// </summary>
    [Test]
    public async Task EachChangeInATransaction_IsRefusedAtCommit_WhenANodeRunsAnOlderBuildByThen()
    {
        (InProcessSchemaCluster cluster, string db, Principal root) = await StartAsync();

        try
        {
            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node old = cluster.Nodes.First(n => n.Index != leader.Index);
            string oldEndpoint = old.Kahuna.Raft.GetLocalEndpoint();
            long version = leader.Database!.Schema.SchemaVersion;

            foreach (string sql in changes)
            {
                KvTransaction tx = await ClusterStatements.BeginSessionAsync(leader);
                try
                {
                    await DdlAsync(leader, tx, db, sql, root);
                    Assert.IsNotNull(tx.SchemaChanges, $"{sql}: the statement joined the transaction");

                    cluster.ReportSchemaOps(old.Index, SchemaOpsProbeAnswer.OldBuild);

                    AssertBuildTooOld(
                        () => leader.Database.Transactions.CommitAsync(tx).WaitAsync(TimeSpan.FromSeconds(60)), oldEndpoint, $"the COMMIT of: {sql}");
                }
                finally
                {
                    await leader.Database.Transactions.RollbackIfNotCompletedAsync(tx);
                    cluster.ReportSchemaOps(old.Index, null);
                }

                AssertNothingProposed(cluster, version, sql);
            }

            KvTransaction again = await ClusterStatements.BeginSessionAsync(leader);
            try
            {
                await DdlAsync(leader, again, db, Create, root);
                await DdlAsync(leader, again, db, Drop, root);
                await leader.Database.Transactions.CommitAsync(again).WaitAsync(TimeSpan.FromSeconds(60));
            }
            finally
            {
                await leader.Database.Transactions.RollbackIfNotCompletedAsync(again);
            }

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                CollectionAssert.AreEquivalent(new[] { "fresh" }, node.Database!.Schema.Procedures.Keys, $"node {node.Index}");
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    /// <summary>
    /// Each statement returns only after every live node applied it, also after the time that a schema change waits for
    /// a slow node. A <c>CALL</c> that reads no table meets no table fence, so a node that did not apply the change
    /// would run the old body, or run its SQL with the rights of the former owner.
    /// </summary>
    [Test]
    public async Task EachStatement_ReturnsOnlyWhenEveryLiveNodeAppliedIt()
    {
        (InProcessSchemaCluster cluster, string db, Principal root) = await StartAsync();

        try
        {
            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node slow = cluster.Nodes.First(n => n.Index != leader.Index);

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                node.Kahuna.SchemaAckQuorumBackstopDelay = TimeSpan.FromMilliseconds(200);

            foreach (string sql in new[] { Create, Replace, ChangeOwner, Drop })
            {
                long before = slow.Database!.Schema.SchemaVersion;
                Func<Task> release = await HoldSchemaApplyAsync(slow);
                Task statement = Task.Run(() => DdlAsync(leader, null, db, sql, root));

                try
                {
                    await Task.Delay(1_500);

                    Assert.AreEqual(before, slow.Database.Schema.SchemaVersion, $"{sql}: the slow node did not apply the change");
                    Assert.IsFalse(statement.IsCompleted, $"{sql}: returned while a live node uses the old record");
                }
                finally
                {
                    await release();
                }

                await statement.WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Greater(slow.Database.Schema.SchemaVersion, before, $"{sql}: the slow node, at once");
            }
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    /// <summary>Holds the schema lock of <paramref name="node"/>, so that the node applies no schema entry until the release.</summary>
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
}
