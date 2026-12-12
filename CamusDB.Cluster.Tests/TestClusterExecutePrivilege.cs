/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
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
/// <c>GRANT</c> and <c>REVOKE EXECUTE</c> in cluster mode. Both forms run on any node and hold on every node: a
/// change for <c>PUBLIC</c> is a schema change that a follower sends to the schema leader, and a grant to a
/// user is a record that every node reads from the authentication catalog. A reopen of the database keeps both.
/// </summary>
[TestFixture]
public sealed class TestClusterExecutePrivilege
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

    private static async Task<Principal> LoginAsync(InProcessSchemaCluster.Node node, string user, string password = "pw") =>
        await node.Executor.ResolvePrincipalAsync((await node.Executor.LoginAsync(user, password)).Token);

    private static async Task DdlAsync(InProcessSchemaCluster.Node node, string db, string sql, Principal principal)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();

        try
        {
            await node.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null, principal)).WaitAsync(TimeSpan.FromSeconds(60));
            await node.Database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task CallAsync(InProcessSchemaCluster.Node node, string db, string sql, Principal principal)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();

        try
        {
            await node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null, principal));
            await node.Database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<QueryResultRow>> QueryAsync(InProcessSchemaCluster.Node node, string db, string sql, Principal principal)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null, principal));
            List<QueryResultRow> rows = await cursor.ToListAsync();
            await node.Database.Transactions.CommitAsync(tx);
            return rows;
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static void AssertRefused(Func<Task> action, string because)
    {
        CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () => await action(), because)!;
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, refused.Code, $"{because}: {refused.Message}");
        StringAssert.Contains("EXECUTE", refused.Message, because);
    }

    /// <summary>
    /// A <c>REVOKE … FROM PUBLIC</c> returns only after every live node applied it, also after the time that a
    /// schema change waits for a slow node. A call that reads no table meets no table fence, so a node that
    /// did not apply the change would let the user call the function.
    /// </summary>
    [Test]
    public async Task ARevokeFromPublic_ReturnsOnlyWhenEveryLiveNodeAppliedIt()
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
            await DdlAsync(first, db, "CREATE USER app IDENTIFIED BY 'pw'", root);
            await DdlAsync(first, db, $"GRANT SELECT ON {db}.* TO app", root);

            long version = 0;
            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            await cluster.RunOnSchemaLeaderAsync(db, async schemaLeader =>
            {
                await DdlAsync(schemaLeader, db, "CREATE FUNCTION twice(x INT64) RETURNS INT64 LANGUAGE csharp AS $$ return x * 2; $$", root);
                version = schemaLeader.Database!.Schema.SchemaVersion;
                leader = schemaLeader;
            });
            await cluster.WaitForSchemaConvergenceAsync(db, version, timeout: TimeSpan.FromSeconds(30));

            InProcessSchemaCluster.Node slow = cluster.Nodes.First(n => n.Index != leader.Index);
            Principal appOnSlow = await LoginAsync(slow, "app");
            Assert.AreEqual(1, (await QueryAsync(slow, db, "SELECT twice(2)", appOnSlow)).Count);

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                node.Kahuna.SchemaAckQuorumBackstopDelay = TimeSpan.FromMilliseconds(200);

            Func<Task> release = await HoldSchemaApplyAsync(slow);
            Task revoke = Task.Run(() => DdlAsync(leader, db, "REVOKE EXECUTE ON FUNCTION twice FROM PUBLIC", root));

            try
            {
                await Task.Delay(1_500);

                // Null is the default of a function: every user may call it.
                Assert.AreNotEqual(false, slow.Database!.Schema.Functions["twice"].PublicExecute, "the slow node did not apply the revoke");
                Assert.IsFalse(revoke.IsCompleted, "a REVOKE that returned would leave a node that lets every user call the function");
            }
            finally
            {
                await release();
            }

            await revoke.WaitAsync(TimeSpan.FromSeconds(30));
            AssertRefused(() => QueryAsync(slow, db, "SELECT twice(2)", appOnSlow), "the slow node, at once");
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

    [Test]
    public async Task GrantsForPublicAndForAUser_FromAnyNode_HoldOnEveryNode_AndAfterAReopen()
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

            await DdlAsync(first, db, "CREATE USER app IDENTIFIED BY 'pw'", root);
            await DdlAsync(first, db, $"GRANT SELECT ON {db}.* TO app", root);

            long version = 0;
            await cluster.RunOnSchemaLeaderAsync(db, async schemaLeader =>
            {
                await DdlAsync(schemaLeader, db, "CREATE FUNCTION twice(x INT64) RETURNS INT64 LANGUAGE csharp AS $$ return x * 2; $$", root);
                await DdlAsync(schemaLeader, db, "CREATE PROCEDURE check_it(n INT64) LANGUAGE csharp AS $$ if (n < 0) throw new ArgumentException(\"negative\"); $$", root);
                version = schemaLeader.Database!.Schema.SchemaVersion;
            });

            await cluster.WaitForSchemaConvergenceAsync(db, version, timeout: TimeSpan.FromSeconds(30));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Principal app = await LoginAsync(node, "app");
                Assert.AreEqual(1, (await QueryAsync(node, db, "SELECT twice(2)", app)).Count, $"node {node.Index}: open by default");
                AssertRefused(() => CallAsync(node, db, "CALL check_it(1)", app), $"node {node.Index}: closed by default");
            }

            // A node that does not lead the schema log changes what PUBLIC may do.
            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node follower = cluster.Nodes.First(n => n.Index != leader.Index);
            await DdlAsync(follower, db, "REVOKE EXECUTE ON FUNCTION twice FROM PUBLIC", root);
            await DdlAsync(follower, db, "GRANT EXECUTE ON PROCEDURE check_it TO PUBLIC", root);
            await cluster.WaitForSchemaConvergenceAsync(db, version + 2, timeout: TimeSpan.FromSeconds(30));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Principal app = await LoginAsync(node, "app");
                AssertRefused(() => QueryAsync(node, db, "SELECT twice(2)", app), $"node {node.Index}");
                await CallAsync(node, db, "CALL check_it(1)", app);
            }

            // A grant to a user from one node lets the user in on every node.
            await DdlAsync(follower, db, "GRANT EXECUTE ON FUNCTION twice TO app", root);

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Principal app = await LoginAsync(node, "app");
                Assert.AreEqual(4, (await QueryAsync(node, db, "SELECT twice(2) AS x", app)).Single().Row["x"].LongValue, $"node {node.Index}");

                string?[] objects = [.. (await QueryAsync(node, db, "SHOW GRANTS FOR app", root)).Select(r => r.Row["object"].StrValue)];
                CollectionAssert.Contains(objects, $"FUNCTION {db}.twice", $"node {node.Index}");
            }

            await DdlAsync(leader, db, "REVOKE EXECUTE ON FUNCTION twice FROM app", root);

            // A reopen reads the state back from the checkpoint.
            await cluster.ReopenDatabaseAsync(follower.Index, db);

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Assert.AreEqual(false, node.Database!.Schema.Functions["twice"].PublicExecute, $"node {node.Index}");
                Assert.AreEqual(true, node.Database.Schema.Procedures["check_it"].PublicExecute, $"node {node.Index}");

                Principal app = await LoginAsync(node, "app");
                AssertRefused(() => QueryAsync(node, db, "SELECT twice(2)", app), $"node {node.Index}");
                await CallAsync(node, db, "CALL check_it(1)", app);
            }
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    private static Task AutocommitDdlAsync(InProcessSchemaCluster.Node node, string db, string sql, Principal principal) =>
        node.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db, sql, null, principal)).WaitAsync(TimeSpan.FromSeconds(60));

    /// <summary>
    /// A cluster with authentication on, a user <c>app</c> that may read the database, a function <c>twice</c> (open to
    /// <c>PUBLIC</c> by default) and a procedure <c>check_it</c> (closed by default), applied on every node.
    /// <paramref name="beforeOpen"/> runs on the nodes before the database opens.
    /// </summary>
    private static async Task<(InProcessSchemaCluster Cluster, string Db, Principal Root)> StartWithRoutinesAsync(
        Action<InProcessSchemaCluster.Node>? beforeOpen = null)
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 1, loggerFactory: sharedLoggerFactory, logger: logger, options: options, wireLeaderForwarder: true);

        try
        {
            if (beforeOpen is not null)
            {
                foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                    beforeOpen(node);
            }

            string db = cluster.NextSchemaLogDatabaseName();
            await cluster.OpenDatabaseOnAllNodesAsync(db);

            InProcessSchemaCluster.Node first = cluster.Nodes[0];
            await first.Executor.EnsureBootstrapSuperuserAsync("root", "root-pw");
            Principal root = await LoginAsync(first, "root", "root-pw");
            await DdlAsync(first, db, "CREATE USER app IDENTIFIED BY 'pw'", root);
            await DdlAsync(first, db, $"GRANT SELECT ON {db}.* TO app", root);

            long version = 0;
            await cluster.RunOnSchemaLeaderAsync(db, async schemaLeader =>
            {
                await DdlAsync(schemaLeader, db, "CREATE FUNCTION twice(x INT64) RETURNS INT64 LANGUAGE csharp AS $$ return x * 2; $$", root);
                await DdlAsync(schemaLeader, db, "CREATE PROCEDURE check_it(n INT64) LANGUAGE csharp AS $$ if (n < 0) throw new ArgumentException(\"negative\"); $$", root);
                version = schemaLeader.Database!.Schema.SchemaVersion;
            });
            await cluster.WaitForSchemaConvergenceAsync(db, version, timeout: TimeSpan.FromSeconds(30));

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

    /// <summary>
    /// While a node answers as a build that cannot apply a change for <c>PUBLIC</c>, <c>GRANT</c> and
    /// <c>REVOKE EXECUTE</c> for <c>PUBLIC</c> are refused on every node and in every form, with the node's name, and
    /// nothing is proposed. Such a node would stop at the change and apply no later schema change of the database.
    /// A grant to a user is a record of the authentication catalog and is not refused. A node that does not answer is
    /// skipped. Once the node answers as this build, the statement runs.
    /// </summary>
    [Test]
    public async Task GrantAndRevokeForPublic_AreRefusedWhileANodeRunsAnOlderBuild_AndNothingIsProposed()
    {
        (InProcessSchemaCluster cluster, string db, Principal root) = await StartWithRoutinesAsync();

        try
        {
            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node[] followers = [.. cluster.Nodes.Where(n => n.Index != leader.Index)];
            InProcessSchemaCluster.Node old = followers[0];
            InProcessSchemaCluster.Node other = followers[1];
            string oldEndpoint = old.Kahuna.Raft.GetLocalEndpoint();
            long version = leader.Database!.Schema.SchemaVersion;

            // A build before the probe endpoint answers 404.
            cluster.ReportSchemaOps(old.Index, SchemaOpsProbeAnswer.OldBuild);

            AssertBuildTooOld(() => AutocommitDdlAsync(leader, db, "REVOKE EXECUTE ON FUNCTION twice FROM PUBLIC", root), oldEndpoint,
                "a REVOKE on the schema leader");
            AssertBuildTooOld(() => AutocommitDdlAsync(other, db, "GRANT EXECUTE ON PROCEDURE check_it TO PUBLIC", root), oldEndpoint,
                "a GRANT on a follower, which sends the change to the schema leader");
            KvTransaction session = await ClusterStatements.BeginSessionAsync(other);
            try
            {
                AssertBuildTooOld(() => other.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(session, db, "REVOKE EXECUTE ON FUNCTION twice FROM PUBLIC", null, root)),
                    oldEndpoint, "a REVOKE in an explicit transaction");
            }
            finally
            {
                await other.Database!.Transactions.RollbackIfNotCompletedAsync(session);
            }

            // A build that knows the schema changes up to the inline procedures, and not the changes for PUBLIC.
            cluster.ReportSchemaOps(old.Index, SchemaOpsProbeAnswer.Knows((int)SchemaOp.SetProcedureOwner));

            AssertBuildTooOld(() => AutocommitDdlAsync(leader, db, "GRANT EXECUTE ON PROCEDURE check_it TO PUBLIC", root), oldEndpoint,
                "a GRANT while the node knows fewer schema changes");

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Assert.AreEqual(version, node.Database!.Schema.SchemaVersion, $"node {node.Index}: nothing was proposed");
                Assert.AreNotEqual(false, node.Database.Schema.Functions["twice"].PublicExecute, $"node {node.Index}");
                Assert.AreNotEqual(true, node.Database.Schema.Procedures["check_it"].PublicExecute, $"node {node.Index}");
            }

            // A grant to a user is not a schema change.
            await DdlAsync(other, db, "GRANT EXECUTE ON FUNCTION twice TO app", root);

            // A node that does not answer is skipped. This one runs this build, so it applies the change.
            cluster.SetSchemaCallsReachable(old.Index, reachable: false);
            try
            {
                await AutocommitDdlAsync(leader, db, "REVOKE EXECUTE ON FUNCTION twice FROM PUBLIC", root);
            }
            finally
            {
                cluster.SetSchemaCallsReachable(old.Index, reachable: true);
            }

            // The node answers as this build again.
            cluster.ReportSchemaOps(old.Index, null);
            await AutocommitDdlAsync(other, db, "GRANT EXECUTE ON PROCEDURE check_it TO PUBLIC", root);
            await cluster.WaitForSchemaConvergenceAsync(db, version + 2, timeout: TimeSpan.FromSeconds(30));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Assert.AreEqual(false, node.Database!.Schema.Functions["twice"].PublicExecute, $"node {node.Index}");
                Assert.AreEqual(true, node.Database.Schema.Procedures["check_it"].PublicExecute, $"node {node.Index}");
            }
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    private static async Task CreateClosedFunctionAsync(InProcessSchemaCluster.Node node, KvTransaction tx, string db, Principal root)
    {
        await node.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            tx, db, "CREATE FUNCTION salary_band(amount INT64) RETURNS INT64 LANGUAGE csharp AS $$ return amount / 1000; $$", null, root));
        await node.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "REVOKE EXECUTE ON FUNCTION salary_band FROM PUBLIC", null, root));
    }

    /// <summary>
    /// In a transaction, the change for <c>PUBLIC</c> reaches the schema log at <c>COMMIT</c>. A node that answers as
    /// an older build by then refuses the commit, although the statement passed: nothing is announced, the function
    /// that the transaction created exists on no node, and the schema stays at its version.
    /// </summary>
    [Test]
    public async Task ATransactionWithARevokeFromPublic_IsRefusedAtCommit_WhenANodeRunsAnOlderBuildByThen()
    {
        (InProcessSchemaCluster cluster, string db, Principal root) = await StartWithRoutinesAsync();

        try
        {
            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node old = cluster.Nodes.First(n => n.Index != leader.Index);
            string oldEndpoint = old.Kahuna.Raft.GetLocalEndpoint();
            long version = leader.Database!.Schema.SchemaVersion;

            KvTransaction tx = await ClusterStatements.BeginSessionAsync(leader);
            try
            {
                await CreateClosedFunctionAsync(leader, tx, db, root);
                Assert.IsNotNull(tx.SchemaChanges, "the statements joined the transaction");
                Assert.IsFalse(leader.Database.Schema.Functions.ContainsKey("salary_band"), "nothing is shared before the COMMIT");

                // The node is replaced by an older build while the transaction is open.
                cluster.ReportSchemaOps(old.Index, SchemaOpsProbeAnswer.OldBuild);

                AssertBuildTooOld(() => leader.Database.Transactions.CommitAsync(tx).WaitAsync(TimeSpan.FromSeconds(60)), oldEndpoint, "the COMMIT");
            }
            finally
            {
                await leader.Database.Transactions.RollbackIfNotCompletedAsync(tx);
            }

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Assert.IsFalse(node.Database!.Schema.Functions.ContainsKey("salary_band"), $"node {node.Index}");
                Assert.IsNull(node.Database.Schema.PendingChangeSet, $"node {node.Index}: no change set was announced");
                Assert.AreEqual(version, node.Database.Schema.SchemaVersion, $"node {node.Index}");
            }

            // With every node on this build, the same transaction commits.
            cluster.ReportSchemaOps(old.Index, null);

            KvTransaction again = await ClusterStatements.BeginSessionAsync(leader);
            try
            {
                await CreateClosedFunctionAsync(leader, again, db, root);
                await leader.Database.Transactions.CommitAsync(again).WaitAsync(TimeSpan.FromSeconds(60));
            }
            finally
            {
                await leader.Database.Transactions.RollbackIfNotCompletedAsync(again);
            }

            Assert.AreEqual(false, leader.Database.Schema.Functions["salary_band"].PublicExecute);
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    /// <summary>
    /// A node that missed a <c>REVOKE … FROM PUBLIC</c>, and whose schema lease ran out, reloads the schema before it
    /// checks a call. Here the node is cut off from the schema log and from the schema probes and still reaches the
    /// data, so it can run statements. The schema leader goes on without it once its lease ran out. A call that reads
    /// no table, <c>SELECT f(1)</c> or <c>CALL p()</c>, binds no table, so it used to run there against the record from
    /// before the <c>REVOKE</c> for as long as the node missed the entry. It now takes the lease first, as a statement
    /// that binds a table does, and taking a lease that ran out reloads the schema.
    /// </summary>
    [Test]
    public async Task ANodeThatMissedARevokeFromPublic_ReloadsTheSchemaBeforeItChecksACall()
    {
        (InProcessSchemaCluster cluster, string db, Principal root) = await StartWithRoutinesAsync(
            node => node.Kahuna.SchemaAckLiveNodeLease = TimeSpan.FromSeconds(3));

        try
        {
            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node stale = cluster.Nodes.First(n => n.Index != leader.Index);
            await AutocommitDdlAsync(leader, db, "GRANT EXECUTE ON PROCEDURE check_it TO PUBLIC", root);
            await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

            // The node must lead no partition, so the others keep the schema log and the data going without it.
            string leaderEndpoint = leader.Kahuna.Raft.GetLocalEndpoint();
            foreach (Kommander.System.RaftPartitionRange range in leader.Kahuna.Raft.GetPartitionMap())
            {
                Stopwatch waited = Stopwatch.StartNew();
                while (await stale.Kahuna.Raft.AmILeaderQuick(range.PartitionId))
                {
                    Assert.Less(waited.Elapsed, TimeSpan.FromSeconds(30), $"partition {range.PartitionId} did not move");
                    await stale.Kahuna.Raft.TransferLeadershipAsync(range.PartitionId, leaderEndpoint);
                    await Task.Delay(200);
                }
            }

            Principal app = await LoginAsync(stale, "app");
            Assert.AreEqual(1, (await QueryAsync(stale, db, "SELECT twice(2)", app)).Count);
            await CallAsync(stale, db, "CALL check_it(1)", app);

            cluster.PauseDelivery(stale.Index);
            cluster.SetSchemaCallsReachable(stale.Index, reachable: false);
            try
            {
                // The node runs no statement meanwhile, so its lease runs out and the leader goes on without it.
                await AutocommitDdlAsync(leader, db, "REVOKE EXECUTE ON FUNCTION twice FROM PUBLIC", root);

                Assert.AreNotEqual(false, stale.Database!.Schema.Functions["twice"].PublicExecute, "the node missed the REVOKE");
                Assert.IsFalse(stale.Database.SchemaLease.IsValidNow, "the leader went on while the node still counted its lease as valid");
                AssertRefused(() => QueryAsync(stale, db, "SELECT twice(2)", app), "SELECT twice(2) on the node that missed the REVOKE");

                // The same for a procedure, through CALL.
                await AutocommitDdlAsync(leader, db, "REVOKE EXECUTE ON PROCEDURE check_it FROM PUBLIC", root);

                Assert.AreEqual(true, stale.Database.Schema.Procedures["check_it"].PublicExecute, "the node missed the REVOKE");
                Assert.IsFalse(stale.Database.SchemaLease.IsValidNow, "the leader went on while the node still counted its lease as valid");
                AssertRefused(() => CallAsync(stale, db, "CALL check_it(1)", app), "CALL check_it(1) on the node that missed the REVOKE");
            }
            finally
            {
                cluster.SetSchemaCallsReachable(stale.Index, reachable: true);
                cluster.ResumeDelivery(stale.Index);
            }
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }
}
