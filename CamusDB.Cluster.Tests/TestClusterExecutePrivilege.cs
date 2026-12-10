/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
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
}
