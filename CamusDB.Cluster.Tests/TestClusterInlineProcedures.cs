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
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// Inline C# procedures in cluster mode: <c>CREATE PROCEDURE</c> replicates the body through the schema log,
/// each node compiles it at its own first <c>CALL</c> and runs the calls it gets, a node with
/// <c>inline_procedures_enabled</c> off still runs it, a replace and a drop reach every node, and a reopen
/// reads the procedure back.
/// </summary>
[TestFixture]
public sealed class TestClusterInlineProcedures
{
    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger = sharedLoggerFactory.CreateLogger<ICamusDB>();

    private static string Note(string verb, string prefix) =>
        $"{verb} PROCEDURE note(id INT64, title STRING) LANGUAGE csharp AS $$ " +
        $"await Sql.Set(\"id\", id).Set(\"line\", \"{prefix}\" + twice(id) + title).ExecuteAsync(\"INSERT INTO log (id, line) VALUES (@id, @line)\"); $$";

    private static async Task DdlAsync(InProcessSchemaCluster.Node node, string db, string sql)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();

        try
        {
            await node.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null)).WaitAsync(TimeSpan.FromSeconds(60));
            await node.Database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task DdlOnLeaderAsync(InProcessSchemaCluster cluster, string db, string sql)
    {
        long version = 0;

        await cluster.RunOnSchemaLeaderAsync(db, async leader =>
        {
            await DdlAsync(leader, db, sql);
            version = leader.Database!.Schema.SchemaVersion;
        });

        await cluster.WaitForSchemaConvergenceAsync(db, version, timeout: TimeSpan.FromSeconds(30));
    }

    private static async Task CallAsync(InProcessSchemaCluster.Node node, string db, string sql)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();

        try
        {
            await node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));
            await node.Database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<QueryResultRow>> QueryAsync(InProcessSchemaCluster.Node node, string db, string sql)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));
            List<QueryResultRow> rows = await cursor.ToListAsync();
            await node.Database.Transactions.CommitAsync(tx);
            return rows;
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<string?> LineAsync(InProcessSchemaCluster.Node node, string db, int id) =>
        (await QueryAsync(node, db, $"SELECT line FROM log WHERE id = {id}")).Single().Row["line"].StrValue;

    private static async Task<string?> StateAsync(InProcessSchemaCluster.Node node, string db) =>
        (await QueryAsync(node, db, "SHOW PROCEDURES")).Single(r => r.Row["form"].Type != ColumnType.Null).Row["state"].StrValue;

    [Test]
    public async Task CreateCallReplaceAndDrop_OnEveryNode_EachNodeCompilesForItself_AndANodeWithTheSettingOffStillRunsIt()
    {
        // Node 2 does not accept CREATE PROCEDURE; nodes 0 and 1 do.
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 1, loggerFactory: sharedLoggerFactory, logger: logger,
            options: CamusDBOptions.Default with { InlineFunctionsEnabled = true, InlineProceduresEnabled = true },
            configureNodeOptions: (index, options) => index == 2 ? options with { InlineProceduresEnabled = false } : options);

        try
        {
            string db = cluster.NextSchemaLogDatabaseName();
            await cluster.OpenDatabaseOnAllNodesAsync(db);

            InProcessSchemaCluster.Node off = cluster.Nodes[2];

            if ((await cluster.WaitForSchemaLeaderNodeAsync(db)).Index == off.Index)
                await cluster.TransferSchemaLeadershipAsync(db, cluster.Nodes[0], timeout: TimeSpan.FromSeconds(30));

            await DdlOnLeaderAsync(cluster, db, "CREATE TABLE log (id INT64 PRIMARY KEY, line STRING)");
            await DdlOnLeaderAsync(cluster, db, "CREATE FUNCTION twice(x INT64) RETURNS INT64 LANGUAGE csharp AS $$ return x * 2; $$");
            await DdlOnLeaderAsync(cluster, db, Note("CREATE", "v1:"));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                InlineProcedureDefinition record = node.Database!.Schema.Procedures["note"];
                Assert.AreEqual(64, record.SourceSha256.Length, $"node {node.Index}");
                Assert.AreEqual("not compiled", await StateAsync(node, db), $"node {node.Index}: the log carried the source, and no call ran yet");
            }

            // Each node runs the calls it gets, with a unit it compiled itself, and its rows reach every node.
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                await CallAsync(node, db, $"CALL note({node.Index + 1}, 'n{node.Index}')");
                Assert.AreEqual("compiled", await StateAsync(node, db), $"node {node.Index}");
            }

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                for (int i = 0; i < 3; i++)
                    Assert.AreEqual($"v1:{2 * (i + 1)}n{i}", await LineAsync(node, db, i + 1), $"node {node.Index}");
            }

            // A replace takes effect at the next call on every node, and the function stays blocked.
            await DdlOnLeaderAsync(cluster, db, Note("CREATE OR REPLACE", "v2:"));

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Assert.AreEqual(1, node.Database!.Schema.Procedures["note"].Generation, $"node {node.Index}");
                await CallAsync(node, db, $"CALL note({node.Index + 10}, '')");
                Assert.AreEqual($"v2:{2 * (node.Index + 10)}", await LineAsync(cluster.Nodes[0], db, node.Index + 10), $"node {node.Index}");
            }

            CamusDBException blocked = Assert.CatchAsync<CamusDBException>(() => DdlOnLeaderAsync(cluster, db, "DROP FUNCTION twice"))!;
            Assert.AreEqual(CamusDBErrorCodes.FunctionHasDependents, blocked.Code, blocked.Message);

            // A node that is not the leader of the schema log refuses the DDL, as for a function.
            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node follower = cluster.Nodes.First(n => n.Index != leader.Index && n.Index != off.Index);
            CamusDBException function = Assert.CatchAsync<CamusDBException>(() => DdlAsync(follower, db, "DROP FUNCTION twice"))!;
            CamusDBException procedure = Assert.CatchAsync<CamusDBException>(() => DdlAsync(follower, db, "DROP PROCEDURE note"))!;
            Assert.AreEqual(function.Code, procedure.Code, procedure.Message);

            // A reopen reads the procedure back from the checkpoint.
            await cluster.ReopenDatabaseAsync(off.Index, db);
            await CallAsync(cluster.Nodes[off.Index], db, "CALL note(20, 'reopened')");
            Assert.AreEqual("v2:40reopened", await LineAsync(cluster.Nodes[0], db, 20));

            await DdlOnLeaderAsync(cluster, db, "DROP PROCEDURE note");

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                Assert.IsEmpty(node.Database!.Schema.Procedures, $"node {node.Index}");
                CamusDBException gone = Assert.CatchAsync<CamusDBException>(() => CallAsync(node, db, "CALL note(30, '')"))!;
                Assert.AreEqual(CamusDBErrorCodes.ProcedureNotFound, gone.Code, $"node {node.Index}");
            }

            await DdlOnLeaderAsync(cluster, db, "DROP FUNCTION twice");
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }
}
