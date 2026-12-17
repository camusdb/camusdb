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

namespace CamusDB.Tests.Cluster;

/// <summary>
/// <c>SHOW CLUSTER MEMBERS</c> on real clusters. The roster is a committed record, so every node must
/// give the same rows in the same order.
///
/// <para>The two ways to form a cluster give different node ids. A joining node reports its id. The
/// founding members of a cluster that starts with several nodes are known by endpoint only, except the
/// one that writes the roster, and their ids must be NULL and not 0.</para>
/// </summary>
[TestFixture]
public sealed class TestClusterShowClusterMembers
{
    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static Task<InProcessSchemaCluster> StartAsync(int nodeCount) => InProcessSchemaCluster.StartAsync(
        nodeCount: nodeCount, partitions: 1, loggerFactory: sharedLoggerFactory, logger: sharedLoggerFactory.CreateLogger<ICamusDB>());

    private static string Endpoint(InProcessSchemaCluster.Node node) => node.Kahuna.Raft.GetLocalEndpoint();

    /// <summary>One text line for each row, in result order: <c>node_id endpoint role</c>.</summary>
    private static async Task<string[]> MembersAsync(InProcessSchemaCluster.Node node)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: null!, database: "", sql: "SHOW CLUSTER MEMBERS", parameters: null));

        List<string> lines = [];
        await foreach (QueryResultRow row in cursor)
        {
            string id = row.Row["node_id"].Type == ColumnType.Null ? "NULL" : row.Row["node_id"].LongValue.ToString();
            lines.Add($"{id} {row.Row["endpoint"].StrValue} {row.Row["role"].StrValue}");
        }

        return [.. lines];
    }

    /// <summary>A node applies a roster change a moment after its commit, so each node is polled.</summary>
    private static async Task WaitForMembersAsync(InProcessSchemaCluster.Node node, Func<string[], bool> expected, string what)
    {
        long deadline = Environment.TickCount64 + 60_000;

        while (true)
        {
            string[] members = await MembersAsync(node);
            if (expected(members))
                return;

            if (Environment.TickCount64 >= deadline)
                Assert.Fail($"node {node.Index}: expected {what}, got [{string.Join("; ", members)}]");

            await Task.Delay(100);
        }
    }

    [Test]
    public async Task EveryNodeListsAJoinedMemberWithItsId_AndAStoppedNodeKeepsItsRow()
    {
        InProcessSchemaCluster cluster = await StartAsync(nodeCount: 1);

        try
        {
            InProcessSchemaCluster.Node first = cluster.Nodes[0];
            string[] alone = [$"1 {Endpoint(first)} voter"];
            await WaitForMembersAsync(first, members => members.SequenceEqual(alone), string.Join("; ", alone));

            InProcessSchemaCluster.Node second = await cluster.JoinNodeAsync();
            InProcessSchemaCluster.Node third = await cluster.JoinNodeAsync();

            string[] all = [$"1 {Endpoint(first)} voter", $"2 {Endpoint(second)} voter", $"3 {Endpoint(third)} voter"];

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                await WaitForMembersAsync(node, members => members.SequenceEqual(all), string.Join("; ", all));

            // The roster is membership, not liveness: a node that stops does not leave the list at once.
            await cluster.KillNodeAsync(2);

            foreach (InProcessSchemaCluster.Node node in cluster.LiveNodes)
                Assert.That(await MembersAsync(node), Is.EqualTo(all), $"node {node.Index} after the third node stopped");
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    [Test]
    public async Task FoundingMembersOfUnknownIdHaveANullId()
    {
        InProcessSchemaCluster cluster = await StartAsync(nodeCount: 3);

        try
        {
            string[] endpoints = [.. cluster.Nodes.Select(Endpoint).Order(StringComparer.Ordinal)];

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                await WaitForMembersAsync(node,
                    members => members.Select(m => m.Split(' ')[1]).Order(StringComparer.Ordinal).SequenceEqual(endpoints),
                    "the three founding members");
            }

            string[] roster = await MembersAsync(cluster.Nodes[0]);

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                Assert.That(await MembersAsync(node), Is.EqualTo(roster), $"node {node.Index} gives the same rows in the same order");

            Assert.That(roster.Count(m => m.StartsWith("NULL ", StringComparison.Ordinal)), Is.EqualTo(2),
                "the node that wrote the roster knew only its own id: " + string.Join("; ", roster));

            foreach (string member in roster)
                Assert.That(member, Does.EndWith(" voter"));
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }
}
