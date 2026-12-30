/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Tests.Cluster;

using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The free-disk gate and an index build in a cluster. The schema leader builds the index, so its disk decides,
/// also for a statement that another node received.
/// </summary>
[TestFixture]
public sealed class TestClusterDiskGateIndexBuild
{
    /// <summary>The node whose watermark no physical volume satisfies.</summary>
    private const int FullNode = 0;

    /// <summary>
    /// A directory for the node to watch. The gate admits every write while it cannot read the free space, and the
    /// default data directory of an in-memory node does not exist.
    /// </summary>
    private string dataDirectory = "";

    [SetUp]
    public void CreateDataDirectory() => dataDirectory = Directory.CreateTempSubdirectory("camusdb-disk-gate-").FullName;

    [TearDown]
    public void DeleteDataDirectory() => Directory.Delete(dataDirectory, recursive: true);

    [Test]
    public async Task ABuildOnALeaderBelowItsWatermark_IsRefusedAtTheNodeThatReceivedIt_AndNoNodeKeepsTheIndex()
    {
        await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3, wireLeaderForwarder: true,
            configureNodeOptions: (index, options) => index == FullNode
                ? options with { DataDirectory = dataDirectory, MinFreeDiskBytes = long.MaxValue }
                : options);
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node full = cluster.Nodes.Single(node => node.Index == FullNode);
        InProcessSchemaCluster.Node receiver = cluster.Nodes.First(node => node.Index != FullNode);

        await AutocommitAsync(receiver, db, "CREATE TABLE t (id int64 PRIMARY KEY, v int64)", ddl: true);
        await AutocommitAsync(receiver, db, "INSERT INTO t (id, v) VALUES (1, 1), (2, 2), (3, 3)", ddl: false);

        await cluster.TransferSchemaLeadershipAsync(db, full, timeout: TimeSpan.FromSeconds(30));

        await AssertRefusedAsync(full, db, "INSERT INTO t (id, v) VALUES (4, 4)", ddl: false);
        await AssertRefusedAsync(receiver, db, "CREATE INDEX t_v ON t (v)", ddl: true);

        await cluster.WaitForSchemaConvergenceAsync(db, full.Database!.Schema.SchemaVersion);
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsFalse(node.Database!.Schema.Tables["t"].Indexes!.Any(index => index.Name == "t_v"), $"node {node.Index} keeps the refused index");

        await cluster.TransferSchemaLeadershipAsync(db, receiver, timeout: TimeSpan.FromSeconds(30));
        await AutocommitAsync(receiver, db, "CREATE INDEX t_v ON t (v)", ddl: true);

        Assert.AreEqual(2, (await QueryAsync(receiver, db, "SELECT id FROM t WHERE v = 2")).Single()["id"].LongValue);
    }

    private static async Task AssertRefusedAsync(InProcessSchemaCluster.Node node, string db, string sql, bool ddl)
    {
        try
        {
            await AutocommitAsync(node, db, sql, ddl);
        }
        catch (CamusDBException refused)
        {
            Assert.AreEqual(CamusDBErrorCodes.InsufficientDiskSpace, refused.Code, $"{sql}: {refused.Message}");
            return;
        }

        Assert.Fail($"node {node.Index} ran '{sql}' below the watermark");
    }
}
