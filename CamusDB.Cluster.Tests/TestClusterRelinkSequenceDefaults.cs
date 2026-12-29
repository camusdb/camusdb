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

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Cluster;

using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The sequence defaults of a relinked table on every node of a cluster. The relink is issued on a node that is
/// not the schema leader, so it is forwarded, and each node builds the columns from the replicated entry.
/// </summary>
[TestFixture]
public sealed class TestClusterRelinkSequenceDefaults
{
    [Test]
    public async Task ARelinkIssuedOnAFollower_RestoresTheDefaultsOnEveryNode()
    {
        await using InProcessSchemaCluster cluster =
            await InProcessSchemaCluster.StartAsync(nodeCount: 3, wireLeaderForwarder: true);
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        InProcessSchemaCluster.Node follower = cluster.Nodes.First(node => node.Index != leader.Index);

        await AutocommitAsync(follower, db, "CREATE SEQUENCE gone", ddl: true);
        await AutocommitAsync(follower, db,
            "CREATE TABLE t (id int64 PRIMARY KEY, n int64 GENERATED ALWAYS AS IDENTITY, g int64 DEFAULT(nextval('gone')))", ddl: true);
        await AutocommitAsync(follower, db, "INSERT INTO t (id) VALUES (100)", ddl: false);

        TableSchema dropped = follower.Database!.Schema.Tables["t"];
        await AutocommitAsync(follower, db, "DROP TABLE t", ddl: true);
        await AutocommitAsync(follower, db, "DROP SEQUENCE gone", ddl: true);

        KvTransaction tx = await follower.Database.Transactions.BeginAsync();
        ExecuteDDLSQLResult relink;
        try
        {
            relink = await follower.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, $"CREATE TABLE back RELINK TO '{dropped.Id}'", null));
            await follower.Database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await follower.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.That(relink.Warning, Does.Contain("(g)"), "the node that forwarded the relink reports the default that was left out");

        await cluster.WaitForSchemaConvergenceAsync(db, follower.Database.Schema.SchemaVersion);

        string identitySequence = dropped.Columns!.Single(c => c.Name == "n").DefaultSequenceId!;

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            List<TableColumnSchema> columns = node.Database!.Schema.Tables["back"].Columns!;
            TableColumnSchema identity = columns.Single(c => c.Name == "n");

            Assert.AreEqual(identitySequence, identity.DefaultSequenceId, $"node {node.Index}");
            Assert.IsTrue(identity.IdentityAlways, $"node {node.Index}");
            Assert.IsNull(columns.Single(c => c.Name == "g").DefaultSequenceId, $"node {node.Index} keeps no default on a dropped sequence");

            await AutocommitAsync(node, db, $"INSERT INTO back (id) VALUES ({node.Index})", ddl: false);
        }

        List<long> issued = [.. (await QueryAsync(follower, db, "SELECT n FROM back")).Select(row => row["n"].LongValue)];
        Assert.AreEqual(4, issued.Count);
        CollectionAssert.AllItemsAreUnique(issued, "every node draws from the one retained sequence");
    }
}
