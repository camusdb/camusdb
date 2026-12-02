
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using System;
using System.Threading.Tasks;

using Kommander.Time;

using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A node that loads a branch moves its clock past the fork of the branch.
///
/// <para>The fork timestamp comes from the clock of the node that created the branch. Another node can
/// have a clock that is behind it. A branch refuses a read at a snapshot older than its fork, so a
/// snapshot that the server picks on such a node must not be older than the fork. This fixture uses a
/// node of its own, because the test moves the clock of the node ahead of real time.</para>
/// </summary>
[NonParallelizable]
internal sealed class TestBranchOpenAdvancesClock : BaseTest
{
    [Test]
    public async Task OpeningABranch_WhoseForkIsAheadOfTheLocalClock_MovesTheClockPastTheFork()
    {
        (_, DatabaseDescriptor root, CommandExecutor executor) = await CreateDatabase();

        HybridLogicalClock clock = TestNode!.Raft.HybridLogicalClock;
        int localNode = TestNode.Raft.GetLocalNodeId();

        // A fork that a node with a faster clock minted: two seconds ahead of this node.
        HLCTimestamp local = clock.SendOrLocalEvent(localNode);
        HLCTimestamp fork = new(localNode + 1, local.L + 2_000, 7);

        string branchName = "db_" + Guid.NewGuid().ToString("n");
        string branchId = await sharedRegistry!.AllocateIdAsync();
        await sharedRegistry.RegisterAsync(
            branchName, branchId, [new DatabaseBranchAncestor { DatabaseId = root.Id, ForkTimestamp = fork }]);

        Assert.IsTrue(clock.SendOrLocalEvent(localNode) < fork, "sanity: the local clock is behind the fork before the open");

        DatabaseDescriptor branch = await executor.OpenDatabase(branchName);

        KvTransaction pinned = branch.Transactions.BeginReadOnly();

        Assert.IsTrue(pinned.ReadTimestamp > fork,
            $"the snapshot of an ordinary read ({pinned.ReadTimestamp}) must be newer than the fork ({fork})");
    }
}
