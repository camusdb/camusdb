/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Cached reads of a branch. A live read of an inherited row fails after the branch lost the protection of its
/// snapshot, and a hit must not hide that. A statement that does not need the parent still answers.
/// </summary>
[TestFixture]
// Serial: boots an embedded Kahuna node per test.
[NonParallelizable]
public sealed class TestQueryResultCacheBranches : ResultCacheStatementTest
{
    private async Task<(string Name, DatabaseDescriptor Branch, CommandExecutor Executor)> CreateBranch()
    {
        (string root, _, CommandExecutor executor) = await CreateOrders();
        string name = "db_" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor branch = await executor.CreateDatabase(new CreateDatabaseTicket(name, ifNotExists: false, branchFrom: root));
        TrackDatabase(name, executor);
        return (name, branch, executor);
    }

    [Test]
    public async Task ABranch_UsesTheCacheWhileItIsProtected([Values] bool strict)
    {
        (string name, DatabaseDescriptor branch, CommandExecutor executor) = await CreateBranch();
        string sql = $"SELECT id FROM orders {{cache=br, ttl=10m{(strict ? ", strict" : "")}}} ORDER BY id";

        Assert.That(await Select(name, branch, executor, sql), Is.EqualTo(new Read("id='a',id='b',id='c'", QueryCacheStatus.Miss, null)));

        // The keys of an inherited row are not in the branch, so a strict entry of it is never valid.
        if (!strict)
            Assert.That((await Select(name, branch, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        await Write(name, branch, executor, "DELETE FROM orders WHERE id = 'b'");
        Assert.That((await Select(name, branch, executor, sql)).Rows, Is.EqualTo("id='a',id='c'"));
    }

    [Test]
    public async Task ABranchThatLostItsProtection_FailsAsTheLiveReadDoes()
    {
        (string name, DatabaseDescriptor branch, CommandExecutor executor) = await CreateBranch();
        const string all = "SELECT id FROM orders {cache=br, ttl=10m} ORDER BY id";
        await Write(name, branch, executor, "UPDATE orders SET amount = 7 WHERE id = 'a'");

        Assert.That((await Select(name, branch, executor, all)).Rows, Is.EqualTo("id='a',id='b',id='c'"));
        Assert.That((await Select(name, branch, executor, all)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        branch.SnapshotProtection!.LatchLostFromDurableMarker("lost");

        foreach (string sql in (string[])["SELECT id FROM orders ORDER BY id", all, all])
        {
            CamusDBException? error = Assert.ThrowsAsync<CamusDBException>(() => Select(name, branch, executor, sql));
            Assert.That(error!.Code, Is.EqualTo(CamusDBErrorCodes.BranchSnapshotProtectionLost), sql);
        }
    }
}
