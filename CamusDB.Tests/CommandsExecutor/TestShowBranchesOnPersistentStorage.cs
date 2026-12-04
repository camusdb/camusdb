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

using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// SHOW BRANCHES over a registry that lives on the RocksDB backend, with database names where one
/// name is a prefix of another (<c>x</c>, <c>x_a</c>, <c>x_a_ci</c>).
///
/// <para>The backend stores a key as rows named <c>key~CURRENT</c> and <c>key~&lt;revision&gt;</c>, in
/// byte order. <c>'_'</c> sorts below <c>'~'</c>, so the rows of <c>x_a</c> come before the rows of
/// <c>x</c>, the reverse of the key order. The range scan must return its pages in key order anyway.
/// Kahuna.Core 1.19.2 did not: once the background writer had flushed every queued write, a page came
/// back in row order, and a key that was also resident in memory (a parent read while its branch was
/// created) was listed twice. The in-memory backend the other fixtures use keeps keys in key order, so
/// only a RocksDB node can catch this.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestShowBranchesOnPersistentStorage : BaseTest
{
    /// <summary>Runs the per-test node on RocksDB, rooted under the per-test data directory that teardown deletes.</summary>
    protected override void ConfigureNodeOptions(Kahuna.EmbeddedKahunaOptions options)
    {
        string dataDir = CamusDB.Core.CamusDBConfig.DataDirectory;

        options.Storage = "rocksdb";
        options.WalStorage = "rocksdb";
        options.StoragePath = System.IO.Path.Combine(dataDir, "rocks-store");
        options.WalPath = System.IO.Path.Combine(dataDir, "rocks-wal");
    }

    private static async Task<List<QueryResultRow>> ShowBranches(CommandExecutor executor, string rootName)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: null!, database: "", sql: $"SHOW BRANCHES FROM {rootName}", parameters: null));
        return await cursor.ToListAsync();
    }

    private async Task CreateBranch(CommandExecutor executor, string name, string parent)
    {
        await executor.CreateDatabase(new CreateDatabaseTicket(name, ifNotExists: false, branchFrom: parent));
        TrackDatabase(name, executor);
    }

    /// <summary>
    /// A root with two branches and one nested branch lists each descendant once, and keeps doing so
    /// after the queued registry writes are flushed to disk. Each name extends its parent's name, so the
    /// disk rows of a parent sort after the rows of its children.
    /// </summary>
    [Test]
    public async Task ShowBranches_NestedBranchWithPrefixNames_ListsEachDescendantOnce()
    {
        CommandExecutor executor = CreateCommandExecutor();

        string root = "pfx_" + Guid.NewGuid().ToString("n")[..12];
        await executor.CreateDatabase(new CreateDatabaseTicket(root, ifNotExists: false));
        TrackDatabase(root, executor);

        await CreateBranch(executor, root + "_a", root);
        await CreateBranch(executor, root + "_b", root);
        await CreateBranch(executor, root + "_a_ci", root + "_a");

        string[] expected = [root + "_a", root + "_b", root + "_a_ci"];

        // Drain the background writer: with nothing queued, a range page comes straight from the
        // backend's row order instead of through the overlay of queued writes.
        await TestNode!.FlushAsync();

        // Several reads over a few seconds, so a duplicate that needs a later flush or a background
        // sweep to appear is caught too.
        for (int attempt = 0; attempt < 10; attempt++)
        {
            List<QueryResultRow> rows = await ShowBranches(executor, root);
            List<string> names = rows.Select(r => r.Row["database"].StrValue!).ToList();

            Assert.That(names, Is.EquivalentTo(expected),
                $"read {attempt}: SHOW BRANCHES must list each descendant once, got [{string.Join(", ", names)}]");

            await Task.Delay(500);
        }

        // The registry scan itself must return one entry per database id.
        DatabaseRegistry registry = await executor.GetDatabaseRegistryAsync();
        List<DatabaseRegistryEntry> ours = (await registry.ScanAllEntriesAsync())
            .Where(e => e.Name.StartsWith(root, StringComparison.Ordinal))
            .ToList();

        Assert.That(ours.Select(e => e.Id), Is.Unique, "the registry scan returned a database twice");
        Assert.That(ours.Count, Is.EqualTo(4));
    }
}
