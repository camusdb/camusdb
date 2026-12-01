
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Grpc.Core;
using NUnit.Framework;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using CamusDB.App.Grpc;
using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A read in a branch database at a snapshot older than the fork of the branch.
///
/// <para>A branch reads its own keys at the snapshot and its ancestors at their fork timestamps. Before
/// its fork the branch holds no key, so such a read would return the rows of the source as of the
/// fork: rows from a later point than the one the statement named. The engine refuses the read with
/// <see cref="CamusDBErrorCodes.SnapshotPrecedesBranchFork"/>. A read at or after the fork is
/// unchanged.</para>
/// </summary>
[NonParallelizable]
internal sealed class TestBranchSnapshotBeforeFork : SharedNodeBaseTest
{
    private static string NewName() => "db_" + Guid.NewGuid().ToString("n");

    private static async Task RunNonQuery(string dbName, DatabaseDescriptor db, CommandExecutor executor, string sql)
    {
        KvTransaction tx = await db.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbName, sql, null));
            await db.Transactions.CommitAsync(tx);
        }
        finally
        {
            await db.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static Task RunDdl(string dbName, CommandExecutor executor, string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: dbName, sql: sql, parameters: null));

    /// <summary>Runs an autocommit read and returns each row as <c>id:v</c>, ordered by id.</summary>
    private static async Task<List<string>> Rows(string dbName, CommandExecutor executor, string sql, KvTransaction? tx = null)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx ?? KvTransaction.CreateReadOnly(), dbName, sql, null));

        List<QueryResultRow> rows = await cursor.ToListAsync();

        return rows
            .OrderBy(r => r.Row["id"].LongValue)
            .Select(r => $"{r.Row["id"].LongValue}:{r.Row["v"].StrValue}")
            .ToList();
    }

    private long NowMillis() =>
        SharedNode.Raft.HybridLogicalClock.SendOrLocalEvent(SharedNode.Raft.GetLocalNodeId()).L;

    /// <summary>A millisecond that no write shares, so a read at it has one answer.</summary>
    private async Task<long> QuietInstant()
    {
        await Task.Delay(60);
        long instant = NowMillis();
        await Task.Delay(60);
        return instant;
    }

    private async Task<(string name, DatabaseDescriptor branch)> Fork(string source, CommandExecutor executor)
    {
        string name = NewName();
        DatabaseDescriptor branch = (await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            txnState: null!, database: source,
            sql: $"CREATE DATABASE {name} BRANCH FROM {source}", parameters: null))).Database!;
        TrackDatabase(name, executor);
        return (name, branch);
    }

    /// <summary>
    /// A root with a table <c>t</c> (and a secondary index on <c>v</c>) and a table <c>u</c> that joins
    /// to it. Row 1 holds <c>old</c> at <c>beforeChange</c>. After that instant row 1 becomes
    /// <c>new</c> and row 2 is added, and then the branch is forked.
    /// </summary>
    private async Task<(string rootName, string branchName, DatabaseDescriptor branch, CommandExecutor executor, long beforeChange)>
        SetupForkAfterAChange()
    {
        string rootName = NewName();
        CommandExecutor executor = CreateCommandExecutor();
        DatabaseDescriptor root = await executor.CreateDatabase(new CreateDatabaseTicket(rootName, ifNotExists: false));
        TrackDatabase(rootName, executor);

        await RunDdl(rootName, executor, "CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL, v STRING)");
        await RunDdl(rootName, executor, "CREATE INDEX t_v ON t (v)");
        await RunDdl(rootName, executor, "CREATE TABLE u (id INT64 PRIMARY KEY NOT NULL, t_id INT64)");

        await RunNonQuery(rootName, root, executor, "INSERT INTO t (id, v) VALUES (1, 'old')");
        await RunNonQuery(rootName, root, executor, "INSERT INTO u (id, t_id) VALUES (10, 1)");

        long beforeChange = await QuietInstant();

        await RunNonQuery(rootName, root, executor, "UPDATE t SET v = 'new' WHERE id = 1");
        await RunNonQuery(rootName, root, executor, "INSERT INTO t (id, v) VALUES (2, 'later')");

        (string branchName, DatabaseDescriptor branch) = await Fork(rootName, executor);

        return (rootName, branchName, branch, executor, beforeChange);
    }

    private static void AssertRefused(AsyncTestDelegate read, string what)
    {
        CamusDBException exception = Assert.ThrowsAsync<CamusDBException>(read, what)!;
        Assert.AreEqual(CamusDBErrorCodes.SnapshotPrecedesBranchFork, exception.Code, $"{what}: {exception.Message}");
    }

    [Test]
    public async Task ReadBeforeTheFork_IsRefused_ForEveryReadShape()
    {
        (string rootName, string branchName, _, CommandExecutor executor, long t) = await SetupForkAfterAChange();

        // The source still answers for that instant, so the user has a place to read it.
        CollectionAssert.AreEqual(
            new[] { "1:old" },
            await Rows(rootName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {t}"));

        string[] reads =
        [
            // scan
            $"SELECT id, v FROM t AS OF SYSTEM TIME {t}",
            // point read by primary key
            $"SELECT id, v FROM t AS OF SYSTEM TIME {t} WHERE id = 1",
            // secondary index read
            $"SELECT id, v FROM t@{{FORCE_INDEX=t_v}} AS OF SYSTEM TIME {t} WHERE v = 'old'",
            // join
            $"SELECT t.id, t.v FROM t JOIN u ON u.t_id = t.id AS OF SYSTEM TIME {t}",
            // aggregate
            $"SELECT COUNT(*) AS id, MAX(v) AS v FROM t AS OF SYSTEM TIME {t}",
            // subquery in the statement's snapshot
            $"SELECT id, v FROM t AS OF SYSTEM TIME {t} WHERE id IN (SELECT t_id FROM u)",
            // relative value: the branch is younger than one hour
            "SELECT id, v FROM t AS OF SYSTEM TIME '-1h'",
        ];

        foreach (string sql in reads)
            AssertRefused(async () => await Rows(branchName, executor, sql), sql);
    }

    [Test]
    public async Task RefusalNamesTheBranchAndTheWayToTheSource()
    {
        (_, string branchName, DatabaseDescriptor branch, CommandExecutor executor, long t) = await SetupForkAfterAChange();

        CamusDBException exception = Assert.ThrowsAsync<CamusDBException>(async () =>
            await Rows(branchName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {t}"))!;

        StringAssert.Contains(branchName, exception.Message);
        StringAssert.Contains(branch.Ancestors[0].ForkTimestamp.ToString(), exception.Message);
        StringAssert.Contains($"SHOW ANCESTORS FROM {branchName}", exception.Message);
        Assert.AreEqual(400, CamusDBErrorCodes.GetHttpStatus(exception.Code));
        Assert.AreEqual(StatusCode.FailedPrecondition, GrpcErrorMapper.GetGrpcStatus(exception.Code),
            "a retry at the same snapshot fails again, so the status must not be a retryable one");
    }

    [Test]
    public async Task CopyFromBeforeTheFork_IsRefused_AndWritesNothing()
    {
        (_, string branchName, DatabaseDescriptor branch, CommandExecutor executor, long t) = await SetupForkAfterAChange();

        await RunDdl(branchName, executor, "CREATE TABLE t_copy (id INT64 PRIMARY KEY NOT NULL, v STRING)");

        AssertRefused(
            async () => await RunNonQuery(branchName, branch, executor,
                $"INSERT INTO t_copy (id, v) SELECT id, v FROM t AS OF SYSTEM TIME {t}"),
            "INSERT ... SELECT ... AS OF");

        CollectionAssert.IsEmpty(await Rows(branchName, executor, "SELECT id, v FROM t_copy"));

        KvTransaction ctasTx = await branch.Transactions.BeginAsync();
        try
        {
            AssertRefused(
                async () => await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
                    ctasTx, branchName, $"CREATE TABLE t_recovered AS SELECT id, v FROM t AS OF SYSTEM TIME {t}", null)),
                "CREATE TABLE ... AS SELECT ... AS OF");
        }
        finally
        {
            await branch.Transactions.RollbackIfNotCompletedAsync(ctasTx);
        }

        Assert.IsFalse(branch.Schema.Tables.ContainsKey("t_recovered"), "a refused copy must not leave its table behind");
    }

    [Test]
    public async Task ReadAtOrAfterTheFork_ReturnsTheForkRows_AndLaterTheBranchWrites()
    {
        (string rootName, string branchName, DatabaseDescriptor branch, CommandExecutor executor, _) = await SetupForkAfterAChange();
        DatabaseDescriptor root = await executor.OpenDatabase(rootName);

        long forkMs = branch.Ancestors[0].ForkTimestamp.L;
        long afterFork = await QuietInstant();

        // Writes on the two sides after the fork. Neither may show in a read at the fork.
        await RunNonQuery(branchName, branch, executor, "UPDATE t SET v = 'branch' WHERE id = 2");
        await RunNonQuery(rootName, root, executor, "UPDATE t SET v = 'root' WHERE id = 1");

        string[] forkRows = ["1:new", "2:later"];

        // An absolute value in the fork's own millisecond resolves to the end of that millisecond,
        // which is at or after the fork.
        CollectionAssert.AreEqual(forkRows, await Rows(branchName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {forkMs}"));
        CollectionAssert.AreEqual(forkRows, await Rows(branchName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {afterFork}"));
        CollectionAssert.AreEqual(
            new[] { "1:new" },
            await Rows(branchName, executor, $"SELECT id, v FROM t@{{FORCE_INDEX=t_v}} AS OF SYSTEM TIME {afterFork} WHERE v = 'new'"));

        CollectionAssert.AreEqual(new[] { "1:new", "2:branch" }, await Rows(branchName, executor, "SELECT id, v FROM t"));

        // A copy from a point at or after the fork still works.
        await RunDdl(branchName, executor, "CREATE TABLE t_copy (id INT64 PRIMARY KEY NOT NULL, v STRING)");
        await RunNonQuery(branchName, branch, executor,
            $"INSERT INTO t_copy (id, v) SELECT id, v FROM t AS OF SYSTEM TIME {afterFork}");
        CollectionAssert.AreEqual(forkRows, await Rows(branchName, executor, "SELECT id, v FROM t_copy"));
    }

    /// <summary>
    /// The snapshot that the server pins for an ordinary read is minted after the branch exists, so
    /// the rule never refuses a read that names no point in time.
    /// </summary>
    [Test]
    public async Task ServerPinnedSnapshot_RightAfterTheFork_IsNotRefused()
    {
        (_, string branchName, DatabaseDescriptor branch, CommandExecutor executor, _) = await SetupForkAfterAChange();

        KvTransaction pinned = branch.Transactions.BeginReadOnly();

        Assert.IsFalse(pinned.ReadTimestamp.IsNull(), "sanity: the autocommit read carries a fixed snapshot");
        Assert.IsTrue(pinned.ReadTimestamp >= branch.Ancestors[0].ForkTimestamp);

        CollectionAssert.AreEqual(
            new[] { "1:new", "2:later" },
            await Rows(branchName, executor, "SELECT id, v FROM t", pinned));
    }

    /// <summary>
    /// A branch of a branch, read at a point between the two forks. The middle database existed at
    /// that point and answers. The newest branch did not, and refuses.
    /// </summary>
    [Test]
    public async Task DepthTwoBranch_SnapshotBetweenTheTwoForks_IsRefusedInTheLeaf_AndAnsweredInTheMiddle()
    {
        string rootName = NewName();
        CommandExecutor executor = CreateCommandExecutor();
        DatabaseDescriptor root = await executor.CreateDatabase(new CreateDatabaseTicket(rootName, ifNotExists: false));
        TrackDatabase(rootName, executor);

        await RunDdl(rootName, executor, "CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL, v STRING)");
        await RunNonQuery(rootName, root, executor, "INSERT INTO t (id, v) VALUES (1, 'root')");

        (string middleName, DatabaseDescriptor middle) = await Fork(rootName, executor);
        await RunNonQuery(middleName, middle, executor, "INSERT INTO t (id, v) VALUES (2, 'middle-early')");

        long between = await QuietInstant();

        await RunNonQuery(middleName, middle, executor, "UPDATE t SET v = 'middle-late' WHERE id = 2");
        await RunNonQuery(middleName, middle, executor, "INSERT INTO t (id, v) VALUES (3, 'middle-new')");

        (string leafName, DatabaseDescriptor leaf) = await Fork(middleName, executor);

        Assert.AreEqual(2, leaf.Ancestors.Count);
        Assert.IsTrue(leaf.Ancestors[1].ForkTimestamp.L < between && between < leaf.Ancestors[0].ForkTimestamp.L,
            "sanity: the snapshot is between the two forks");

        AssertRefused(
            async () => await Rows(leafName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {between}"),
            "leaf read between the forks");
        AssertRefused(
            async () => await Rows(leafName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {between} WHERE id = 2"),
            "leaf point read between the forks");

        // The middle database is at or after its own fork at that instant.
        CollectionAssert.AreEqual(
            new[] { "1:root", "2:middle-early" },
            await Rows(middleName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {between}"));

        // The root never held the rows of the middle database.
        CollectionAssert.AreEqual(
            new[] { "1:root" },
            await Rows(rootName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {between}"));

        // At its own fork the leaf reads the middle database as of that fork.
        CollectionAssert.AreEqual(
            new[] { "1:root", "2:middle-late", "3:middle-new" },
            await Rows(leafName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {leaf.Ancestors[0].ForkTimestamp.L}"));

        // A snapshot older than the two forks is refused in the middle database too.
        long beforeMiddleFork = middle.Ancestors[0].ForkTimestamp.L - 1;
        AssertRefused(
            async () => await Rows(middleName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {beforeMiddleFork}"),
            "middle read before its own fork");
        AssertRefused(
            async () => await Rows(leafName, executor, $"SELECT id, v FROM t AS OF SYSTEM TIME {beforeMiddleFork}"),
            "leaf read before the two forks");
    }
}
