/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Kommander.Time;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cache;

/// <summary>
/// A cached result shows the table as of the snapshot of the statement that computed it. These tests
/// check that a result whose snapshot is older than a commit on the same node is never stored, wherever
/// the commit falls between the choice of the snapshot and the publish.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCacheSnapshotFence : ResultCacheStatementTest
{
    private const string OrderA = "SELECT id, amount FROM orders {cache=c} WHERE id = 'a'";

    /// <summary>
    /// A commit falls between the snapshot of an autocommit read and its run. The server took that snapshot for this
    /// statement alone, so the statement takes a newer one, shows the commit and stores its rows.
    /// </summary>
    [Test]
    public async Task ASnapshotTakenForTheStatement_MovesAboveAnEarlierCommit()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        KvTransaction early = database.Transactions.BeginReadOnly();
        await Write(dbname, database, executor, "UPDATE orders SET amount = 10 WHERE id = 'a'");

        Assert.That(await Select(dbname, database, executor, OrderA, tx: early), Is.EqualTo(new Read("amount=10/id='a'", QueryCacheStatus.Miss, null)));
        Assert.That(await Select(dbname, database, executor, OrderA), Is.EqualTo(new Read("amount=10/id='a'", QueryCacheStatus.Hit, null)));
    }

    [Test]
    public async Task AFixedSnapshotBelowACommit_IsNotHiddenByTheEntry()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        KvTransaction early = KvTransaction.CreateSnapshotReadOnly(database.Transactions.BeginReadOnly().ReadTimestamp);
        await Write(dbname, database, executor, "UPDATE orders SET amount = 10 WHERE id = 'a'");

        Assert.That(
            await Select(dbname, database, executor, OrderA, tx: early),
            Is.EqualTo(new Read("amount=1/id='a'", QueryCacheStatus.EvictedBeforePublish, "in-flight-write")),
            "the statement reads at the snapshot it was given");

        Assert.That(
            await Select(dbname, database, executor, OrderA),
            Is.EqualTo(new Read("amount=10/id='a'", QueryCacheStatus.Miss, null)), "a snapshot above the commit can be stored");
        Assert.That(await Select(dbname, database, executor, OrderA), Is.EqualTo(new Read("amount=10/id='a'", QueryCacheStatus.Hit, null)));
    }

    /// <summary>
    /// A cached statement runs while the cursor of an earlier statement of the same transaction is open. It must not
    /// move the snapshot that the earlier statement still reads at.
    /// </summary>
    [Test]
    public async Task AnOpenCursorOfAnEarlierStatement_KeepsItsSnapshot()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(Options with { IndexScanFetchBatchSize = 1 });
        await Ddl(dbname, database, executor, "CREATE INDEX orders_amount ON orders (amount)");

        KvTransaction tx = database.Transactions.BeginReadOnly();
        HLCTimestamp snapshot = tx.ReadTimestamp;

        Read first = await Select(
            dbname, database, executor, "SELECT id, amount FROM orders@{FORCE_INDEX=orders_amount} WHERE amount >= 1 ORDER BY amount", tx: tx,
            afterFirstRow: async () =>
            {
                await Write(dbname, database, executor, "UPDATE orders SET amount = 30 WHERE id = 'c'");
                await Select(dbname, database, executor, "SELECT id FROM refunds {cache=c}", tx: tx);
            });

        Assert.That(tx.ReadTimestamp, Is.EqualTo(snapshot));
        Assert.That(first.Rows, Is.EqualTo("amount=1/id='a',amount=2/id='b',amount=3/id='c'"));
    }

    [Test]
    public async Task CommitWhileTheRowsAreRead_IsNotHiddenByTheEntry()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string all = "SELECT id, amount FROM orders {cache=c} ORDER BY id";

        Read first = await Select(dbname, database, executor, all,
            afterFirstRow: () => Write(dbname, database, executor, "UPDATE orders SET amount = 30 WHERE id = 'c'"));
        Assert.That(first.Status, Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));

        Read second = await Select(dbname, database, executor, all);
        Assert.That(second.Rows, Is.EqualTo("amount=1/id='a',amount=2/id='b',amount=30/id='c'"));
    }

    [Test]
    public async Task IdleTable_EveryReadAfterTheFirstIsAHit()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        List<QueryCacheStatus> statuses = [];
        for (int i = 0; i < 20; i++)
            statuses.Add((await Select(dbname, database, executor, OrderA)).Status);

        Assert.That(statuses[0], Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That(statuses.Skip(1), Is.All.EqualTo(QueryCacheStatus.Hit));
    }

    [Test]
    public async Task CommitOfAnotherTable_DoesNotRefuseTheEntry()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        KvTransaction early = database.Transactions.BeginReadOnly();
        await Write(dbname, database, executor, "UPDATE refunds SET order_id = 'c' WHERE id = 'r1'");

        Assert.That((await Select(dbname, database, executor, OrderA, tx: early)).Status, Is.EqualTo(QueryCacheStatus.Miss));
    }

    /// <summary>
    /// One writer raises a counter and records each value after its commit returned. A reader that starts
    /// after that must see at least the recorded value, also when a cached entry answers it.
    /// </summary>
    [Test]
    public async Task ManyHintedReadersAndOneWriter_NoReadGoesBackBehindAFinishedCommit()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        const int writes = 150;
        long committed = 1;
        int hits = 0;
        using CancellationTokenSource done = new();
        List<string> stale = [];

        Task[] readers = Enumerable.Range(0, 6).Select(_ => Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                long atLeast = Volatile.Read(ref committed);
                Read read = await Select(dbname, database, executor, OrderA);
                long seen = long.Parse(read.Rows.Split('/')[0]["amount=".Length..]);

                if (read.Status == QueryCacheStatus.Hit)
                    Interlocked.Increment(ref hits);

                if (seen < atLeast)
                    lock (stale)
                        stale.Add($"{seen} < {atLeast} ({read.Status})");
            }
        })).ToArray();

        for (int value = 2; value <= writes; value++)
        {
            await Write(dbname, database, executor, $"UPDATE orders SET amount = {value} WHERE id = 'a'");
            Volatile.Write(ref committed, value);
        }

        done.Cancel();
        await Task.WhenAll(readers);

        Assert.That(stale, Is.Empty);
        Assert.That(hits, Is.GreaterThan(0), "without a hit the loop does not exercise the cache");
    }

    /// <summary>
    /// The rule of the publish gate rests on this property of the store: a read at a snapshot returns
    /// every commit at or below it. The commit time of the second engine stands for a coordinator on
    /// another node.
    /// </summary>
    [Test]
    public async Task ASnapshotAtOrAboveACommit_ShowsTheCommit()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        for (int value = 100; value < 140; value++)
        {
            HLCTimestamp commit = await WriteAndGetCommitTime(dbname, database, executor, $"UPDATE orders SET amount = {value} WHERE id = 'a'");
            KvTransaction at = KvTransaction.CreateSnapshotReadOnly(commit);

            Assert.That((await Select(dbname, database, executor, OrderA.Replace("{cache=c} ", ""), tx: at)).Rows,
                Is.EqualTo($"amount={value}/id='a'"));
        }
    }

    /// <summary>
    /// The second property of the store behind the rule: after a read at a snapshot, a write to a row that
    /// was read, or an insert into a range that was read, commits above the snapshot. The snapshots are
    /// ahead of the clock, as they are on a node whose clock is ahead of the coordinator.
    /// </summary>
    [TestCase("UPDATE orders SET amount = 50 WHERE id = 'a'", 0)]
    [TestCase("UPDATE orders SET amount = 50 WHERE id = 'a'", 40)]
    [TestCase("INSERT INTO orders (id, amount) VALUES ('bb', 50)", 0)]
    [TestCase("INSERT INTO orders (id, amount) VALUES ('bb', 50)", 40)]
    [TestCase("DELETE FROM orders WHERE id = 'c'", 40)]
    public async Task AWriteAfterARead_CommitsAboveTheSnapshotOfTheRead(string write, int aheadMs)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        HLCTimestamp now = database.Transactions.BeginReadOnly().ReadTimestamp;
        HLCTimestamp snapshot = new(now.N, now.L + aheadMs, now.C);

        await Select(dbname, database, executor, "SELECT id, amount FROM orders", tx: KvTransaction.CreateSnapshotReadOnly(snapshot));

        Assert.That(await WriteAndGetCommitTime(dbname, database, executor, write), Is.GreaterThan(snapshot));
    }

    /// <summary>
    /// Both properties while commits are in progress: each read runs beside a commit whose time can be
    /// fixed and whose value is not visible yet, and it must show the latest commit at or below its
    /// snapshot. The history is compared after the run, when every commit time is known.
    /// </summary>
    [Test]
    public async Task ReadsBesideCommits_ShowTheLatestCommitAtTheirSnapshot()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string live = "SELECT id, amount FROM orders WHERE id = 'a'";

        SnapshotHistory history = new();
        history.Commits.Add((await WriteAndGetCommitTime(dbname, database, executor, "UPDATE orders SET amount = 0 WHERE id = 'a'"), 0));
        using CancellationTokenSource done = new();

        Task[] readers = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                KvTransaction tx = database.Transactions.BeginReadOnly();
                Read read = await Select(dbname, database, executor, live, tx: tx);
                history.AddRead(tx.ReadTimestamp, long.Parse(read.Rows.Split('/')[0]["amount=".Length..]));
            }
        })).ToArray();

        for (int value = 1; value <= 150; value++)
            history.Commits.Add((await WriteAndGetCommitTime(dbname, database, executor, $"UPDATE orders SET amount = {value} WHERE id = 'a'"), value));

        done.Cancel();
        await Task.WhenAll(readers);

        history.AssertEveryReadShowsTheLatestCommit();
    }

    private static async Task<HLCTimestamp> WriteAndGetCommitTime(string dbname, DatabaseDescriptor database, CommandExecutor executor, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new(tx, dbname, sql, null));
        await database.Transactions.CommitAsync(tx);
        return tx.CommitTimestamp;
    }
}
