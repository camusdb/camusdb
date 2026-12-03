/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;

using Kahuna.Server.Locks.Data;
using Kahuna.Shared.Locks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The order in which the waiters for the DDL lock of a database get it. Kahuna gives a freed lock to
/// whoever asks first, so a transaction that began after a waiter could take the lock in the moment between
/// its release and the waiter's next attempt. These tests cover the line of one node and the waiter slot
/// that keeps a new arrival behind a waiter.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestDdlLockWaitOrder : BaseTest
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(20);

    private static readonly TimeSpan Soon = TimeSpan.FromSeconds(10);

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { TransactionalDdlEnabled = true, CoordinatorJobSweepIntervalMs = 0 };

    private static async Task<KvTransaction> BeginSessionAsync(DatabaseDescriptor database)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        return tx;
    }

    private static Task Ddl(CommandExecutor executor, KvTransaction tx, string dbname, string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));

    private static async Task UntilAsync(Func<bool> condition, string what)
    {
        Stopwatch waited = Stopwatch.StartNew();

        while (!condition())
        {
            Assert.That(waited.Elapsed, Is.LessThan(Soon), what);
            await Task.Delay(5);
        }
    }

    private static async Task<bool> WaiterSlotIsFreeAsync(DatabaseDescriptor database)
    {
        (LockResponseType type, ReadOnlyLockEntry? _) = await database.Kahuna.Kahuna.LocateAndGetLock(
            TransactionalDdlLock.WaiterSlotOf(database.Id, database.Kahuna.Raft.GetLocalEndpoint()),
            LockDurability.Persistent, CancellationToken.None);

        return type == LockResponseType.LockDoesNotExist;
    }

    private static async Task UntilInTheWaiterSlotAsync(DatabaseDescriptor database)
    {
        Stopwatch waited = Stopwatch.StartNew();

        while (await WaiterSlotIsFreeAsync(database))
        {
            Assert.That(waited.Elapsed, Is.LessThan(Soon), "the waiter took the slot of its node");
            await Task.Delay(5);
        }
    }

    [Test]
    public async Task Waiters_OfOneNode_GetTheLock_InTheOrderTheyArrived()
    {
        (_, DatabaseDescriptor database, CommandExecutor _) = await CreateDatabase();

        TransactionalDdlLock? holder = await TransactionalDdlLock.TryAcquireAsync(database, logger: null);
        Assert.That(holder, Is.Not.Null);

        const int waiters = 5;
        List<Task<TransactionalDdlLock>> arrivals = [];

        for (int i = 0; i < waiters; i++)
        {
            arrivals.Add(TransactionalDdlLock.AcquireAsync(database, Wait, logger: null));

            // The first waiter has the turn of the node, and each later one stands behind it.
            int behind = i;
            await UntilAsync(
                () => !database.DdlLockQueue.IsIdle && database.DdlLockQueue.Waiting == behind,
                $"waiter {i} stands in line");
        }

        TransactionalDdlLock current = holder!;

        for (int i = 0; i < waiters; i++)
        {
            await current.ReleaseAsync();

            Task first = await Task.WhenAny(arrivals).WaitAsync(Soon);
            Assert.That(first, Is.SameAs(arrivals[i]), $"waiter {i} is the next holder");

            for (int later = i + 1; later < waiters; later++)
                Assert.That(arrivals[later].IsCompleted, Is.False, $"waiter {later} waits behind waiter {i}");

            current = await arrivals[i];
            arrivals[i] = new TaskCompletionSource<TransactionalDdlLock>().Task;
        }

        await current.ReleaseAsync();

        await UntilAsync(() => database.DdlLockQueue.IsIdle, "the line is empty");
        Assert.That(await WaiterSlotIsFreeAsync(database), Is.True, "the last waiter left the slot");
    }

    /// <summary>
    /// The case that starved a waiter: the client of the holder commits and begins its next transaction at
    /// once, so its first schema statement asks for the lock a moment after the release.
    /// </summary>
    [Test]
    public async Task TransactionThatBeginsWhileAnotherWaits_GetsTheLockAfterIt()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        KvTransaction holder = await BeginSessionAsync(database);
        await Ddl(executor, holder, dbname, "CREATE TABLE held_0 (id INT64 PRIMARY KEY)");

        KvTransaction waiter = await BeginSessionAsync(database);
        Task waiting = Ddl(executor, waiter, dbname, "CREATE TABLE waited (id INT64 PRIMARY KEY)");
        await UntilInTheWaiterSlotAsync(database);

        // Long enough for a waiter without a place in line to have slowed its attempts down.
        await Task.Delay(600);

        for (int round = 1; round <= 5; round++)
        {
            Assert.That(waiting.IsCompleted, Is.False, "the waiter waits for the holder");

            await database.Transactions.CommitAsync(holder);

            KvTransaction next = await BeginSessionAsync(database);
            Task arrived = Ddl(executor, next, dbname, $"CREATE TABLE held_{round} (id INT64 PRIMARY KEY)");

            await waiting.WaitAsync(Soon);
            Assert.That(arrived.IsCompleted, Is.False, "the transaction that began later waits behind the waiter");

            await database.Transactions.CommitAsync(waiter);
            await arrived.WaitAsync(Soon);

            // The transaction that arrived holds the lock now, and a new waiter stands behind it.
            holder = next;
            waiter = await BeginSessionAsync(database);
            waiting = Ddl(executor, waiter, dbname, $"CREATE TABLE waited_{round} (id INT64 PRIMARY KEY)");
            await UntilInTheWaiterSlotAsync(database);
        }

        await database.Transactions.CommitAsync(holder);
        await waiting.WaitAsync(Soon);
        await database.Transactions.CommitAsync(waiter);
    }

    [Test]
    public async Task Waiter_ThatGivesUp_LeavesTheLineAndItsSlot()
    {
        (_, DatabaseDescriptor database, CommandExecutor _) = await CreateDatabase();

        TransactionalDdlLock? holder = await TransactionalDdlLock.TryAcquireAsync(database, logger: null);
        Assert.That(holder, Is.Not.Null);

        Task<TransactionalDdlLock> first = TransactionalDdlLock.AcquireAsync(database, TimeSpan.FromMilliseconds(400), logger: null);
        await UntilInTheWaiterSlotAsync(database);

        Task<TransactionalDdlLock> second = TransactionalDdlLock.AcquireAsync(database, TimeSpan.FromMilliseconds(400), logger: null);

        CamusDBException? gaveUp = Assert.ThrowsAsync<CamusDBException>(async () => await first);
        Assert.That(gaveUp!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry));

        gaveUp = Assert.ThrowsAsync<CamusDBException>(async () => await second);
        Assert.That(gaveUp!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry), "a waiter that never got the turn gives up the same way");

        Assert.That(database.DdlLockQueue.IsIdle, Is.True, "nobody stands in line");
        Assert.That(await WaiterSlotIsFreeAsync(database), Is.True, "the slot is free");

        await holder!.ReleaseAsync();

        Stopwatch taken = Stopwatch.StartNew();
        await using TransactionalDdlLock after = await TransactionalDdlLock.AcquireAsync(database, Wait, logger: null);
        Assert.That(taken.Elapsed, Is.LessThan(TimeSpan.FromSeconds(2)), "the next acquisition does not wait for a waiter that left");
    }

    [Test]
    public async Task Waiter_ThatIsCancelled_PassesTheTurnOn()
    {
        (_, DatabaseDescriptor database, CommandExecutor _) = await CreateDatabase();

        TransactionalDdlLock? holder = await TransactionalDdlLock.TryAcquireAsync(database, logger: null);
        Assert.That(holder, Is.Not.Null);

        using CancellationTokenSource cancelled = new();

        Task<TransactionalDdlLock> first = TransactionalDdlLock.AcquireAsync(database, Wait, logger: null, cancelled.Token);
        await UntilInTheWaiterSlotAsync(database);

        Task<TransactionalDdlLock> second = TransactionalDdlLock.AcquireAsync(database, Wait, logger: null);
        await UntilAsync(() => database.DdlLockQueue.Waiting == 1, "the second waiter stands in line");

        await cancelled.CancelAsync();
        Assert.CatchAsync<OperationCanceledException>(async () => await first);

        await holder!.ReleaseAsync();

        await using TransactionalDdlLock taken = await second.WaitAsync(Soon);
        Assert.That(taken.IsLost, Is.False);
    }

    /// <summary>
    /// The statements outside a transaction share the lock on every node. Two holders with the owner value
    /// of the statements stand for the statements of two nodes.
    /// </summary>
    [Test]
    public async Task Statement_JoinsTheStatementsThatHoldTheLock_WhileATransactionWaits()
    {
        (_, DatabaseDescriptor database, CommandExecutor _) = await CreateDatabase();

        TransactionalDdlLock statements = await TransactionalDdlLock.AcquireForStatementsAsync(database, Wait, logger: null);

        Task<TransactionalDdlLock> transaction = TransactionalDdlLock.AcquireAsync(database, Wait, logger: null);
        await UntilInTheWaiterSlotAsync(database);

        Stopwatch joined = Stopwatch.StartNew();
        TransactionalDdlLock another = await TransactionalDdlLock.AcquireForStatementsAsync(database, Wait, logger: null);
        Assert.That(joined.Elapsed, Is.LessThan(TimeSpan.FromSeconds(2)), "the statement does not wait behind the transaction");
        Assert.That(transaction.IsCompleted, Is.False, "the transaction waits for the statements");

        // Kahuna frees the lock for the owner value that all statements use, so one release frees it.
        await another.ReleaseAsync();
        await statements.ReleaseAsync();

        await using TransactionalDdlLock taken = await transaction.WaitAsync(Soon);
    }

    [Test]
    public async Task FirstStatementOfANode_WaitsBehindTheTransactionThatWaits()
    {
        (_, DatabaseDescriptor database, CommandExecutor _) = await CreateDatabase();

        TransactionalDdlLock? holder = await TransactionalDdlLock.TryAcquireAsync(database, logger: null);
        Assert.That(holder, Is.Not.Null);

        Task<TransactionalDdlLock> transaction = TransactionalDdlLock.AcquireAsync(database, Wait, logger: null);
        await UntilInTheWaiterSlotAsync(database);

        Task<TransactionalDdlLock> statement = TransactionalDdlLock.AcquireForStatementsAsync(database, Wait, logger: null);
        await UntilAsync(() => database.DdlLockQueue.Waiting == 1, "the statement stands in line");

        await holder!.ReleaseAsync();

        TransactionalDdlLock taken = await transaction.WaitAsync(Soon);
        Assert.That(statement.IsCompleted, Is.False, "the statement waits for the transaction that arrived before it");

        await taken.ReleaseAsync();
        await using TransactionalDdlLock shared = await statement.WaitAsync(Soon);
    }
}
