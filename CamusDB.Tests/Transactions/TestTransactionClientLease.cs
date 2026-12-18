/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

using CamusDB.Core;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Transactions;

/// <summary>
/// Every Kahuna session the engine starts carries the client lease of
/// <see cref="CamusDBOptions.TransactionClientLeaseMs"/>, and the transaction manager renews the sessions of
/// its open transactions. A session whose renewals stop (the node that runs the transaction crashed, here a
/// manager that is disposed without a rollback) is rolled back by the node that holds it once the lease runs
/// out, and its locks are released. A transaction whose session was rolled back that way fails its next write.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestTransactionClientLease
{
    private const int Lease = 1_000;

    /// <summary>The longest wait for a reap: the lease, the session node's short reaper tick (5 s), and slack.</summary>
    private static readonly TimeSpan ReapedWithin = TimeSpan.FromMilliseconds(Lease + 5_000 + 4_000);

    private static readonly CamusDBOptions LeaseOptions = CamusDBOptions.Default with
    {
        TransactionClientLeaseMs = Lease,
        DefaultTransactionLocking = KeyValueTransactionLocking.Pessimistic
    };

    private static async Task<EmbeddedKahuna> StartNodeAsync(string tag)
    {
        EmbeddedKahuna node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync($"{tag}/warmup", CancellationToken.None);
        return node;
    }

    private static KvTransactionsManager NewManager(EmbeddedKahuna node, CamusDBOptions options) =>
        new(node.Kahuna, options, _ => node.Raft.HybridLogicalClock.SendOrLocalEvent(node.Raft.GetLocalNodeId()));

    /// <summary>Takes the exclusive lock of <paramref name="key"/> in <paramref name="tx"/>'s session.</summary>
    private static async Task<KeyValueResponseType> LockAsync(IKahuna kahuna, KvTransaction tx, string key)
    {
        (KeyValueResponseType locked, _, _, _) = await kahuna.LocateAndTryAcquireExclusiveLock(
            tx.TransactionId, key, 0, KeyValueDurability.Persistent, CancellationToken.None,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom());

        return locked;
    }

    private static TransactionSessionInfo? SessionOf(EmbeddedKahuna node, KvTransaction tx) =>
        node.Kahuna.GetLocalTransactionSessions().FirstOrDefault(s => s.TransactionId == tx.TransactionId);

    /// <summary>
    /// An open transaction that runs no statement for several leases keeps its session: the manager renews it.
    /// The session carries the lease, and the transaction then commits.
    /// </summary>
    [Test]
    public async Task IdleTransaction_KeepsItsSessionPastTheLease()
    {
        await using EmbeddedKahuna node = await StartNodeAsync("lease-idle");
        using KvTransactionsManager manager = NewManager(node, LeaseOptions);

        KvTransaction tx = await manager.BeginAsync();
        Assert.That(await LockAsync(node.Kahuna, tx, "lease-idle/k"), Is.EqualTo(KeyValueResponseType.Locked));

        Assert.That(SessionOf(node, tx)?.ClientLeaseMs, Is.EqualTo(Lease));

        await Task.Delay(Lease * 4);

        TransactionSessionInfo? session = SessionOf(node, tx);
        Assert.That(session, Is.Not.Null, "the renewed session was reaped");
        Assert.That(session!.MsSinceClientContact, Is.LessThan(Lease), "the session heard no renewal");
        Assert.That(tx.SessionEnded, Is.False);

        await manager.CommitAsync(tx);
    }

    /// <summary>
    /// The manager that runs a transaction goes away without a rollback, as a crashed node does. The node that
    /// holds the session rolls it back once the lease runs out, and another transaction gets the lock.
    /// </summary>
    [Test]
    public async Task SessionOfAManagerThatWentAway_IsRolledBackAfterTheLease_AndItsLockIsFreed()
    {
        await using EmbeddedKahuna node = await StartNodeAsync("lease-gone");
        using KvTransactionsManager survivor = NewManager(node, LeaseOptions);

        KvTransactionsManager crashed = NewManager(node, LeaseOptions);
        KvTransaction held = await crashed.BeginAsync();
        Assert.That(await LockAsync(node.Kahuna, held, "lease-gone/k"), Is.EqualTo(KeyValueResponseType.Locked));

        crashed.Dispose();

        Stopwatch timer = Stopwatch.StartNew();
        KeyValueResponseType last;

        while (true)
        {
            KvTransaction contender = await survivor.BeginAsync();
            last = await LockAsync(node.Kahuna, contender, "lease-gone/k");
            await survivor.RollbackAsync(contender);

            if (last == KeyValueResponseType.Locked || timer.Elapsed > ReapedWithin)
                break;

            await Task.Delay(200);
        }

        Assert.That(last, Is.EqualTo(KeyValueResponseType.Locked), $"the lock was still held after {timer.ElapsedMilliseconds} ms");
        Assert.That(SessionOf(node, held), Is.Null);
    }

    /// <summary>
    /// The renewals of a live manager stop for longer than the lease (here the lease is turned off at runtime,
    /// which ends the renewal loop). The node rolls the session back. When the renewals start again, the manager
    /// learns that the session is gone, and the transaction's next write fails with a conflict instead of writing
    /// on a session that no longer exists. Its commit commits nothing.
    /// </summary>
    [Test]
    public async Task TransactionWhoseSessionWasRolledBack_FailsItsNextWrite()
    {
        await using EmbeddedKahuna node = await StartNodeAsync("lease-lost");
        using KvTransactionsManager manager = NewManager(node, LeaseOptions);

        KvTransaction tx = await manager.BeginAsync();
        Assert.That(await LockAsync(node.Kahuna, tx, "lease-lost/k"), Is.EqualTo(KeyValueResponseType.Locked));

        manager.ApplyOptions(LeaseOptions with { TransactionClientLeaseMs = 0 });

        Stopwatch timer = Stopwatch.StartNew();
        while (SessionOf(node, tx) is not null)
        {
            Assert.That(timer.Elapsed, Is.LessThan(ReapedWithin), "the session without renewals was not reaped");
            await Task.Delay(100);
        }

        manager.ApplyOptions(LeaseOptions);

        // A new transaction starts the renewal loop again.
        KvTransaction other = await manager.BeginAsync();

        timer.Restart();
        while (!tx.SessionEnded)
        {
            Assert.That(timer.Elapsed, Is.LessThan(TimeSpan.FromSeconds(10)), "the renewal did not learn that the session ended");
            await Task.Delay(100);
        }

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => tx.EnsureSessionStartedAsync(CancellationToken.None));
        Assert.That(refused!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionConflict));
        Assert.That(refused.Message, Does.Contain("transaction_client_lease_ms"));

        Assert.That(other.SessionEnded, Is.False);
        await manager.CommitAsync(other);

        Assert.That(async () => await manager.CommitAsync(tx), Throws.InstanceOf<CamusDBException>());
        await manager.RollbackIfNotCompletedAsync(tx);
    }

    /// <summary>With the lease off, sessions start without one and keep only their timeout.</summary>
    [Test]
    public async Task LeaseOff_StartsSessionsWithoutALease()
    {
        await using EmbeddedKahuna node = await StartNodeAsync("lease-off");
        using KvTransactionsManager manager = NewManager(node, LeaseOptions with { TransactionClientLeaseMs = 0 });

        KvTransaction tx = await manager.BeginAsync();

        Assert.That(SessionOf(node, tx)?.ClientLeaseMs, Is.Zero);
        await manager.RollbackAsync(tx);
    }
}
