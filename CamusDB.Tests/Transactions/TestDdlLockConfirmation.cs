/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kahuna.Shared.Locks;

using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.Storage.Kv;
using CamusDB.Tests.Storage;

namespace CamusDB.Tests.Transactions;

/// <summary>
/// A holder of the DDL lock asks Kahuna to confirm the lock before every step that only the holder may do.
/// Each confirmation extends the lease, which is a replicated write. An answer that says nothing about the
/// holder (a wait for replication, no confirmed leader, no response, a thrown call) must not read as a lost
/// lock: the statement of a transaction that holds the lock would be refused. Only another owner, a missing
/// lock or a busy lock is a lost lock.
/// </summary>
[TestFixture]
public sealed class TestDdlLockConfirmation
{
    /// <summary>
    /// Wraps a real node. The first <see cref="Scripted"/> extensions of a lock get the answer of
    /// <see cref="Answer"/>, or throw when it returns null; the ones after them go to the node.
    /// </summary>
    private sealed class ScriptedLockKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        internal int Scripted;

        internal Func<LockResponseType?> Answer = static () => LockResponseType.MustRetry;

        internal int Extensions;

        public override Task<(LockResponseType, long)> LocateAndTryExtendLock(
            string resource, byte[] owner, int expiresMs, LockDurability durability, CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref Extensions) > Scripted)
                return base.LocateAndTryExtendLock(resource, owner, expiresMs, durability, cancellationToken);

            return Answer() is { } answer
                ? Task.FromResult((answer, 0L))
                : Task.FromException<(LockResponseType, long)>(new KahunaServerException("the extension was not answered"));
        }
    }

    private static async Task<(EmbeddedKahuna node, ScriptedLockKahuna kahuna, TransactionalDdlLock held)> AcquireAsync(string tag)
    {
        EmbeddedKahuna node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync($"{tag}/warmup", CancellationToken.None);

        ScriptedLockKahuna kahuna = new(node.Kahuna);

        TransactionalDdlLock? held = await TransactionalDdlLock.TryAcquireAsync(kahuna, $"{tag}/meta/ddllock", logger: null);
        Assert.IsNotNull(held, "the lock is free");

        return (node, kahuna, held!);
    }

    /// <summary>
    /// Fifteen answers in a row say nothing about the holder, more than the ten attempts that a confirmation
    /// once made before it gave the lock up. The lock is confirmed when the sixteenth is answered.
    /// </summary>
    [TestCase(LockResponseType.MustRetry)]
    [TestCase(LockResponseType.WaitingForReplication)]
    [TestCase(LockResponseType.Errored)]
    [TestCase(null)]
    [NonParallelizable]
    public async Task AnswersThatSayNothingAboutTheHolder_AreAskedAgain_AndTheLockIsConfirmed(LockResponseType? answer)
    {
        (EmbeddedKahuna node, ScriptedLockKahuna kahuna, TransactionalDdlLock held) = await AcquireAsync("LC-01");
        await using EmbeddedKahuna __ = node;
        await using TransactionalDdlLock ___ = held;

        kahuna.Scripted = 15;
        kahuna.Answer = () => answer;

        Assert.IsTrue(await held.ConfirmHeldAsync());
        Assert.AreEqual(16, kahuna.Extensions);
        Assert.IsFalse(held.IsLost);
        Assert.IsTrue(held.IsHeld);
    }

    [Test]
    [NonParallelizable]
    public async Task NoAnswerForTheWholeWait_IsNotConfirmed_AndTheLockIsNotMarkedLost()
    {
        (EmbeddedKahuna node, ScriptedLockKahuna kahuna, TransactionalDdlLock held) = await AcquireAsync("LC-02");
        await using EmbeddedKahuna __ = node;
        await using TransactionalDdlLock ___ = held;

        kahuna.Scripted = int.MaxValue;

        Assert.IsFalse(await held.ConfirmHeldAsync(waitMs: 300));
        Assert.IsFalse(held.IsLost, "no answer is not a lost lock");
        Assert.Greater(kahuna.Extensions, 3);

        // The node answers again, and the same holder is confirmed.
        kahuna.Scripted = 0;
        Assert.IsTrue(await held.ConfirmHeldAsync());
    }

    [TestCase(LockResponseType.InvalidOwner)]
    [TestCase(LockResponseType.LockDoesNotExist)]
    [TestCase(LockResponseType.Busy)]
    [NonParallelizable]
    public async Task AnAnswerThatNamesAnotherHolderOrNoLock_IsALostLock_AtOnce(LockResponseType answer)
    {
        (EmbeddedKahuna node, ScriptedLockKahuna kahuna, TransactionalDdlLock held) = await AcquireAsync("LC-03");
        await using EmbeddedKahuna __ = node;
        await using TransactionalDdlLock ___ = held;

        kahuna.Scripted = int.MaxValue;
        kahuna.Answer = () => answer;

        Assert.IsFalse(await held.ConfirmHeldAsync());
        Assert.AreEqual(1, kahuna.Extensions);
        Assert.IsTrue(held.IsLost);

        // A lost lock is not asked about again.
        Assert.IsFalse(await held.ConfirmHeldAsync());
        Assert.AreEqual(1, kahuna.Extensions);
    }

    [Test]
    [NonParallelizable]
    public async Task AReleasedLock_IsNotConfirmed_AndSendsNothing()
    {
        (EmbeddedKahuna node, ScriptedLockKahuna kahuna, TransactionalDdlLock held) = await AcquireAsync("LC-04");
        await using EmbeddedKahuna __ = node;

        await held.ReleaseAsync();

        Assert.IsFalse(await held.ConfirmHeldAsync());
        Assert.AreEqual(0, kahuna.Extensions);
    }
}
