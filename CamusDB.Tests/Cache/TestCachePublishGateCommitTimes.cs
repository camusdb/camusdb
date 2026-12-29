/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;
using Kommander.Time;
using CamusDB.Core.Cache;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The commit time rule of <see cref="CachePublishGate"/>: a result read at a snapshot is stored only when
/// no fenced write of its keyspaces has a commit time above that snapshot.
/// </summary>
[TestFixture]
public sealed class TestCachePublishGateCommitTimes
{
    private const string Orders = "db:orders|r";

    private const string Refunds = "db:refunds|r";

    private static HLCTimestamp At(long time) => new(1, time, 0);

    private static bool TryPublish(CachePublishGate gate, CacheGenerationToken token)
    {
        bool stored = false;
        bool permitted = gate.TryPublishUnderGeneration(token, () => stored = true);

        Assert.That(stored, Is.EqualTo(permitted), "the store action runs only when the gate permits the publish");
        Assert.That(gate.CanPublish(token), Is.EqualTo(permitted), "the advisory check follows the same rule");
        return permitted;
    }

    private static void Commit(CachePublishGate gate, string keyspace, HLCTimestamp commit)
    {
        gate.MarkWriteInFlight([keyspace]);
        gate.CommitWrite([keyspace], commit);
    }

    [TestCase(101, false, TestName = "ACommitAboveTheSnapshot_BeforeTheToken_RefusesThePublish")]
    [TestCase(100, true, TestName = "ACommitAtTheSnapshot_BeforeTheToken_PermitsThePublish")]
    [TestCase(99, true, TestName = "ACommitBelowTheSnapshot_BeforeTheToken_PermitsThePublish")]
    public void CommitBeforeTheToken(long commit, bool permitted)
    {
        CachePublishGate gate = new();
        Commit(gate, Orders, At(commit));

        Assert.That(TryPublish(gate, gate.SnapshotGenerations([Orders], At(100))), Is.EqualTo(permitted));
    }

    [TestCase(150)]
    [TestCase(50)]
    public void ACommitAfterTheToken_RefusesThePublish_WhateverItsTime(long commit)
    {
        CachePublishGate gate = new();
        CacheGenerationToken token = gate.SnapshotGenerations([Orders], At(100));
        Commit(gate, Orders, At(commit));

        Assert.That(TryPublish(gate, token), Is.False);
    }

    [Test]
    public void CommitsThatReachTheGateOutOfOrder_KeepTheHighestTime()
    {
        CachePublishGate gate = new();
        Commit(gate, Orders, At(200));
        Commit(gate, Orders, At(120));

        Assert.That(TryPublish(gate, gate.SnapshotGenerations([Orders], At(150))), Is.False);
        Assert.That(TryPublish(gate, gate.SnapshotGenerations([Orders], At(200))), Is.True);
    }

    [Test]
    public void AWriteWithAnUnknownOutcome_RefusesTheSnapshotsFromBeforeIt()
    {
        CachePublishGate gate = new();
        gate.MarkWriteInFlight([Orders]);
        gate.FenceAndInvalidate([Orders], At(130));

        Assert.That(TryPublish(gate, gate.SnapshotGenerations([Orders], At(129))), Is.False);
        Assert.That(TryPublish(gate, gate.SnapshotGenerations([Orders], At(131))), Is.True);
    }

    [Test]
    public void AnAbortedWrite_ChangesNothing()
    {
        CachePublishGate gate = new();
        gate.MarkWriteInFlight([Orders]);
        gate.AbortWrite([Orders]);

        Assert.That(TryPublish(gate, gate.SnapshotGenerations([Orders], At(1))), Is.True);
    }

    [Test]
    public void EveryKeyspaceOfTheToken_IsCompared()
    {
        CachePublishGate gate = new();
        Commit(gate, Refunds, At(120));

        Assert.That(TryPublish(gate, gate.SnapshotGenerations([Orders, Refunds], At(110))), Is.False);
        Assert.That(TryPublish(gate, gate.SnapshotGenerations([Orders], At(110))), Is.True);
    }

    [Test]
    public void AQueryOfTheLatestValues_IsJudgedByTheGenerationOnly()
    {
        CachePublishGate gate = new();
        Commit(gate, Orders, At(500));

        CacheGenerationToken token = gate.SnapshotGenerations([Orders]);
        Assert.That(TryPublish(gate, token), Is.True);

        Commit(gate, Orders, At(501));
        Assert.That(TryPublish(gate, token), Is.False);
    }
}
