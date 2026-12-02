/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// What a node reports to the schema ack gate, and what each gate asks of it.
///
/// <para>A node reports the version it applied at once, and reports a commit in flight that was planned
/// before that version as a write-shape fence on the tables the commit wrote. A commit whose coordinator
/// died and whose client never asks again keeps its fence until its session can no longer be alive. So
/// the rule these cases pin is that such a fence holds back the work that reads its table and nothing
/// else: the proposal of the next version, the abort of a pending change set and a change to another
/// table pass.</para>
/// </summary>
[TestFixture]
public sealed class TestSchemaAckScopes
{
    private static readonly TimeSpan NoLease = Timeout.InfiniteTimeSpan;
    private static readonly TimeSpan NoBackstop = Timeout.InfiniteTimeSpan;

    private static Func<IReadOnlyCollection<string>> Members(params string[] members) => () => members;

    private static SchemaAckReport Report(long applied, params SchemaWriteFence[] unsettled) => new(applied, unsettled);

    private static SchemaWriteFence Fence(long version, params string[] tableIds) => new(version, tableIds);

    // ── The report ───────────────────────────────────────────────────────────────────────────

    [Test]
    public void AReportBehindTheVersionSatisfiesNoScope()
    {
        SchemaAckReport report = Report(4);

        Assert.IsFalse(report.Satisfies(5, SchemaAckScope.Applied));
        Assert.IsFalse(report.Satisfies(5, SchemaAckScope.FenceOfVersion));
        Assert.IsFalse(report.Satisfies(5, SchemaAckScope.ForTables(["t1"])));
        Assert.IsFalse(report.Satisfies(5, SchemaAckScope.EveryFence));
    }

    [Test]
    public void AFenceThatWaitsNeverHoldsBackTheAppliedVersion()
    {
        SchemaAckReport report = Report(5, Fence(5, "t1"));

        Assert.IsTrue(report.Satisfies(5, SchemaAckScope.Applied));
        Assert.IsTrue(report.Satisfies(4, SchemaAckScope.Applied));
    }

    [Test]
    public void TheFenceOfTheVersionCountsForThatVersionOnly()
    {
        SchemaAckReport report = Report(7, Fence(5, "t1"));

        Assert.IsFalse(report.Satisfies(5, SchemaAckScope.FenceOfVersion));
        Assert.IsTrue(report.Satisfies(6, SchemaAckScope.FenceOfVersion), "an entry on another table has its own fence");
        Assert.IsTrue(report.Satisfies(7, SchemaAckScope.FenceOfVersion));
    }

    [Test]
    public void AFenceCountsForTheTablesItCovers_AtItsVersionAndLater()
    {
        SchemaAckReport report = Report(7, Fence(5, "t1", "t2"));

        Assert.IsFalse(report.Satisfies(5, SchemaAckScope.ForTables(["t1"])));
        Assert.IsFalse(report.Satisfies(7, SchemaAckScope.ForTables(["t3", "t2"])), "a later reader of the table still meets the commit");
        Assert.IsTrue(report.Satisfies(7, SchemaAckScope.ForTables(["t3"])));
        Assert.IsTrue(report.Satisfies(4, SchemaAckScope.ForTables(["t1"])), "a fence of a later version says nothing about an earlier one");
    }

    [Test]
    public void AFenceWithoutTableIdsCoversEveryTable()
    {
        SchemaAckReport report = Report(5, new SchemaWriteFence(5, null));

        Assert.IsFalse(report.Satisfies(5, SchemaAckScope.ForTables(["t9"])));
        Assert.IsTrue(report.Satisfies(5, SchemaAckScope.Applied));
    }

    [Test]
    public void TheDefaultScopeWaitsForEveryFenceAtOrBelowTheVersion()
    {
        SchemaAckReport report = Report(7, Fence(5, "t1"));

        Assert.AreEqual(SchemaAckScope.EveryFence, default(SchemaAckScope), "a gate that names no scope gets the strictest one");
        Assert.IsFalse(report.Satisfies(7, default));
        Assert.IsFalse(report.Satisfies(5, default));
        Assert.IsTrue(report.Satisfies(4, default));
    }

    [Test]
    public void TheSettledVersionStopsBelowTheFirstFenceThatWaits()
    {
        Assert.AreEqual(7, Report(7).SettledVersion);
        Assert.AreEqual(4, Report(7, Fence(6, "t2"), Fence(5, "t1")).SettledVersion);
    }

    // ── Reports of one node arrive in any order ──────────────────────────────────────────────

    [Test]
    public void TheHigherAppliedVersionIsTheNewerReport()
    {
        SchemaAckReport older = Report(5, Fence(5, "t1"));
        SchemaAckReport newer = Report(6, Fence(5, "t1"), Fence(6, "t2"));

        Assert.AreEqual(newer, SchemaAckReport.Merge(older, newer));
        Assert.AreEqual(newer, SchemaAckReport.Merge(newer, older));
    }

    [Test]
    public void AtOneAppliedVersion_AFenceThatEndedStaysEnded()
    {
        SchemaAckReport before = Report(6, Fence(5, "t1"), Fence(6, "t2"));
        SchemaAckReport after = Report(6, Fence(6, "t2"));
        SchemaAckReport last = Report(6);

        foreach ((SchemaAckReport known, SchemaAckReport arrived) in new[] { (before, after), (after, before) })
        {
            SchemaAckReport merged = SchemaAckReport.Merge(known, arrived);

            Assert.AreEqual(6, merged.AppliedVersion);
            Assert.AreEqual(1, merged.UnsettledFences.Count);
            Assert.AreEqual(6, merged.UnsettledFences[0].Version);
        }

        Assert.AreEqual(0, SchemaAckReport.Merge(before, last).UnsettledFences.Count);
        Assert.AreEqual(0, SchemaAckReport.Merge(last, before).UnsettledFences.Count, "a pushed report that arrives late brings no fence back");
    }

    // ── The gate ─────────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// The case of the pending change set that stayed pending: one node holds a commit with no outcome on
    /// a table. The proposal of the next version, which is how a change set is aborted or published, must
    /// pass at once; the gates that read the table must not.
    /// </summary>
    [Test]
    public async Task AFenceOnOneNodeHoldsBackTheReadersOfItsTableAndNothingElse()
    {
        SchemaAckTracker tracker = new();
        tracker.RecordApplied("db", "A", Report(8));
        tracker.RecordApplied("db", "B", Report(8, Fence(8, "busy")));

        Func<IReadOnlyCollection<string>> members = Members("A", "B");
        TimeSpan brief = TimeSpan.FromMilliseconds(300);

        Assert.AreEqual(SchemaAckOutcome.FullConvergence, await tracker.WaitForAllLiveAsync(
            "db", 8, brief, members, NoLease, NoBackstop, CancellationToken.None, SchemaAckScope.Applied));

        Assert.AreEqual(SchemaAckOutcome.FullConvergence, await tracker.WaitForAllLiveAsync(
            "db", 8, brief, members, NoLease, NoBackstop, CancellationToken.None, SchemaAckScope.ForTables(["calm"])));

        Assert.AreEqual(SchemaAckOutcome.Timeout, await tracker.WaitForAllLiveAsync(
            "db", 8, brief, members, NoLease, NoBackstop, CancellationToken.None, SchemaAckScope.ForTables(["busy"])));

        Assert.AreEqual(SchemaAckOutcome.Timeout, await tracker.WaitForAllLiveAsync(
            "db", 8, brief, members, NoLease, NoBackstop, CancellationToken.None, SchemaAckScope.FenceOfVersion));

        Assert.AreEqual(SchemaAckOutcome.Timeout, await tracker.WaitForAllLiveAsync(
            "db", 8, brief, members, NoLease, NoBackstop, CancellationToken.None));

        CollectionAssert.AreEqual(new[] { "B" }, tracker.GetLaggingNodes("db", 8, members(), SchemaAckScope.ForTables(["busy"])));
        CollectionAssert.IsEmpty(tracker.GetLaggingNodes("db", 8, members(), SchemaAckScope.Applied));
    }

    [Test]
    public async Task AGateOnATableWakesWhenItsFenceEnds()
    {
        SchemaAckTracker tracker = new();
        tracker.RecordApplied("db", "A", Report(8));
        tracker.RecordApplied("db", "B", Report(8, Fence(8, "busy")));

        Task<SchemaAckOutcome> gate = tracker.WaitForAllLiveAsync(
            "db", 8, TimeSpan.FromSeconds(30), Members("A", "B"), NoLease, NoBackstop, CancellationToken.None,
            SchemaAckScope.ForTables(["busy"]));

        Assert.AreNotSame(gate, await Task.WhenAny(gate, Task.Delay(200)), "the fence still waits");

        tracker.RecordApplied("db", "B", Report(8));

        Assert.AreEqual(SchemaAckOutcome.FullConvergence, await gate.WaitAsync(TimeSpan.FromSeconds(5)));

        // The first report, sent again by a retry that was still on its way.
        tracker.RecordApplied("db", "B", Report(8, Fence(8, "busy")));

        Assert.AreEqual(SchemaAckOutcome.FullConvergence, await tracker.WaitForAllLiveAsync(
            "db", 8, TimeSpan.FromMilliseconds(300), Members("A", "B"), NoLease, NoBackstop, CancellationToken.None,
            SchemaAckScope.ForTables(["busy"])));
    }

    /// <summary>The quorum backstop counts a node whose fence waits as one that has not acked.</summary>
    [Test]
    public async Task TheQuorumBackstopCountsOnlyNodesThatSatisfyTheScope()
    {
        SchemaAckTracker tracker = new();
        tracker.RecordApplied("db", "A", Report(8));
        tracker.RecordApplied("db", "B", Report(8, Fence(8, "busy")));
        tracker.RecordApplied("db", "C", Report(8, Fence(8, "busy")));

        Func<IReadOnlyCollection<string>> members = Members("A", "B", "C");

        Assert.AreEqual(SchemaAckOutcome.Timeout, await tracker.WaitForAllLiveAsync(
            "db", 8, TimeSpan.FromMilliseconds(400), members, NoLease, TimeSpan.FromMilliseconds(50), CancellationToken.None,
            SchemaAckScope.FenceOfVersion));

        tracker.RecordApplied("db", "C", Report(8));

        Assert.AreEqual(SchemaAckOutcome.QuorumBackstop, await tracker.WaitForAllLiveAsync(
            "db", 8, TimeSpan.FromSeconds(5), members, NoLease, TimeSpan.FromMilliseconds(50), CancellationToken.None,
            SchemaAckScope.FenceOfVersion));
    }

    // ── The wire ─────────────────────────────────────────────────────────────────────────────

    [Test]
    public void AMessageOfANodeThatPredatesTheReportIsReadAsSettled()
    {
        SchemaAckReport report = SchemaAckWire.Read(settledVersion: 6, appliedVersion: null, fences: null);

        Assert.AreEqual(6, report.AppliedVersion);
        Assert.AreEqual(0, report.UnsettledFences.Count);
    }

    [Test]
    public void AReportSurvivesTheWire_AndItsOldFieldCarriesTheSettledVersion()
    {
        SchemaAckReport sent = Report(7, Fence(5, "t1", "t2"), new SchemaWriteFence(7, null));

        List<SchemaWriteFenceMessage>? messages = SchemaAckWire.ToMessages(sent.UnsettledFences);
        SchemaAckReport read = SchemaAckWire.Read(sent.SettledVersion, sent.AppliedVersion, messages);

        Assert.AreEqual(4, sent.SettledVersion, "a node that reads only the old field must keep waiting");
        Assert.AreEqual(7, read.AppliedVersion);
        Assert.AreEqual(2, read.UnsettledFences.Count);
        CollectionAssert.AreEqual(new[] { "t1", "t2" }, read.UnsettledFences[0].TableIds);
        Assert.IsNull(read.UnsettledFences[1].TableIds);
        Assert.IsNull(SchemaAckWire.ToMessages([]), "a report with no fence sends no list");
    }
}
