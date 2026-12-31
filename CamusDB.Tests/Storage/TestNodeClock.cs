/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Text.RegularExpressions;
using System.Threading;

using Microsoft.Extensions.Logging;

using NUnit.Framework;

using CamusDB.Core.Diagnostics;
using CamusDB.Core.Storage.Kv;

using Kommander.Time;

namespace CamusDB.Tests.Storage;

/// <summary>
/// The limit on how far the timestamp of another node can move the clock of this node, on a clock whose
/// physical time the test sets.
/// </summary>
[TestFixture]
public sealed class TestNodeClock
{
    private const string Source = ServerDiagnostics.Tags.ClockSource.CommitAnswer;

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(15);

    private long physicalTime = 1_000_000;

    private bool suspended;

    private HybridLogicalClock hlc = null!;

    private NodeClock clock = null!;

    [SetUp]
    public void CreateClock()
    {
        physicalTime = 1_000_000;
        suspended = false;
        hlc = new HybridLogicalClock(() => physicalTime);
        clock = new NodeClock(hlc, nodeId: 1, Limit, () => suspended);
    }

    private HLCTimestamp Ahead(long milliseconds) => new(2, physicalTime + milliseconds, 3);

    [TestCase(-60_000)]
    [TestCase(0)]
    [TestCase(10_000)]
    [TestCase(15_000)]
    public void ATimestampWithinTheLimit_MovesTheClockPastIt(long lead)
    {
        HLCTimestamp received = Ahead(lead);

        Assert.That(clock.TryMerge(received, Source, out HLCTimestamp merged), Is.True);
        Assert.That(merged > received, Is.True, $"{merged} must be later than {received}");
        Assert.That(clock.IsBehind(received), Is.False);
        Assert.That(hlc.LeadMs, Is.EqualTo(Math.Max(0, lead)));
    }

    [TestCase(15_001)]
    [TestCase(60_000)]
    [TestCase(30L * 24 * 60 * 60 * 1000)]
    public void ATimestampPastTheLimit_ChangesNothing_UntilRealTimeIsWithinTheLimitOfIt(long lead)
    {
        HLCTimestamp before = clock.Now();
        HLCTimestamp received = Ahead(lead);

        Assert.That(clock.TryMerge(received, Source, out HLCTimestamp merged), Is.False);
        Assert.That(merged.IsNull(), Is.True);
        Assert.That(hlc.LeadMs, Is.Zero);
        Assert.That(clock.IsBehind(received), Is.True);
        Assert.That(clock.Now(), Is.EqualTo(new HLCTimestamp(before.N, before.L, before.C + 1)), "the clock kept its value");

        physicalTime = received.L - (long)Limit.TotalMilliseconds;

        Assert.That(clock.TryMerge(received, Source, out merged), Is.True);
        Assert.That(merged > received, Is.True);
    }

    /// <summary>
    /// The reference is the wall clock. Timestamps that are each a little ahead of the clock cannot move it step by
    /// step past the limit.
    /// </summary>
    [Test]
    public void RepeatedTimestamps_CannotMoveTheClockPastTheLimit()
    {
        int refused = 0;

        for (int i = 0; i < 50; i++)
        {
            if (!clock.TryMerge(clock.Now() + 4_000, Source, out _))
                refused++;
        }

        Assert.That(refused, Is.GreaterThan(40));
        Assert.That(hlc.LeadMs, Is.LessThanOrEqualTo((long)Limit.TotalMilliseconds));
    }

    /// <summary>A clock that already leads by more than the limit takes each timestamp that it passed.</summary>
    [Test]
    public void ATimestampThatTheClockPassed_IsAccepted_WhateverTheWallClockSays()
    {
        hlc.ReceiveEvent(1, Ahead(60_000));

        Assert.That(clock.TryMerge(Ahead(59_000), Source, out _), Is.True);
        Assert.That(clock.TryMerge(Ahead(61_000), Source, out _), Is.False);
    }

    /// <summary>
    /// Raft suspends the limit while the log of the node holds timestamps past it. The rest of the cluster then sends
    /// such timestamps too.
    /// </summary>
    [Test]
    public void WhileRaftSuspendsTheLimit_EveryTimestampIsAccepted()
    {
        suspended = true;
        HLCTimestamp received = Ahead(60_000);

        Assert.That(clock.TryMerge(received, Source, out HLCTimestamp merged), Is.True);
        Assert.That(merged > received, Is.True);
    }

    [Test]
    public void ALimitOfZero_AcceptsEveryTimestamp()
    {
        NodeClock unlimited = new(hlc, nodeId: 1, TimeSpan.Zero);
        HLCTimestamp received = Ahead(60_000);

        Assert.That(unlimited.TryMerge(received, Source, out HLCTimestamp merged), Is.True);
        Assert.That(merged > received, Is.True);
    }

    /// <summary>A commit that is already durable calls the merge, so no timestamp may make it throw.</summary>
    [TestCase(0L)]
    [TestCase(-5L)]
    public void ATimestampWithNoTime_IsALocalEvent(long time)
    {
        HLCTimestamp before = clock.Now();

        Assert.That(clock.TryMerge(new HLCTimestamp(2, time, 7), Source, out HLCTimestamp merged), Is.True);
        Assert.That(merged > before, Is.True);
        Assert.That(hlc.LeadMs, Is.Zero);
    }

    /// <summary>
    /// The warning names what an operator needs to find the wrong clock, and a stream of refused timestamps writes one
    /// line per second.
    /// </summary>
    [Test]
    public void ARefusal_IsLoggedAtMostOncePerSecond()
    {
        CapturingLogger logger = new();
        NodeClock logging = new(hlc, nodeId: 1, Limit, logger: logger);
        HLCTimestamp received = Ahead(60_000);

        for (int i = 0; i < 100; i++)
            Assert.That(logging.TryMerge(received, Source, out _), Is.False);

        Assert.That(logger.Lines, Has.Count.EqualTo(1));
        Assert.That(logger.Lines[0], Does.Contain(received.ToString()));
        Assert.That(logger.Lines[0], Does.Contain(Source));
        Assert.That(logger.Lines[0], Does.Contain("60000 ms ahead"));
        Assert.That(logger.Lines[0], Does.Contain("the limit is 15000 ms"));

        Thread.Sleep(1_100);
        logging.TryMerge(received, Source, out _);
        Assert.That(logger.Lines, Has.Count.EqualTo(2));
    }

    private sealed class CapturingLogger : ILogger
    {
        internal readonly List<string> Lines = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Lines.Add(formatter(state, exception));
    }

    /// <summary>
    /// Every merge goes through <see cref="NodeClock"/>. A direct call of the clock's own receive methods either has no
    /// limit or leaves out the suspension, the counter and the log.
    /// </summary>
    [Test]
    public void OnlyTheNodeClock_MergesATimestampIntoTheClock()
    {
        string root = FindRepositoryRoot();
        Regex receive = new(@"\.(Try)?ReceiveEvent\s*\(", RegexOptions.Compiled);
        List<string> direct = [];
        int inNodeClock = 0;

        foreach (string project in new[] { "CamusDB.Core", "CamusDB" })
        {
            foreach (string path in Directory.EnumerateFiles(Path.Combine(root, project), "*.cs", SearchOption.AllDirectories))
            {
                if (path.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}") ||
                    path.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}"))
                    continue;

                string[] lines = File.ReadAllLines(path);

                for (int i = 0; i < lines.Length; i++)
                {
                    if (lines[i].TrimStart().StartsWith("//", StringComparison.Ordinal) || !receive.IsMatch(lines[i]))
                        continue;

                    if (Path.GetFileName(path) == "NodeClock.cs")
                        inNodeClock++;
                    else
                        direct.Add($"{Path.GetRelativePath(root, path)}:{i + 1}");
                }
            }
        }

        Assert.That(inNodeClock, Is.EqualTo(2), "the scan no longer finds the calls of NodeClock, so its pattern does not match the code");
        Assert.That(direct, Is.Empty, "merge the timestamp through EmbeddedKahuna.Clock, which applies the clock offset limit");
    }

    private static string FindRepositoryRoot()
    {
        DirectoryInfo? dir = new(TestContext.CurrentContext.TestDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "CamusDB.sln")))
            dir = dir.Parent;

        Assert.That(dir, Is.Not.Null, "could not locate the repository root");
        return dir!.FullName;
    }
}
