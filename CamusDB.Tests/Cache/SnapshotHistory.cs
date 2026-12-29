/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using NUnit.Framework;
using Kommander.Time;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The commits of one row by one writer, and the reads of that row at a snapshot by many readers. A read
/// is right when it shows the value of the latest commit at or below its snapshot. A read that did not wait
/// for a commit in progress, and a commit that took a time below a read that already ran, both break that.
/// </summary>
internal sealed class SnapshotHistory
{
    private readonly List<(HLCTimestamp Snapshot, long Value)> reads = [];

    /// <summary>The commit time and the value of each write, added by the writer in commit order.</summary>
    public List<(HLCTimestamp Commit, long Value)> Commits { get; } = [];

    public void AddRead(HLCTimestamp snapshot, long value)
    {
        lock (reads)
            reads.Add((snapshot, value));
    }

    /// <summary>Call it after the writer and every reader ended.</summary>
    public void AssertEveryReadShowsTheLatestCommit()
    {
        Assert.That(Commits.Select(c => c.Commit), Is.Ordered, "one writer commits in the order of the commit times");

        List<string> wrong = [];

        foreach ((HLCTimestamp snapshot, long value) in reads)
        {
            long expected = Commits.Last(c => c.Commit <= snapshot).Value;

            if (value != expected)
                wrong.Add($"at {snapshot}: {value}, expected {expected}");
        }

        Assert.That(wrong, Is.Empty);
        Assert.That(reads.Select(r => r.Value).Distinct().Count(), Is.GreaterThan(Commits.Count / 10),
            "the reads must run beside the commits, or the history proves nothing");
    }
}
