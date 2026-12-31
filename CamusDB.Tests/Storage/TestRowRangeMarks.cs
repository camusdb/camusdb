/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Linq;

using NUnit.Framework;

using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Tests.Storage;

/// <summary>Where <see cref="RowRangeMarks"/> cuts a table, for rows counted one by one and in batches.</summary>
[TestFixture]
internal sealed class TestRowRangeMarks
{
    private const int Range = RowRangeMarks.RowsPerRange;

    private static ObjectIdValue Id(int row) => new(0, 0, row);

    [TestCase(0, 0)]
    [TestCase(1, 0)]
    [TestCase(Range, 0)]
    [TestCase(Range + 1, 1)]
    [TestCase(3 * Range, 2)]
    [TestCase(3 * Range + 1, 3)]
    public void RowsCountedOneByOne_AreCutAtEachFullRange(int rows, int cuts)
    {
        RowRangeMarks marks = new();
        for (int row = 0; row < rows; row++)
            marks.Add(Id(row), 1);

        Assert.That(marks.ToCuts(), Is.EqualTo(Enumerable.Range(1, cuts).Select(cut => Id(cut * Range))));
    }

    [Test]
    public void RowsCountedInBatches_AreCutBetweenBatches()
    {
        const int batch = 300;
        RowRangeMarks marks = new();

        for (int row = 0; row < 4 * Range; row += batch)
            marks.Add(Id(row), batch);

        ObjectIdValue[] cuts = marks.ToCuts();
        Assert.That(cuts, Has.Length.EqualTo(3));

        for (int i = 0; i < cuts.Length; i++)
        {
            int start = i == 0 ? 0 : cuts[i - 1].c;
            Assert.That(cuts[i].c - start, Is.InRange(Range, Range + batch - 1));
            Assert.That(cuts[i].c % batch, Is.Zero, "a cut is the first row of a batch");
        }
    }

    /// <summary>A table of any size keeps a bounded number of cuts; the ranges get longer.</summary>
    [Test]
    public void TableWithMoreRangesThanTheLimit_GetsLongerRanges()
    {
        const int ranges = 3 * RowRangeMarks.MaxCuts;
        RowRangeMarks marks = new();

        for (int range = 0; range < ranges; range++)
            marks.Add(Id(range), Range);

        ObjectIdValue[] cuts = marks.ToCuts();
        Assert.That(cuts.Length, Is.InRange(RowRangeMarks.MaxCuts / 2, RowRangeMarks.MaxCuts));

        int[] steps = [.. cuts.Zip(cuts.Skip(1), (low, high) => high.c - low.c)];
        Assert.That(steps.Min(), Is.GreaterThan(0), "the cuts ascend");
        Assert.That(steps.Max(), Is.LessThanOrEqualTo(8), "no range is much longer than the others");
    }
}
