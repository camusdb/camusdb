/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// Collects row ids that cut a table into ranges of about <see cref="RowsPerRange"/> rows while a scan reads
/// the whole table in row-id order. The next full scan reads those ranges at the same time.
///
/// <para>The cuts come from the rows because the row-id space gives no useful ones: an id starts with its
/// creation time in seconds, so a bulk load puts a whole table into a few seconds of a 32-bit range, and equal
/// steps over that range leave nearly every row in one of them.</para>
///
/// <para>Any set of ascending cuts divides the table with no gap and no overlap, so old cuts are never wrong.
/// Rows added or deleted since only make the ranges uneven, and each full scan replaces the cuts.</para>
///
/// <para>Not thread-safe. One scan owns one instance and publishes the result of <see cref="ToCuts"/>.</para>
/// </summary>
internal sealed class RowRangeMarks
{
    /// <summary>
    /// Rows per range: eight Kahuna scan pages. A range costs one seek and one leadership check, which is about
    /// 2% of the time to read this many small rows.
    /// </summary>
    internal const int RowsPerRange = 8 * KvStoreConstants.DefaultPageSize;

    /// <summary>
    /// Most cuts kept for one table, about 800 KB of row ids. Past it every second cut is dropped and the ranges
    /// become twice as long.
    /// </summary>
    internal const int MaxCuts = 65_536;

    private readonly List<ObjectIdValue> cuts = [];

    private long rowsPerRange = RowsPerRange;

    private long rowsInRange;

    /// <summary>
    /// Counts <paramref name="rows"/> rows, of which <paramref name="firstRowId"/> is the lowest. Call it in
    /// row-id order.
    /// </summary>
    internal void Add(ObjectIdValue firstRowId, int rows)
    {
        if (rowsInRange >= rowsPerRange)
        {
            if (cuts.Count == MaxCuts)
                Halve();

            cuts.Add(firstRowId);
            rowsInRange = 0;
        }

        rowsInRange += rows;
    }

    /// <summary>The first row id of each range after the first one. Empty for a table of one range.</summary>
    internal ObjectIdValue[] ToCuts() => cuts.Count == 0 ? [] : [.. cuts];

    private void Halve()
    {
        int kept = 0;
        for (int i = 1; i < cuts.Count; i += 2)
            cuts[kept++] = cuts[i];

        cuts.RemoveRange(kept, cuts.Count - kept);
        rowsPerRange *= 2;
    }
}

/// <summary>
/// A full table scan divided into ranges: <paramref name="Cuts"/> holds the first row id of each range after
/// the first, and every range reads at <paramref name="View"/>. See
/// <see cref="KvTableStore.TrySplitRowScanAsync"/>.
/// </summary>
internal sealed record RowRangeSplit(ObjectIdValue[] Cuts, KvReadView View);
