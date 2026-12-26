/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Statistics.Models;

namespace CamusDB.Core.Statistics;

/// <summary>
/// The counters that row changes move in a table's statistics: rows, mutations since the last
/// <c>ANALYZE</c>, and entries per index. Immutable. The same shape holds a total and a signed change,
/// because every node of a cluster adds its own change to one stored total.
///
/// <para>The arithmetic keeps negative results. A node that deletes rows another node inserted has a
/// change below zero, and a floor in the middle of a calculation loses a part of it. Only a value that
/// is stored or shown is floored (<see cref="FlooredAtZero"/>).</para>
/// </summary>
internal sealed class TableCounters
{
    private static readonly Dictionary<string, long> NoIndexes = new(StringComparer.Ordinal);

    internal static readonly TableCounters Zero = new(0, 0, NoIndexes);

    internal long Rows { get; }

    internal long Mutations { get; }

    /// <summary>Entries per index name. The dictionary is never changed after construction.</summary>
    internal Dictionary<string, long> IndexEntries { get; }

    internal TableCounters(long rows, long mutations, Dictionary<string, long> indexEntries)
    {
        Rows = rows;
        Mutations = mutations;
        IndexEntries = indexEntries;
    }

    /// <summary>
    /// The counters of a stored blob. A value below zero means "never recorded" there and counts as zero.
    /// </summary>
    internal static TableCounters Of(TableStatistics stored)
    {
        Dictionary<string, long> indexEntries = NoIndexes;

        if (stored.IndexEntryCounts is { Count: > 0 } counts)
        {
            indexEntries = new Dictionary<string, long>(counts.Count, StringComparer.Ordinal);
            foreach (KeyValuePair<string, long> kv in counts)
                indexEntries[kv.Key] = Math.Max(0, kv.Value);
        }

        return new(Math.Max(0, stored.RowCount), Math.Max(0, stored.MutationsSinceAnalyze), indexEntries);
    }

    internal long EntriesOf(string indexName) => IndexEntries.GetValueOrDefault(indexName);

    /// <summary>The sum, with every index that one of the two names.</summary>
    internal TableCounters Plus(TableCounters other)
    {
        Dictionary<string, long> indexEntries = new(IndexEntries, StringComparer.Ordinal);
        foreach (KeyValuePair<string, long> kv in other.IndexEntries)
            indexEntries[kv.Key] = indexEntries.GetValueOrDefault(kv.Key) + kv.Value;

        return new(Rows + other.Rows, Mutations + other.Mutations, indexEntries);
    }

    /// <summary>
    /// The difference. It names an index only when its value is not zero, so a node that has no new
    /// change for a dropped index does not put the name back into the stored blob.
    /// </summary>
    internal TableCounters Minus(TableCounters other)
    {
        Dictionary<string, long> indexEntries = new(StringComparer.Ordinal);

        foreach (KeyValuePair<string, long> kv in IndexEntries)
        {
            long difference = kv.Value - other.EntriesOf(kv.Key);
            if (difference != 0)
                indexEntries[kv.Key] = difference;
        }

        foreach (KeyValuePair<string, long> kv in other.IndexEntries)
        {
            if (kv.Value != 0 && !IndexEntries.ContainsKey(kv.Key))
                indexEntries[kv.Key] = -kv.Value;
        }

        return new(Rows - other.Rows, Mutations - other.Mutations, indexEntries);
    }

    /// <summary>Each counter times <paramref name="share"/>, rounded.</summary>
    internal TableCounters Scaled(double share)
    {
        Dictionary<string, long> indexEntries = new(IndexEntries.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, long> kv in IndexEntries)
            indexEntries[kv.Key] = Scale(kv.Value);

        return new(Scale(Rows), Scale(Mutations), indexEntries);

        long Scale(long value) => (long)Math.Round(value * share);
    }

    /// <summary>The counters with every value below zero replaced by zero, for a value that is stored or shown.</summary>
    internal TableCounters FlooredAtZero()
    {
        Dictionary<string, long> indexEntries = new(IndexEntries.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, long> kv in IndexEntries)
            indexEntries[kv.Key] = Math.Max(0, kv.Value);

        return new(Math.Max(0, Rows), Math.Max(0, Mutations), indexEntries);
    }
}

/// <summary>
/// The point where one node's counters of a table last met the stored blob: the values the blob held
/// (<see cref="Stored"/>) and the part of the node's own changes that is inside them
/// (<see cref="OwnIncluded"/>). The node's view is <c>Stored + own changes − OwnIncluded</c>, and
/// <c>own changes − OwnIncluded</c> is what a flush still has to add to the blob.
///
/// <para>Immutable, and replaced as a whole. Row changes only touch the node's own counters, so a
/// statement that commits while a flush or a refresh takes over new stored values is neither lost nor
/// counted twice, and a reader never sees a new total with an old baseline.</para>
/// </summary>
internal sealed class SyncedCounters
{
    internal static readonly SyncedCounters None = new(TableCounters.Zero, TableCounters.Zero);

    internal TableCounters Stored { get; }

    internal TableCounters OwnIncluded { get; }

    internal SyncedCounters(TableCounters stored, TableCounters ownIncluded)
    {
        Stored = stored;
        OwnIncluded = ownIncluded;
    }

    /// <summary>
    /// What the changes of the other nodes put into the view of this node. A flush of this node's own
    /// changes leaves it as it is, so the difference between two of these values is the work of the
    /// others alone.
    /// </summary>
    internal TableCounters OthersPart() => Stored.Minus(OwnIncluded);
}
