/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander.Time;

namespace CamusDB.Core.Cache.Cluster;

/// <summary>One write that a watch reported.</summary>
/// <param name="Key">The key that changed.</param>
/// <param name="CommitTime">
/// The commit time of its transaction. An entry with a snapshot at or above it holds the write.
/// </param>
internal readonly record struct WatchedWrite(string Key, HLCTimestamp CommitTime)
{
    /// <summary>
    /// The order that makes the eviction of a batch cheap: the keys of one bucket stand together, and the latest write
    /// of a key comes first.
    /// </summary>
    internal static int CompareForEviction(WatchedWrite left, WatchedWrite right)
    {
        int byKey = string.CompareOrdinal(left.Key, right.Key);
        return byKey != 0 ? byKey : right.CommitTime.CompareTo(left.CommitTime);
    }
}
