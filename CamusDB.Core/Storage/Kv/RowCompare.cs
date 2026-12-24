/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// The condition of one attempt of <see cref="KvComparedRowWriter"/>: the row is written only when its
/// committed revision is still <see cref="Revision"/>, the one the attempt read. The batched set reports a
/// refusal in <see cref="RowChanged"/>, and then nothing of the batch is staged. One attempt uses one
/// instance; it is not thread-safe.
/// </summary>
/// <param name="key">The row's KV key.</param>
/// <param name="revision">The Kahuna revision of the row value the new row was computed from.</param>
/// <param name="lockWaitDeadline">
/// The <see cref="System.Diagnostics.Stopwatch"/> timestamp at which the wait of this attempt for another
/// transaction ends. The writer sets it, because it also limits the time of all attempts together.
/// </param>
internal sealed class RowCompare(string key, long revision, long lockWaitDeadline)
{
    public string Key { get; } = key;

    public long Revision { get; } = revision;

    public long LockWaitDeadline { get; } = lockWaitDeadline;

    /// <summary>Set by the batched set when another transaction committed the row after it was read.</summary>
    public bool RowChanged { get; set; }
}
