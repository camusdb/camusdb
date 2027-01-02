/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Core.Cache.Cluster;

/// <summary>
/// Opens the watches that tell the result cache about the writes of other nodes, and reads the clock that the
/// snapshots of the statements come from. The two belong together: a watch reports each write that this node
/// applies after the registration, and the opening time says which snapshots hold the writes from before it.
///
/// <para>An interface so that a test can send frames in an order that a store gives only by chance.</para>
/// </summary>
internal interface ICacheWatchSource
{
    /// <summary>
    /// Registers a watch on this node. When the answer holds a watch, every write to the scope that this node
    /// applies from then on is reported to it.
    /// </summary>
    Task<CacheWatchOpening> OpenAsync(KeyValueWatchScope scope, CancellationToken cancellationToken);

    /// <summary>
    /// A new reading of the local clock. A write that this node applied can have a later commit time: the clock of a
    /// node follows the times of the log entries, and a commit can be later than the entry that carries it. So the
    /// clock alone does not say which snapshots hold the writes from before a watch
    /// (<see cref="CacheWatchOpening.OpenedAt"/>).
    /// </summary>
    HLCTimestamp ReadClock();
}

/// <summary>The answer to a request for a watch: <see cref="KeyValueResponseType.Get"/> with a watch, or a refusal.</summary>
/// <param name="OpenedAt">
/// A time at or above the commit time of every write to the scope that this node applied before the registration, which
/// the watch does not report. It can be ahead of the local clock. Zero for a refusal.
/// </param>
internal readonly record struct CacheWatchOpening(KeyValueResponseType Answer, ICacheWatchStream? Watch, HLCTimestamp OpenedAt = default);

/// <summary>An open watch. To dispose it ends the frames, with no terminal frame.</summary>
internal interface ICacheWatchStream : IAsyncDisposable
{
    /// <summary>The frames up to a terminal one, or up to the disposal. One reader only.</summary>
    IAsyncEnumerable<KeyValueWatchFrame> ReadFramesAsync();
}
