/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Storage.Kv;
using Kahuna.Server.KeyValues.Watch;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Core.Cache.Cluster;

/// <summary>
/// Watches on the embedded Kahuna node. The registration is local, and any replica serves a watch, so it needs no
/// message to another node. A node that hosts no replica of the watched partition answers
/// <see cref="KeyValueResponseType.DoesNotExist"/>.
///
/// <para>The clock is the one that <c>DatabaseOpener</c> gives to the transactions of each database.</para>
/// </summary>
internal sealed class KahunaCacheWatchSource(EmbeddedKahuna node) : ICacheWatchSource
{
    public async Task<CacheWatchOpening> OpenAsync(KeyValueWatchScope scope, CancellationToken cancellationToken)
    {
        // Keys only: the cache needs to know which key changed and when, so the node sends no values.
        KeyValueWatchOpening opening = await node.Kahuna
            .WatchKeyValues(new KeyValueWatchRequest(scope, KeysOnly: true), cancellationToken).ConfigureAwait(false);

        return new(opening.Type, opening.Watch is { } watch ? new Stream(watch) : null, opening.OpenedAt);
    }

    public HLCTimestamp ReadClock() => node.Raft.HybridLogicalClock.SendOrLocalEvent(node.Raft.GetLocalNodeId());

    private sealed class Stream(KeyValueWatch watch) : ICacheWatchStream
    {
        public IAsyncEnumerable<KeyValueWatchFrame> ReadFramesAsync() => watch.ReadAllAsync();

        public ValueTask DisposeAsync() => watch.DisposeAsync();
    }
}
