
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Config;

namespace CamusDB.Core.Cache;

/// <summary>
/// Wraps an autocommit SELECT execution and enforces the no-partial-publish invariant:
/// an entry is only published to <see cref="IQueryResultCache"/> when <em>all</em> of the
/// following hold true simultaneously:
/// <list type="number">
///   <item><description>The enumeration drained to completion without throwing or being cancelled.</description></item>
///   <item><description>The read transaction finalized successfully (caller signals this via <see cref="FinalizeAsync"/>).</description></item>
///   <item><description>The generation fence still holds — the store happens through
///     <see cref="CachePublishGate.TryPublishUnderGeneration"/> (invoked by the cache's
///     <see cref="IQueryResultCache.TryPublishAsync"/>), which atomically re-checks the token of the
///     <see cref="QueryDependencyCollector"/> and inserts only if no overlapping write committed since
///     the statement took the fence of each table.</description></item>
///   <item><description>The collector gives a token: no write blocked the publish, and the dependencies are
///     complete (<see cref="QueryDependencyCollector.Seal"/>).</description></item>
/// </list>
///
/// If any step fails — cancellation, an operator exception, a transaction abort, a cap breach,
/// or a generation-fence rejection — the live rows are returned to the caller and no entry is
/// stored. The caller never needs to decide whether to publish; that decision is entirely
/// encapsulated here.
///
/// <para><b>Usage pattern:</b></para>
/// <code>
///   var collector = new QueryDependencyCollector(cache.PublishGate, readTimestamp, options);
///   var runner = new CachedQueryRunner(cache, result, collector, options, ct);
///   tx.BeginDependencyCapture(collector);
///   await foreach (var row in runner.DrainAsync(rows))
///       yield return row;
///   tx.EndDependencyCapture(collector);
///   await runner.FinalizeAsync();
/// </code>
///
/// <para><b>Concurrency:</b> one instance per request; not thread-safe.</para>
/// </summary>
internal sealed class CachedQueryRunner
{
    private readonly IQueryResultCache _cache;

    /// <summary>Configuration for this engine; injected, never ambient.</summary>
    private readonly CamusDBOptions _options;
    
    private readonly CachedQueryResult _pendingResult;
    
    /// <summary>
    /// What the statement read, with the fence of each table. The scans fill it during
    /// <see cref="DrainAsync"/>, and <see cref="FinalizeAsync"/> publishes under its token.
    /// </summary>
    private readonly QueryDependencyCollector _collector;

    private readonly CancellationToken _ct;

    private bool _drainCompleted;
    private bool _capBreached;
    private long _accumulatedBytes;
    private readonly List<QueryResultRow> _accumulatedRows = new();

    public CachedQueryRunner(
        IQueryResultCache cache,
        CachedQueryResult pendingResult,
        QueryDependencyCollector collector,
        CamusDBOptions options,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(pendingResult);
        ArgumentNullException.ThrowIfNull(collector);

        _cache         = cache;
        _options       = options;
        _pendingResult = pendingResult;
        _collector     = collector;
        _ct            = ct;
    }

    /// <summary>
    /// Materializes <paramref name="source"/> row by row, accumulating into the pending entry.
    /// If enumeration is cancelled or throws, <see cref="_drainCompleted"/> stays <c>false</c>
    /// and <see cref="FinalizeAsync"/> will not publish — enforcing the no-partial-publish invariant.
    ///
    /// <para><b>Cap enforcement:</b> once the accumulated row count or byte estimate crosses
    /// <see cref="CamusDBOptions.QueryResultCacheMaxEntryRows"/> or
    /// <see cref="CamusDBOptions.QueryResultCacheMaxEntryBytes"/>, buffering stops immediately:
    /// the accumulated list is cleared (releasing its memory), <see cref="_capBreached"/> is set
    /// to true, and the remaining rows are yielded to the consumer without being stored.
    /// This bounds the extra memory to at most one cap-limit's worth of rows — the spec guarantee
    /// that "live rows are returned but no entry is published" is memory-bounded.</para>
    /// </summary>
    public async IAsyncEnumerable<QueryResultRow> DrainAsync(IAsyncEnumerable<QueryResultRow> source)
    {
        await foreach (QueryResultRow row in source.WithCancellation(_ct).ConfigureAwait(false))
        {
            if (!_capBreached)
            {
                _accumulatedRows.Add(row);
                _accumulatedBytes += QueryResultCache.EstimateRowBytes(row);

                if (_accumulatedRows.Count > _options.QueryResultCacheMaxEntryRows ||
                    _accumulatedBytes > _options.QueryResultCacheMaxEntryBytes)
                {
                    // Release memory immediately and stop buffering for the rest of the stream.
                    _accumulatedRows.Clear();
                    _capBreached = true;
                }
            }

            yield return row;
        }

        // Only reached when the enumeration completed without cancellation or exception.
        _drainCompleted = true;
    }

    /// <summary>
    /// Called by the caller after the read transaction has finalized successfully.
    /// Attempts to publish the accumulated entry — but only when <see cref="DrainAsync"/>
    /// completed fully and the generation fence allows it.
    ///
    /// <para>If <see cref="DrainAsync"/> was cancelled or threw, this is a no-op: the
    /// <c>_drainCompleted</c> flag is <c>false</c> and publish is skipped.</para>
    ///
    /// <para>Callers should still invoke this on every non-exception path (e.g. in a
    /// <c>finally</c> block after committing the read transaction) — it is safe to call
    /// when drain did not complete.</para>
    ///
    /// <para>Returns both the resolved cache status and the reason the entry was not published
    /// (when applicable). The reason is <see cref="QueryCacheBypassReason.None"/> on
    /// <see cref="QueryCacheStatus.Miss"/> (success) and on <see cref="QueryCacheStatus.Bypass"/>
    /// (drain did not complete). On <see cref="QueryCacheStatus.EvictedBeforePublish"/> the reason
    /// identifies the specific gate that rejected the entry.</para>
    /// </summary>
    public async Task<(QueryCacheStatus Status, QueryCacheBypassReason Reason)> FinalizeAsync()
    {
        if (!_drainCompleted)
            return (QueryCacheStatus.Bypass, QueryCacheBypassReason.None);

        if (_capBreached)
            return (QueryCacheStatus.EvictedBeforePublish, QueryCacheBypassReason.OversizedResult);

        // The collector refuses an incomplete set of dependencies and a statement that met a write at a
        // first touch. A strict entry also needs the key of every row that it read: a physical delete
        // removes the key, so the scan of the strict validator finds nothing newer than CachedAt and
        // reports the entry as valid. Any other entry is safe without them, because the invalidation of
        // this node matches the range.
        QueryCacheBypassReason refusal = _collector.Seal(out CacheGenerationToken? token, out QueryDependencySet deps);

        if (token is null)
            return (QueryCacheStatus.EvictedBeforePublish, refusal);

        CachedQueryResult result = _pendingResult with { Rows = _accumulatedRows };
        return await _cache.TryPublishAsync(result, token, deps, _ct).ConfigureAwait(false);
    }
}
