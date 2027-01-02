
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Cache;

/// <summary>
/// Describes how a cached SELECT was resolved for a single request.
/// Surfaced to callers in the query response envelope so clients can
/// reason about cache behaviour without inspecting timing.
/// </summary>
public enum QueryCacheStatus
{
    /// <summary>
    /// The rows come from an entry. They hold every write that this node committed, and every write of another node that
    /// this node applied when a watch covers the entry (<see cref="CachedQueryResult.SeesEveryWrite"/>). The TTL limits
    /// the age of a missing write of another node. A strict entry was compared with the store first.
    /// </summary>
    Hit,

    /// <summary>
    /// No valid entry existed; the query executed against live storage and the result was
    /// published to the cache after full materialization and transaction finalization.
    /// </summary>
    Miss,

    /// <summary>
    /// The cache was consulted but the request was not eligible for caching or could not be
    /// served from the cache. The query executed against live storage. No entry was published.
    /// See the accompanying <c>cacheReason</c> field for why the cache was bypassed.
    /// </summary>
    Bypass,

    /// <summary>
    /// An entry was found and was out of date: the check of a strict entry found a change or could not confirm a key, or a
    /// table of the entry has another schema version or other contents now. The statement ran again, and its result is
    /// stored when nothing refuses it.
    /// </summary>
    StaleRevalidated,

    /// <summary>
    /// The query executed successfully and rows were materialized, but the entry could not be
    /// published. The <see cref="QueryCacheBypassReason"/> says why: a size cap, a write, a schema
    /// change or an incomplete set of dependencies. The live rows were returned to the caller.
    /// </summary>
    EvictedBeforePublish,
}

/// <summary>
/// Reason recorded on a <see cref="QueryCacheStatus.Bypass"/> or
/// <see cref="QueryCacheStatus.EvictedBeforePublish"/> response.
/// </summary>
public enum QueryCacheBypassReason
{
    None,

    /// <summary>
    /// The request is inside an explicit open transaction, which must read live storage. With
    /// <see cref="QueryCacheStatus.EvictedBeforePublish"/>: a second cached query of the same transaction
    /// started while this one was open, so the reads of this one were not all recorded.
    /// </summary>
    InTransaction,

    /// <summary>
    /// The query contains a non-deterministic function (wall-clock, random, volatile session state), at any
    /// depth: in a subquery and in the body of a view too.
    /// </summary>
    NonDeterministic,

    /// <summary>More than one cache hint appeared in the SELECT; v1 does not support multi-hint queries.</summary>
    MultipleCacheHints,

    /// <summary>The cache is disabled via configuration.</summary>
    CacheDisabled,

    /// <summary>The cache name or option values were syntactically invalid.</summary>
    InvalidCacheOptions,

    /// <summary>
    /// The result exceeded the configured per-entry row or byte cap; rows were returned from live storage. With
    /// <see cref="QueryCacheStatus.Bypass"/>: a run of the same statement met the cap a short time ago, so this one did
    /// not try to store its result (<see cref="IQueryResultCache.RememberRefusal"/>).
    /// </summary>
    OversizedResult,

    /// <summary>
    /// The dependency set exceeded the configured cap and could not be safely promoted to a coarser range. With
    /// <see cref="QueryCacheStatus.Bypass"/>: a run of the same statement met the cap a short time ago.
    /// </summary>
    DependencyLimitExceeded,

    /// <summary>The schema changed between plan time and publish time; the entry was not stored.</summary>
    SchemaChanged,

    /// <summary>
    /// A write that can be missing from the rows committed while the statement ran, or had no outcome at its end. With
    /// <see cref="QueryCacheStatus.Bypass"/>: a commit of this node makes the entry stale and has no outcome yet, or a
    /// write with unknown keys to a table of the statement has none. The live rows were returned in each case.
    /// </summary>
    InFlightWrite,

    /// <summary>
    /// The check of a strict entry has more keys to read than the configured limit. The statement runs live, and it does
    /// not make a new entry for a short time, because the check of that one would meet the same limit.
    /// </summary>
    StrictValidationLimit,

    /// <summary>The statement type is not eligible for result caching (e.g. DML, DDL, EXPLAIN).</summary>
    UnsupportedStatementType,

    /// <summary>A join. No statement gives this reason now, because a join can be cached. Kept for clients that know it.</summary>
    Join,

    /// <summary>A read through a view or a derived table. No statement gives this reason now. Kept for clients that know it.</summary>
    DerivedSource,

    /// <summary>
    /// A hint that stood in a subquery only. No statement gives this reason now, because a hint applies to the whole
    /// statement wherever it stands. Kept for clients that know it.
    /// </summary>
    InnerHint,

    /// <summary>
    /// A correlated subquery that runs for each outer row. No statement gives this reason now. Kept for clients that
    /// know it.
    /// </summary>
    CorrelatedSubquery,

    /// <summary>
    /// The statement reads the past with <c>AS OF SYSTEM TIME</c>. An entry holds the current rows and is
    /// evicted when they change, so a read of the past can neither use one nor store one.
    /// </summary>
    AsOfSystemTime,

    /// <summary>
    /// The statement read a table or an index and recorded no dependency on it, so a write to that table
    /// would not evict the entry (<see cref="QueryDependencyCollector.CheckRead"/>). The rows are correct and
    /// are not stored. With one open cursor for each transaction this is a fault of the engine.
    /// </summary>
    UnrecordedRead,

    /// <summary>
    /// The TTL ended before the last row was read. In a cluster the TTL is the limit on the age of the rows, so it counts
    /// from the read and not from the store. A strict entry has no such limit, because each hit checks it.
    /// </summary>
    TtlElapsed,

    /// <summary>
    /// A schema edition migration is live, and the statement reads the previous edition. The same text can name other
    /// relations and columns in the shared catalog, which the entries are made from.
    /// </summary>
    PreviousEdition,
}
