
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// Result rows materialized from a cacheable SELECT together with the metadata needed to
/// serve them on a subsequent hit and validate them under strict mode.
/// </summary>
/// <param name="CacheName">Logical family name supplied by the query hint.</param>
/// <param name="DatabaseId">Identifies the database so entries from different databases never collide.</param>
/// <param name="Rows">Fully materialized result set; never partial.</param>
/// <param name="ResultFingerprint">Stable, collision-resistant key of the statement, its typed parameters, its relations and its cache options (<see cref="ResultFingerprintBuilder"/>).</param>
/// <param name="CachedAt">HLC timestamp at which the result was computed; used by strict validation.</param>
/// <param name="Status">Status to surface in the response envelope for this entry.</param>
/// <param name="HintTtlMs">Per-query TTL from the <c>{cache=…, ttl=…}</c> hint, or <c>null</c> to use <see cref="CamusDBOptions.QueryResultCacheDefaultTtlMs"/>.</param>
/// <param name="HintIsStrict">Whether the hint requested strict (read-your-writes) validation. Carried on the entry so revalidation can apply the same strictness the original query requested.</param>
/// <param name="CreatedAtMs">Monotonic tick count (<see cref="Environment.TickCount64"/>) stamped when the entry is stored. Used to compute <c>ageMs</c> in the response envelope. Zero for entries created before this field was added.</param>
/// <param name="Columns">The output columns of the statement in order, with their types. A hit has no bind that could compute them, and a transport that sends rows by position needs them. Null means that the producer gave none.</param>
/// <param name="SeesEveryWrite">True when every committed write to a table of the result removes the entry, whatever node commits it. False when only a write of this node does, so a write of another node shows after the TTL. The cache sets it when it stores the entry.</param>
public sealed record CachedQueryResult(
    string CacheName,
    string DatabaseId,
    IReadOnlyList<QueryResultRow> Rows,
    string ResultFingerprint,
    HLCTimestamp CachedAt,
    QueryCacheStatus Status,
    int? HintTtlMs = null,
    bool HintIsStrict = false,
    long CreatedAtMs = 0,
    IReadOnlyList<DerivedColumnSchema>? Columns = null,
    bool SeesEveryWrite = false);

/// <summary>
/// Core contract for the per-node in-memory query result cache.
///
/// <para><b>Safety invariants that every implementation must uphold:</b></para>
/// <list type="bullet">
///   <item><description>
///     <b>No partial publish.</b> An entry is only ever stored after the query enumeration
///     completed fully and the autocommit read transaction finalized successfully. A
///     cancelled or faulted enumeration must never leave an entry in the cache.
///   </description></item>
///   <item><description>
///     <b>Dependency-complete or bypass.</b> An entry is only stored if its dependency set
///     fully covers every storage fact that could change the result. If the dependency cap
///     is exceeded and no safe coarser promotion is available, the entry must be bypassed
///     rather than stored with an incomplete dep set.
///   </description></item>
///   <item><description>
///     <b>False invalidation is allowed.</b> Entries may be invalidated more aggressively
///     than strictly necessary (e.g. a write to one row invalidates entries for the whole
///     table range). This is correct but may reduce hit rate.
///   </description></item>
///   <item><description>
///     <b>Stale same-node hit forbidden after commit boundary.</b> Once a write transaction
///     commits on this node, no subsequent probe for a keyspace that overlaps the write may
///     return an entry that pre-dates the write. This property is enforced by
///     <see cref="CachePublishGate"/>: the gate is consulted both at probe time (in-flight
///     check) and at publish time (generation check).
///   </description></item>
/// </list>
///
/// <para><b>Writes of other nodes.</b> In a cluster a watch on each cached table reports them
/// (<see cref="Cluster.CacheWatch"/>). A stale hit is possible between the commit on the other node and the moment
/// when this node applies it. Where no watch can open, it is possible until the TTL ends
/// (<see cref="CachedQueryResult.SeesEveryWrite"/>). A strict entry is checked at every hit.</para>
/// </summary>
public interface IQueryResultCache
{
    /// <summary>
    /// The shared publish gate that write transactions must call into before and after
    /// committing. Exposing it here lets <see cref="CachedQueryRunner"/> access the gate
    /// without taking a direct dependency on the concrete cache implementation.
    /// </summary>
    CachePublishGate PublishGate { get; }

    /// <summary>
    /// Makes sure that the writes of other nodes to the tables of a statement reach this cache, and returns when they
    /// do or when they cannot. Call it on a miss, <b>before</b> the statement takes its snapshot: a write that this
    /// node applied before the watch is only in a snapshot from after it, and the gate refuses an older result.
    ///
    /// <para>Does nothing on a standalone node, where every write commits through this node.</para>
    /// </summary>
    /// <param name="rowKeySpaces">The row key space of each table (<c>{dbId}:{tableId}|r</c>).</param>
    ValueTask WatchTablesAsync(string databaseId, IReadOnlyList<string> rowKeySpaces, CancellationToken cancellationToken);

    /// <summary>
    /// Probes the cache for a result matching <paramref name="fingerprint"/>.
    ///
    /// <para>Returns a non-null <see cref="CachedQueryResult"/> on a cache hit. The caller
    /// must check <see cref="CachedQueryResult.Status"/> — a
    /// <see cref="QueryCacheStatus.Hit"/> means rows can be returned immediately; a
    /// <see cref="QueryCacheStatus.StaleRevalidated"/> means the caller should re-execute
    /// and then call <see cref="TryPublishAsync"/> with the fresh result.</para>
    ///
    /// <para>Returns <c>null</c> on a miss or bypass (e.g. in-flight write detected).</para>
    /// </summary>
    Task<CachedQueryResult?> TryGetAsync(
        string databaseId,
        string cacheName,
        string fingerprint,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to publish <paramref name="result"/> to the cache after the query has been
    /// fully materialized and the read transaction finalized.
    ///
    /// <para><b>Preconditions the caller must satisfy before invoking this method:</b></para>
    /// <list type="number">
    ///   <item><description>The enumeration completed without exception or cancellation.</description></item>
    ///   <item><description>The read transaction committed (or finalized as a no-op for zero-snapshot reads).</description></item>
    ///   <item><description>
    ///     The caller holds a <see cref="CacheGenerationToken"/> obtained before execution
    ///     began and passes it as <paramref name="generationToken"/>.
    ///   </description></item>
    /// </list>
    ///
    /// <para><b>Implementation requirement — atomic publish:</b> implementations must insert
    /// the entry into the cache dictionary by calling
    /// <see cref="CachePublishGate.TryPublishUnderGeneration"/>, which holds the same internal
    /// lock as <see cref="CachePublishGate.CommitWrite"/>. Calling
    /// <see cref="CachePublishGate.CanPublish"/> and then inserting separately is a TOCTOU
    /// race: <see cref="CachePublishGate.CommitWrite"/> can bump the generation and run its
    /// invalidation callback between the check and the insert, leaving a stale entry that
    /// survives until TTL.</para>
    ///
    /// <para>Pass <see cref="QueryDependencySet.Empty"/> when no dep collector was attached
    /// (uncached paths). The implementation must bypass publish rather than store an incomplete
    /// dep set if <see cref="QueryDependencyCollector.CapExceeded"/> was true.</para>
    ///
    /// <para>Returns the status and bypass reason to surface to the caller:
    /// <c>(Miss, None)</c> if the entry was stored;
    /// <c>(EvictedBeforePublish, OversizedResult)</c> if a per-entry or global byte/row cap
    /// rejected it; <c>(EvictedBeforePublish, InFlightWrite)</c> if the generation fence
    /// rejected it (a write that the query did not see committed into one of its keyspaces).</para>
    /// </summary>
    Task<(QueryCacheStatus Status, QueryCacheBypassReason Reason)> TryPublishAsync(
        CachedQueryResult result,
        CacheGenerationToken generationToken,
        QueryDependencySet? deps = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Probes the cache for a result matching <paramref name="fingerprint"/> and, on a hit,
    /// also returns the stored <see cref="QueryDependencySet"/> so the caller can run strict
    /// validation before serving cached rows. Returns <c>null</c> on miss, expired entry, or
    /// in-flight write bypass — identical miss semantics to <see cref="TryGetAsync"/>.
    ///
    /// <para>Used by the strict-validation read path, which needs deps to probe point and range
    /// deps against current KV state. Non-strict reads should use <see cref="TryGetAsync"/>
    /// to avoid the additional tuple allocation.</para>
    /// </summary>
    Task<(CachedQueryResult Result, QueryDependencySet Deps)?> TryGetWithDepsAsync(
        string databaseId,
        string cacheName,
        string fingerprint,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Removes a single entry by its exact fingerprint. Used by the strict-validation path
    /// when a hit is detected as stale — evicting it avoids re-validating the same stale
    /// entry on every subsequent probe until TTL expiry.
    ///
    /// <para>A no-op if the entry does not exist (was already evicted by a concurrent write
    /// or TTL sweep). Idempotent.</para>
    /// </summary>
    void InvalidateEntry(string databaseId, string cacheName, string fingerprint);

    /// <summary>
    /// Removes every entry that depends on one of <paramref name="modifiedKeys"/>: through a range on the keyspace of
    /// the key, or through the key itself. <see cref="CommitCacheFence"/> calls it for a write of this node.
    ///
    /// <para>It removes the entries that exist. The fence of <see cref="CachePublishGate"/> refuses the ones that a
    /// running statement would still store. A commit needs both, also when the cache is empty.</para>
    ///
    /// <para>It runs inside the lock of the gate, where it holds up every other commit of the node, and inside the
    /// lock of the cache, where it holds up every cached read. So the caller derives the keyspaces before it takes a
    /// lock, and the keys are read only when an entry depends on a single key.</para>
    /// </summary>
    /// <param name="keyspaces">
    /// The keyspace of each modified key, each one once (<see cref="CommitCacheFence.UniqueKeyspacesOf"/>). A keyspace
    /// that is missing leaves a stale entry in the cache.
    /// </param>
    /// <param name="modifiedKeys">The full keys of the write.</param>
    void InvalidateByModifiedKeys(
        IReadOnlyCollection<string> keyspaces, IReadOnlyCollection<(string key, KeyValueDurability durability)> modifiedKeys);

    /// <summary>
    /// Invalidates all entries that read rows or an index of a table in <paramref name="rowKeySpaces"/>
    /// (<c>{dbId}:{tableId}|r</c>). For a write whose exact keys are not known. It drops more entries than
    /// <see cref="InvalidateByModifiedKeys"/>: also an entry that rests on an index the write did not touch.
    /// </summary>
    void InvalidateByTables(IReadOnlyCollection<string> rowKeySpaces);

    /// <summary>
    /// Invalidates all entries whose <c>schemaDeps</c> reference <paramref name="tableId"/>
    /// at any schema version. Called on DDL changes (drop table, alter column, drop index, etc.).
    /// </summary>
    void InvalidateByTableId(string databaseId, string tableId);

    /// <summary>
    /// Invalidates every entry belonging to <paramref name="databaseId"/>. Called on
    /// database drop or explicit <c>EVICT CACHE ALL</c>.
    /// </summary>
    void InvalidateDatabase(string databaseId);

    /// <summary>
    /// Invalidates all entries with the given <paramref name="cacheName"/> under
    /// <paramref name="databaseId"/>. Called by explicit <c>EVICT CACHE '<name>'</c>.
    /// </summary>
    void InvalidateCacheName(string databaseId, string cacheName);

    /// <summary>
    /// Attempts to register <paramref name="fingerprint"/> as the single in-flight execution.
    /// The first concurrent caller for a given fingerprint becomes the <em>owner</em>
    /// (<see cref="SingleFlightSlot.IsOwner"/> == <c>true</c>); all subsequent concurrent
    /// callers become <em>waiters</em> (<c>IsOwner</c> == <c>false</c>) and should call
    /// <see cref="SingleFlightSlot.WaitAsync"/> to block until the owner publishes an entry.
    ///
    /// <para>The owner calls <see cref="ExitSingleFlight"/> when its run ends, on success and on
    /// failure, to wake the waiters and remove the registration.</para>
    ///
    /// <para>Implementations that do not track in-flight state (e.g. <see cref="NullQueryResultCache"/>)
    /// always return a slot with <see cref="SingleFlightSlot.IsOwner"/> == <c>true</c> so the
    /// caller always executes the plan — single-flight is simply a no-op.</para>
    /// </summary>
    SingleFlightSlot EnterSingleFlight(string fingerprint);

    /// <summary>
    /// Makes a waiter whose wait ran out the owner of the fingerprint, and returns its new slot. The owner
    /// that it waited for can be a statement whose cursor was lost: with no takeover, every later caller
    /// would wait for the full time. Returns <paramref name="waiter"/> itself when the flight that it waited
    /// for already ended or has a new owner. The caller then executes the plan with no flight.
    /// </summary>
    SingleFlightSlot TakeOverSingleFlight(SingleFlightSlot waiter);

    /// <summary>
    /// Ends the flight of <paramref name="slot"/>: wakes its waiters, and removes the registration unless
    /// another caller took it over. Does nothing for the slot of a waiter, and nothing on a second call.
    ///
    /// <para>Pass <paramref name="published"/> == <c>true</c> when the owner successfully
    /// materialized and stored an entry, so waiters re-probe the cache instead of duplicating the
    /// execution. Pass <c>false</c> when the owner failed (exception, cancellation, generation fence
    /// rejected, byte cap exceeded) — waiters will then execute the plan independently.</para>
    ///
    /// <para>The signal is deliberately a flag rather than the result object: an entry published a
    /// moment ago can be evicted by a write committing before waiters wake, so only a fresh probe
    /// through the normal read path can decide whether serving it is still correct.</para>
    /// </summary>
    void ExitSingleFlight(SingleFlightSlot slot, bool published);

    /// <summary>
    /// Installs a newly published configuration snapshot. The cache is a node singleton built
    /// before the engine, from the boot options, so this is the only way a live change to its
    /// <c>Runtime</c>-class settings (TTL, entry and byte caps, sweep interval) reaches it.
    /// <see cref="CommandsExecutor.CommandExecutor"/> forwards every publish here from its own
    /// options fan-out.
    ///
    /// <para>Runs inline under the options holder's publish lock, so an implementation must stay
    /// cheap and must not block on I/O. Must be safe to call more than once with the same
    /// snapshot.</para>
    /// </summary>
    void ApplyOptions(CamusDBOptions next);
}
