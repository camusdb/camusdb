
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
/// <param name="Rows">Fully materialized result set; never partial. The rows belong to the entry: a caller gets its own (<see cref="CachedRows.Detach"/>).</param>
/// <param name="ResultFingerprint">Stable, collision-resistant key of the statement, its typed parameters, its relations and its cache options (<see cref="ResultFingerprintBuilder"/>).</param>
/// <param name="CachedAt">HLC timestamp at which the result was computed; used by strict validation.</param>
/// <param name="Status">Status to surface in the response envelope for this entry.</param>
/// <param name="HintTtlMs">Per-query TTL from the <c>{cache=…, ttl=…}</c> hint, or <c>null</c> to use <see cref="CamusDBOptions.QueryResultCacheDefaultTtlMs"/>.</param>
/// <param name="HintIsStrict">Whether the hint requested strict (read-your-writes) validation. Carried on the entry so revalidation can apply the same strictness the original query requested.</param>
/// <param name="ReadAtMs">Monotonic tick count (<see cref="Environment.TickCount64"/>) from just before the snapshot of the rows. The age of the rows in the response counts from it. In a cluster the TTL does too, except for a strict entry. Zero means that the producer gave none, and the cache uses the time of the store.</param>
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
    long ReadAtMs = 0,
    IReadOnlyList<DerivedColumnSchema>? Columns = null,
    bool SeesEveryWrite = false);

/// <summary>The answer of <see cref="IQueryResultCache.Probe"/>.</summary>
/// <param name="Result">The entry, or null when there is none to serve.</param>
/// <param name="Deps">What the entry depends on, for the checks of a hit.</param>
/// <param name="Bypass">
/// The reason that the statement must run with no cache, or <see cref="QueryCacheBypassReason.None"/>.
/// <see cref="QueryCacheBypassReason.InFlightWrite"/>: a commit of this node makes the entry stale and has no outcome
/// yet, so its rows can be readable already. Any other reason comes from
/// <see cref="IQueryResultCache.RememberRefusal"/>.
/// </param>
public readonly record struct CacheProbe(CachedQueryResult? Result, QueryDependencySet Deps, QueryCacheBypassReason Bypass)
{
    /// <summary>No entry, and no reason against one.</summary>
    internal static CacheProbe Nothing => new(null, QueryDependencySet.Empty, QueryCacheBypassReason.None);
}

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
///     return an entry that pre-dates the write. The same holds while the commit has no outcome, because its rows
///     can be readable already. <see cref="CommitCacheFence"/> enforces both: it holds the entries before the commit
///     request leaves the node, and <see cref="CachePublishGate"/> refuses the results of the running statements.
///   </description></item>
/// </list>
///
/// <para><b>Writes of other nodes.</b> In a cluster a watch on each cached table reports them
/// (<see cref="Cluster.CacheWatch"/>). A stale hit is possible between the commit on the other node and the moment
/// when this node applies it. Where no watch can open (<see cref="CachedQueryResult.SeesEveryWrite"/>), or while this
/// node is cut off, it is possible until the TTL ends. The TTL counts from the snapshot of the rows, so it is the
/// limit in each case. A strict entry is checked at every hit.</para>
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
    /// Asks for the same watches as <see cref="WatchTablesAsync"/> and does not wait for them. Call it for a hit on an
    /// entry that a write of another node does not evict (<see cref="CachedQueryResult.SeesEveryWrite"/>). Without it, a
    /// table that is only read from the cache gets no watch until an entry expires. A watch that opens evicts the entry.
    /// A watch that was refused has a pause before the next try, so this call can come with every hit.
    /// </summary>
    /// <param name="rowKeySpaces">The row key space of each table (<c>{dbId}:{tableId}|r</c>).</param>
    void RequestTableWatches(string databaseId, IReadOnlyList<string> rowKeySpaces);

    /// <summary>
    /// Looks for the entry of a statement. The answer is the entry, or the reason that the statement must run with no
    /// cache, or neither, which is a miss (<see cref="CacheProbe"/>).
    /// </summary>
    CacheProbe Probe(string fingerprint);

    /// <summary>
    /// Keeps for a short time that the result of a statement was refused for a reason that its next run meets again: it
    /// is too large, or it has too many dependencies, or its strict check reads too many keys. Until then
    /// <see cref="Probe"/> answers with the reason, so a run does not pay for an entry that it cannot have.
    /// </summary>
    void RememberRefusal(string fingerprint, QueryCacheBypassReason reason);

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
    /// <para><b>Atomic publish.</b> An implementation inserts the entry in the store action of
    /// <see cref="CachePublishGate.TryPublish"/>. A check that is followed by an insert outside that call is a race: a
    /// commit between the two finds no entry to remove, and the stale entry stays until its TTL ends.</para>
    ///
    /// <para>Pass <see cref="QueryDependencySet.Empty"/> when no dep collector was attached
    /// (uncached paths). The implementation must bypass publish rather than store an incomplete
    /// dep set if <see cref="QueryDependencyCollector.CapExceeded"/> was true.</para>
    ///
    /// <para>Returns the status and bypass reason to surface to the caller:
    /// <c>(Miss, None)</c> if the entry was stored;
    /// <c>(EvictedBeforePublish, OversizedResult)</c> if a per-entry or global byte/row cap
    /// rejected it; <c>(EvictedBeforePublish, InFlightWrite)</c> if the gate refused it, because the
    /// result can lack a write;
    /// <c>(EvictedBeforePublish, TtlElapsed)</c> if the rows are already older than their TTL allows.</para>
    /// </summary>
    Task<(QueryCacheStatus Status, QueryCacheBypassReason Reason)> TryPublishAsync(
        CachedQueryResult result,
        CacheGenerationToken generationToken,
        QueryDependencySet? deps = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Removes the entry that holds <paramref name="observed"/>, a result that a probe returned and that is out of date.
    /// The next reader then does not check it again.
    ///
    /// <para>A no-op when the entry is gone, or when another result has its place. The check of a strict entry reads
    /// the store. In that time a write can evict the entry and another statement can store a new one under the same
    /// key, and that one is not out of date.</para>
    /// </summary>
    void InvalidateEntry(CachedQueryResult observed);

    /// <summary>
    /// Holds every entry that depends on one of <paramref name="modifiedKeys"/>: through a range on the keyspace of the
    /// key, or through the key itself. A probe does not return an entry that is held. <see cref="CommitCacheFence"/>
    /// calls it for a write of this node, after it registered the write in the gate.
    ///
    /// <para>It finds the entries that exist. The gate refuses the ones that a running statement would still store. A
    /// commit needs both, also when the cache is empty.</para>
    ///
    /// <para>End the hold with exactly one of <see cref="RemoveHeld"/> and <see cref="ReleaseHeld"/>.</para>
    /// </summary>
    /// <param name="keyspaces">
    /// The keyspace of each modified key, each one once. A keyspace that is missing leaves a stale entry in the cache.
    /// </param>
    /// <param name="modifiedKeys">The full keys of the write. They are read only when an entry depends on a single key.</param>
    IReadOnlyCollection<CachedQueryResult> HoldByModifiedKeys(
        IReadOnlyCollection<string> keyspaces, IReadOnlyCollection<(string key, KeyValueDurability durability)> modifiedKeys);

    /// <summary>
    /// Holds all entries that read rows or an index of a table in <paramref name="rowKeySpaces"/>
    /// (<c>{dbId}:{tableId}|r</c>). For a write whose exact keys are not known. It holds more entries than
    /// <see cref="HoldByModifiedKeys"/>: also an entry that rests on an index the write did not touch.
    /// </summary>
    IReadOnlyCollection<CachedQueryResult> HoldByTables(IReadOnlyCollection<string> rowKeySpaces);

    /// <summary>
    /// Removes the entries of a hold, because the write committed or can have committed. An entry that is gone already
    /// is ignored, also when a new entry has its key.
    /// </summary>
    void RemoveHeld(IReadOnlyCollection<CachedQueryResult> held);

    /// <summary>Ends a hold whose write did not commit. The entries are served again when no other commit holds them.</summary>
    void ReleaseHeld(IReadOnlyCollection<CachedQueryResult> held);

    /// <summary>
    /// Removes all entries that read rows or an index of a table in <paramref name="rowKeySpaces"/>
    /// (<c>{dbId}:{tableId}|r</c>).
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
    /// Gives a waiter whose wait ran out its next slot. The owner that it waited for is slow, or it is a statement whose
    /// cursor was lost. The first of its waiters becomes the owner of a new flight. The other ones get a slot that waits
    /// for that flight, so one more statement runs and not all of them.
    /// </summary>
    SingleFlightSlot TakeOverSingleFlight(SingleFlightSlot waiter);

    /// <summary>
    /// Ends the flight of <paramref name="slot"/> and wakes its waiters. Does nothing for the slot of a waiter, and
    /// nothing on a second call. When another caller took the flight over, its flight goes on without an entry, and ends
    /// too with one: the entry serves the waiters of both.
    ///
    /// <para>Pass <paramref name="published"/> == <c>true</c> when the owner stored an entry. Pass <c>false</c> when it
    /// did not (exception, cancellation, a write, a limit). The waiters then look for a remembered refusal
    /// (<see cref="RememberRefusal"/>), and one of them becomes the next owner.</para>
    ///
    /// <para>The signal is a flag and not the result object: an entry published a moment ago can be evicted by a write
    /// that commits before the waiters wake, so only a new probe can decide whether it can be served.</para>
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
