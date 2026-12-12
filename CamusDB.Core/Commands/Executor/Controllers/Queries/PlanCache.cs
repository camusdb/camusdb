/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Thread-safe LRU plan cache.
///
/// Keyed by <c>"{databaseId}:{queryShapeId}"</c> so queries from different databases with
/// identical structure don't share entries. On every cache hit the entry's
/// <see cref="PlanCacheEntry.SchemaDeps"/> are validated against the current schema versions;
/// a version mismatch evicts the stale entry and counts as a miss.
///
/// The cache stores the *optimization decision* — which access path or join ordering to use —
/// without any literal or parameter values. On a hit callers re-bind the current query's
/// literals into the cached structural choice, skipping the expensive cost-enumeration and
/// DP join-order search.
/// </summary>
internal sealed class PlanCache
{
    private sealed class Slot
    {
        public readonly string Key;
        public readonly PlanCacheEntry Entry;
        public Slot(string key, PlanCacheEntry entry) { Key = key; Entry = entry; }
    }

    // Not readonly: SetMaxEntries swaps the cap at runtime. Mutated and read under _lock on the
    // Put/trim paths; volatile so no stale cap is observed if a read ever happens outside it.
    private volatile int _maxEntries;

    private readonly object _lock = new();
    private readonly Dictionary<string, LinkedListNode<Slot>> _map;
    private readonly LinkedList<Slot> _lru = new();

    private long _hits;
    private long _misses;
    private long _evictions;
    private long _replayFailures;
    private long _estimateReplans;

    public long Hits    => _hits;
    public long Misses  => _misses;
    public long Evictions => _evictions;

    /// <summary>
    /// Hits whose cached decision could not be rebuilt and fell back to a full replan. A hit is
    /// counted at lookup time, before replay, so <see cref="Hits"/> alone cannot tell a cache that
    /// serves plans from one that only pays lookup plus replan on every query; a test or an
    /// operator must read this counter alongside it.
    /// </summary>
    public long ReplayFailures => _replayFailures;

    /// <summary>Records one failed replay. Called by the planner when a hit falls back to <c>BuildScanNode</c>.</summary>
    public void RecordReplayFailure() => Interlocked.Increment(ref _replayFailures);

    /// <summary>
    /// Hits the planner did not replay because the current literals moved the estimate far from the
    /// one the cached decision was made for (see <see cref="SingleTableDecision"/>); each re-planned
    /// and replaced the entry. Counted in <see cref="Hits"/> too, as a failed replay is.
    /// </summary>
    public long EstimateReplans => _estimateReplans;

    /// <summary>Records one hit re-planned for a moved estimate.</summary>
    public void RecordEstimateReplan() => Interlocked.Increment(ref _estimateReplans);

    /// <summary>Current number of cached plans; for tests and diagnostics.</summary>
    public int Count { get { lock (_lock) return _map.Count; } }

    public PlanCache(int maxEntries = 512)
    {
        _maxEntries = maxEntries;
        _map = new(maxEntries);
    }

    /// <summary>
    /// Attempts to retrieve a plan cache entry for <paramref name="shapeId"/> in
    /// <paramref name="databaseId"/>. Returns false (and increments <see cref="Misses"/>)
    /// when no entry exists OR when the cached entry's schema dependencies no longer match
    /// the current schema versions supplied in <paramref name="currentDeps"/>.
    /// <paramref name="extensionStamp"/> is the database's installed-extension stamp: a plan reads the
    /// volatility of the functions it calls, and an extension install, update or drop changes it, so
    /// the stamp is part of the key.
    /// </summary>
    public bool TryGet(
        string databaseId,
        string shapeId,
        IReadOnlyList<PlanCacheDep> currentDeps,
        out PlanCacheEntry? entry,
        long extensionStamp = 0)
    {
        string key = MakeKey(databaseId, shapeId, extensionStamp);
        lock (_lock)
        {
            if (!_map.TryGetValue(key, out LinkedListNode<Slot>? node))
            {
                entry = null;
                _misses++;
                return false;
            }

            PlanCacheEntry cached = node.Value.Entry;

            if (!SchemaDepsMatch(cached.SchemaDeps, currentDeps))
            {
                _lru.Remove(node);
                _map.Remove(key);
                entry = null;
                _misses++;
                return false;
            }

            // Promote to MRU position.
            _lru.Remove(node);
            _lru.AddFirst(node);

            entry = cached;
            _hits++;
            return true;
        }
    }

    /// <summary>Inserts or replaces the cache entry for the given key.</summary>
    public void Put(string databaseId, string shapeId, PlanCacheEntry entry, long extensionStamp = 0)
    {
        string key = MakeKey(databaseId, shapeId, extensionStamp);
        lock (_lock)
        {
            if (_map.TryGetValue(key, out LinkedListNode<Slot>? existing))
            {
                _lru.Remove(existing);
                _map.Remove(key);
            }

            LinkedListNode<Slot> node = _lru.AddFirst(new Slot(key, entry));
            _map[key] = node;

            EvictOverCapacityLocked();
        }
    }

    /// <summary>
    /// Swaps the entry cap at runtime and immediately trims the LRU tail down to it, so lowering
    /// the cap actually frees memory rather than only constraining future inserts. Evictions are
    /// counted exactly as Put-path evictions are.
    /// </summary>
    public void SetMaxEntries(int maxEntries)
    {
        lock (_lock)
        {
            _maxEntries = maxEntries;
            EvictOverCapacityLocked();
        }
    }

    /// <summary>Evicts LRU-tail entries while the cache is over its cap. Callers must hold <c>_lock</c>.</summary>
    private void EvictOverCapacityLocked()
    {
        while (_lru.Count > _maxEntries && _lru.Last is { } tail)
        {
            _map.Remove(tail.Value.Key);
            _lru.RemoveLast();
            _evictions++;
        }
    }

    /// <summary>Removes all entries (used by tests to isolate state).</summary>
    public void Clear()
    {
        lock (_lock)
        {
            _map.Clear();
            _lru.Clear();
        }
    }

    /// <summary>
    /// The key of a plan. A statement bound to the previous edition of a live migration reads other relation
    /// and column names under the same SQL text, so its plans carry the tag of its view
    /// (<see cref="Catalogs.Editions.EditionView.CacheTag"/>). The key of every other statement is unchanged.
    /// </summary>
    private static string MakeKey(string databaseId, string shapeId, long extensionStamp)
    {
        if (Catalogs.Editions.EditionScope.Current is { View: { } view } edition && string.Equals(edition.DatabaseId, databaseId, StringComparison.Ordinal))
            databaseId = string.Concat(databaseId, view.CacheTag);

        return extensionStamp == 0
            ? string.Concat(databaseId, ":", shapeId)
            : string.Concat(databaseId, "@", extensionStamp.ToString(System.Globalization.CultureInfo.InvariantCulture), ":", shapeId);
    }

    /// <summary>
    /// True when the cached dependency set still describes the current one. Order-insensitive: a
    /// reordering of identical deps must not evict a usable entry.
    /// <para>
    /// Runs under <c>_lock</c> on every lookup, so the two common shapes avoid the dictionary
    /// entirely — a single dependency (an unjoined query, by far the most frequent) is one direct
    /// comparison, and lists that are already in the same order compare positionally. Only a genuine
    /// reordering falls through to the dictionary. Every path compares the full descriptor: table
    /// identity, schema version, index-set generation and analyze generation.
    /// </para>
    /// </summary>
    private static bool SchemaDepsMatch(
        IReadOnlyList<PlanCacheDep> cached,
        IReadOnlyList<PlanCacheDep> current)
    {
        int count = cached.Count;

        if (count != current.Count)
            return false;

        if (count == 0)
            return true;

        if (count == 1)
            return DepMatches(cached[0], current[0]);

        // Same order is the norm: both lists come from the same traversal of the same query shape.
        bool sameOrder = true;

        for (int i = 0; i < count; i++)
        {
            if (!DepMatches(cached[i], current[i]))
            {
                sameOrder = false;
                break;
            }
        }

        if (sameOrder)
            return true;

        // Reordered (or genuinely different): fall back to matching by table identity. A duplicated
        // table id keeps its last cached descriptor, exactly as before; duplicates of one table always
        // carry the same descriptor, so which one wins cannot change the answer.
        Dictionary<string, PlanCacheDep> cachedMap = new(count, StringComparer.Ordinal);

        for (int i = 0; i < count; i++)
            cachedMap[cached[i].TableId] = cached[i];

        for (int i = 0; i < count; i++)
        {
            if (!cachedMap.TryGetValue(current[i].TableId, out PlanCacheDep cachedDep) || !DepMatches(cachedDep, current[i]))
                return false;
        }

        return true;
    }

    /// <summary>Full descriptor comparison for one dependency, table identity included.</summary>
    private static bool DepMatches(in PlanCacheDep cached, in PlanCacheDep current) =>
        cached.SchemaVersion == current.SchemaVersion
        && cached.IndexSetGeneration == current.IndexSetGeneration
        && cached.AnalyzeGeneration == current.AnalyzeGeneration
        && string.Equals(cached.TableId, current.TableId, StringComparison.Ordinal);
}

/// <summary>
/// One table's contribution to a cached plan's dependency fingerprint.
///
/// <see cref="SchemaVersion"/> alone is insufficient: index DDL (add/drop/rename/state change)
/// deliberately does not bump <see cref="Catalogs.Models.TableSchema.Version"/> (indexes are not
/// part of row encoding), so <see cref="IndexSetGeneration"/> (bumped on every
/// <see cref="CommandsExecutor.Models.TableDescriptor.MutateIndexes"/> swap) invalidates cached
/// access-path decisions when the index set changes — otherwise a CREATE INDEX would never be
/// considered for an already-cached shape. <see cref="AnalyzeGeneration"/> (bumped on every
/// histogram/NDV publish) does the same for statistics refreshes. Both generations are
/// process-unique and never reused, so a descriptor rebuild cannot alias a stale value.
/// </summary>
internal readonly record struct PlanCacheDep(
    string TableId,
    int SchemaVersion,
    long IndexSetGeneration,
    long AnalyzeGeneration);

/// <summary>
/// Immutable optimization decision stored in <see cref="PlanCache"/>.
/// Exactly one of <see cref="SingleTable"/> or <see cref="JoinAliasOrder"/> is non-null.
///
/// Join queries store only the table-alias ordering (e.g. <c>["sessions", "events", "users"]</c>),
/// not the full <see cref="QuerySource"/> AST. On a cache hit the planner re-applies the cached
/// ordering to the <em>current</em> query's source tree, so ON-predicate literals from the current
/// query are always used. Storing the AST directly would freeze the first query's literal values
/// and silently return wrong rows for subsequent queries with the same shape but different ON literals.
///
/// <para><see cref="JoinBuild"/> says how the tree of the miss got its predicates, because the
/// order alone does not reproduce a tree whose conjuncts were redistributed. A
/// <see cref="JoinBuildMode.WholePredicate"/> entry replays through
/// <see cref="JoinOrderOptimizer.ReorderByAliases"/>; a <see cref="JoinBuildMode.Conjunct"/> or
/// <see cref="JoinBuildMode.CostBased"/> entry rebuilds the tree through <see cref="JoinGraph"/>,
/// also when the order equals the declared order, so a hit evaluates each conjunct at the same
/// join as the miss. A cost-based entry also recomputes the enumerator's estimates of each join,
/// so the hit selects the same join operators; the one estimate it does not recompute is the bound
/// on the distinct keys of each lookup step (<see cref="JoinKeyRowsBounds"/>, one value per join
/// of the left spine, bottom first), which the search read from the estimate of every subset of
/// tables, work a replay does not repeat.</para>
/// </summary>
internal sealed record PlanCacheEntry(
    IReadOnlyList<PlanCacheDep> SchemaDeps,
    SingleTableDecision? SingleTable,
    IReadOnlyList<string>? JoinAliasOrder,
    JoinBuildMode JoinBuild = JoinBuildMode.WholePredicate,
    IReadOnlyList<double>? JoinKeyRowsBounds = null);

/// <summary>
/// Cached access-path decision for a single-table query.
///
/// Policy: <strong>chosen-index replay</strong>. <see cref="IndexName"/> names the index (null
/// means the primary-row scan) and <see cref="Kind"/> says how it was used, because the replay
/// differs per kind:
/// <list type="bullet">
///   <item><see cref="ScanDecisionKind.PredicateScan"/>: the bounds are re-derived from the
///   current query's predicates by <see cref="IndexScanSelector.TrySelectScanForForcedIndex"/>.
///   Literal values are never stored, so a later query of the same shape gets its own keys.</item>
///   <item><see cref="ScanDecisionKind.OrderByIndexScan"/> and
///   <see cref="ScanDecisionKind.FullIndexScan"/>: the query has no predicate the index can
///   absorb (ORDER BY elision, the streaming DISTINCT/GROUP BY override, a user-forced index),
///   so the unbounded step is rebuilt directly after re-checking that the index is still
///   readable and, for a unique index, still holds every row. Re-running the predicate matcher
///   here would find no comparisons, report a failed replay, and re-select on every hit.</item>
/// </list>
/// The dependency fingerprint (schema version, index-set generation) invalidates the entry on
/// any DDL that could change which kind applies.
///
/// <para><b>The estimate the decision was made for.</b> The shape abstracts literals away, so one
/// entry serves <c>WHERE status = 'rare'</c> and <c>WHERE status = 'all'</c>, and the cheapest
/// access path for the one can be the most expensive for the other. <paramref name="Selectivity"/>
/// is the estimated fraction of rows the WHERE kept when the decision was made, and
/// <paramref name="RowDemand"/> the <c>limit + offset</c> it was made for (an ORDER BY index scan wins
/// only for a small demand). On a hit the planner estimates both again for the current literals and
/// re-plans when either moved by more than a fixed factor; the fresh decision replaces the entry.
/// Null means not guarded: no statistics to estimate from, or a unique point lookup, whose cost does
/// not depend on the literal.</para>
///
/// <para><b>The table size the decision was made for.</b> <paramref name="TableRows"/> is the row
/// count estimate of the table at that time. An index against the table scan is a question of
/// size, and on a table of one or two rows the table scan wins. Row counts follow DML and bump no
/// generation, so without this guard that decision would serve the table after it grew to any
/// size. On a hit the planner re-plans when the count moved by more than the same factor.</para>
/// </summary>
internal sealed record SingleTableDecision(
    string? IndexName,
    ScanDecisionKind Kind,
    double? Selectivity = null,
    long? RowDemand = null,
    long? TableRows = null);

/// <summary>How a cached single-table decision used its index. See <see cref="SingleTableDecision"/>.</summary>
internal enum ScanDecisionKind
{
    /// <summary>Primary-row scan; no index.</summary>
    TableScan,

    /// <summary>A lookup or bounded range scan whose bounds come from the query's predicates.</summary>
    PredicateScan,

    /// <summary>An unbounded index scan chosen to satisfy ORDER BY.</summary>
    OrderByIndexScan,

    /// <summary>An end-to-end index scan: the streaming DISTINCT/GROUP BY override or a user-forced index.</summary>
    FullIndexScan,
}
