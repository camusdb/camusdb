
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Cache;

/// <summary>
/// Parsed options extracted from a <c>{cache=name}</c> table-reference hint.
///
/// <para>The hint is placed immediately after the table name (and optional alias) in a
/// <c>FROM</c> clause: <c>FROM orders {cache=recent_orders}</c>. It applies to the result of the complete
/// statement, also when the table is in a subquery (<see cref="HintedStatement"/>).</para>
///
/// <para><b>CacheName</b> is the logical cache family name. All queries that share the same
/// name, database, and result fingerprint compete for the same cached entry. Names are
/// lowercased at parse time by the grammar's <c>identifier</c> production (via
/// <c>ToLowerInvariant</c>), so comparisons are case-insensitive and locale-independent
/// at the SQL level.</para>
///
/// <para><b>TtlMs</b> overrides the server-default TTL for this specific entry. When null,
/// <see cref="CamusDB.Core.CamusDBOptions.QueryResultCacheDefaultTtlMs"/> applies.</para>
///
/// <para><b>IsStrict</b>: when true, each hit first compares the entry with the stored keys
/// (<see cref="StrictValidator"/>), so it shows every write that ended before it, on any node. When false, a write
/// of another node stays invisible until the TTL ends, also for a client that sent the causal token of that
/// write.</para>
/// </summary>
public sealed record CacheHintOptions(
    string CacheName,
    int? TtlMs = null,
    bool IsStrict = false);
