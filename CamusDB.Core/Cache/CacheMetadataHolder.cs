
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// The outcome of the result cache for one statement, for the response. A transport creates one instance for each
/// autocommit <c>SELECT</c>, passes it to
/// <see cref="CamusDB.Core.CommandsExecutor.CommandExecutor.ExecuteSQLQuery"/>, and reads it after the last row.
///
/// <para><b>When it is filled.</b> <see cref="CachedStatementRunner"/> fills it: a hit and a bypass before the first
/// row, a miss after the last one. A statement with no hint leaves it as created, with no <see cref="CacheName"/>,
/// and the transport then leaves the cache fields out of the response.</para>
///
/// <para><b>More than one write.</b> A statement can run again, after a schema change or a serialization failure, and
/// each run reports. <see cref="Set"/> therefore writes every field, so nothing of a dropped run is left.</para>
///
/// <para><b>Thread safety:</b> not thread-safe; one instance per request.</para>
/// </summary>
public sealed class CacheMetadataHolder
{
    /// <summary>
    /// How the cache resolved this request. Defaults to <see cref="QueryCacheStatus.Bypass"/>
    /// so un-populated holders are safe to inspect.
    /// </summary>
    public QueryCacheStatus Status { get; private set; } = QueryCacheStatus.Bypass;

    /// <summary>
    /// Why the cache was bypassed or the entry was not stored. Relevant only when
    /// <see cref="Status"/> is <see cref="QueryCacheStatus.Bypass"/> or
    /// <see cref="QueryCacheStatus.EvictedBeforePublish"/>.
    /// </summary>
    public QueryCacheBypassReason BypassReason { get; private set; } = QueryCacheBypassReason.None;

    /// <summary>
    /// HLC timestamp at which the served cache entry was computed. Non-null only on a cache hit.
    /// </summary>
    public HLCTimestamp? CachedAtHlc { get; private set; }

    /// <summary>
    /// The age of the rows in milliseconds, from the read that made them (<see cref="CachedQueryResult.ReadAtMs"/>).
    /// Non-null only on a cache hit.
    /// </summary>
    public long? AgeMs { get; private set; }

    /// <summary>
    /// Whether a write of any node evicts the served entry, or only a write of this node
    /// (<see cref="CachedQueryResult.SeesEveryWrite"/>). Non-null only on a cache hit.
    /// </summary>
    public bool? SeesEveryWrite { get; private set; }

    /// <summary>
    /// Logical cache family name from the query hint. Non-null when the cache path was entered
    /// (regardless of whether the result was a hit, miss, or stale revalidation).
    /// </summary>
    public string? CacheName { get; private set; }

    /// <summary>Writes the outcome of one run over whatever an earlier run left.</summary>
    internal void Set(
        string cacheName, QueryCacheStatus status, QueryCacheBypassReason reason,
        HLCTimestamp? cachedAt = null, long? ageMs = null, bool? seesEveryWrite = null)
    {
        CacheName = cacheName;
        Status = status;
        BypassReason = reason;
        CachedAtHlc = cachedAt;
        AgeMs = ageMs;
        SeesEveryWrite = seesEveryWrite;
    }

    /// <summary>
    /// Converts <see cref="SeesEveryWrite"/> to the value that both transports report: which writes evict the served
    /// entry. A client that reads <c>local-writes</c> knows that a write of another node shows only after the TTL.
    /// </summary>
    public static string? ToEvictedByString(bool? seesEveryWrite) => seesEveryWrite switch
    {
        true  => "every-write",
        false => "local-writes",
        null  => null,
    };

    /// <summary>
    /// Converts <see cref="QueryCacheStatus"/> to the lowercase-kebab string value surfaced in
    /// the JSON response envelope.
    /// </summary>
    public static string ToStatusString(QueryCacheStatus status) => status switch
    {
        QueryCacheStatus.Hit                 => "hit",
        QueryCacheStatus.Miss                => "miss",
        QueryCacheStatus.StaleRevalidated    => "stale-revalidated",
        QueryCacheStatus.EvictedBeforePublish => "evicted-before-publish",
        _                                    => "bypass",
    };

    /// <summary>
    /// Converts <see cref="QueryCacheBypassReason"/> to the lowercase-kebab string value
    /// surfaced in the JSON response envelope. Returns <c>null</c> for <see cref="QueryCacheBypassReason.None"/>.
    /// </summary>
    public static string? ToBypassReasonString(QueryCacheBypassReason reason) => reason switch
    {
        QueryCacheBypassReason.InTransaction         => "in-transaction",
        QueryCacheBypassReason.NonDeterministic      => "non-deterministic",
        QueryCacheBypassReason.MultipleCacheHints    => "multiple-cache-hints",
        QueryCacheBypassReason.CacheDisabled         => "cache-disabled",
        QueryCacheBypassReason.InvalidCacheOptions   => "invalid-cache-options",
        QueryCacheBypassReason.OversizedResult       => "oversized-result",
        QueryCacheBypassReason.DependencyLimitExceeded => "dependency-limit",
        QueryCacheBypassReason.SchemaChanged         => "schema-changed",
        QueryCacheBypassReason.InFlightWrite         => "in-flight-write",
        QueryCacheBypassReason.StrictValidationLimit => "strict-validation-limit",
        QueryCacheBypassReason.UnsupportedStatementType => "unsupported-statement-type",
        QueryCacheBypassReason.Join                  => "join",
        QueryCacheBypassReason.DerivedSource         => "derived-source",
        QueryCacheBypassReason.InnerHint             => "inner-hint",
        QueryCacheBypassReason.CorrelatedSubquery    => "correlated-subquery",
        QueryCacheBypassReason.AsOfSystemTime        => "as-of-system-time",
        QueryCacheBypassReason.UnrecordedRead        => "unrecorded-read",
        QueryCacheBypassReason.TtlElapsed            => "ttl-elapsed",
        QueryCacheBypassReason.PreviousEdition       => "previous-edition",
        _                                            => null,
    };
}
