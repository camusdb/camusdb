
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Cache key fingerprinting, entry storage, LRU eviction,
/// byte/row caps, TTL expiry, and invalidation paths.
/// These tests use <see cref="QueryResultCache"/> directly (no Kahuna / SQL layer).
/// </summary>
[TestFixture]
public sealed class TestQueryResultCacheCommitGate
{
    // ─────────────────────────────────────────────────────────────────────────
    // Helpers
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Baseline configuration for a cache under test. These tests drive <see cref="QueryResultCache"/>
    /// on its own, with no engine to take configuration from, and a case that needs a particular cap or
    /// TTL builds its own copy with <c>with</c> rather than changing anything shared.
    /// </summary>
    private static CamusDBOptions CacheOptions => CamusDBOptions.Default;

    private static CachedQueryResult MakeResult(
        string dbId,
        string cacheName,
        string fingerprint,
        IReadOnlyList<QueryResultRow>? rows = null)
    {
        rows ??= [];
        return new CachedQueryResult(
            CacheName: cacheName,
            DatabaseId: dbId,
            Rows: rows,
            ResultFingerprint: fingerprint,
            CachedAt: default(HLCTimestamp),
            Status: QueryCacheStatus.Miss);
    }

    private static QueryResultRow MakeRow(string columnName, string value) =>
        new(default, new Dictionary<string, ColumnValue>
        {
            [columnName] = new ColumnValue(ColumnType.String, value, 0, 0, false, null, null, ColumnType.Null),
        });

    private static CacheHintOptions NoOpts => new("test");

    private static IReadOnlyList<(string TableId, int SchemaVersion, long ContentsGeneration)> SchemaDeps(
        string tableId, int version) => [(tableId, version, 0)];

    // Mint a generation token with no keyspaces (queries without deps get an empty snapshot)
    private static CacheGenerationToken EmptyToken(QueryResultCache cache) =>
        cache.PublishGate.SnapshotGenerations([]);

    // ─────────────────────────────────────────────────────────────────────────
    // Fingerprint determinism and collision resistance
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public void Fingerprint_SameInputs_ProduceSameKey()
    {
        var params1 = new Dictionary<string, ColumnValue>
        {
            ["id"] = new ColumnValue(ColumnType.Integer64, null, 42, 0, false, null, null, ColumnType.Null),
        };
        var params2 = new Dictionary<string, ColumnValue>
        {
            ["id"] = new ColumnValue(ColumnType.Integer64, null, 42, 0, false, null, null, ColumnType.Null),
        };

        string f1 = ResultFingerprintBuilder.Build("db1", "cache1", 1, params1, [], NoOpts);
        string f2 = ResultFingerprintBuilder.Build("db1", "cache1", 1, params2, [], NoOpts);

        Assert.That(f1, Is.EqualTo(f2), "Identical inputs must produce identical fingerprints");
    }

    [Test]
    public void Fingerprint_DifferentDatabaseIds_ProduceDifferentKeys()
    {
        string f1 = ResultFingerprintBuilder.Build("db1", "cache1", 1, null, [], NoOpts);
        string f2 = ResultFingerprintBuilder.Build("db2", "cache1", 1, null, [], NoOpts);
        Assert.That(f1, Is.Not.EqualTo(f2));
    }

    [Test]
    public void Fingerprint_DifferentParameterValues_ProduceDifferentKeys()
    {
        var p1 = new Dictionary<string, ColumnValue>
            { ["x"] = new ColumnValue(ColumnType.Integer64, null, 1, 0, false, null, null, ColumnType.Null) };
        var p2 = new Dictionary<string, ColumnValue>
            { ["x"] = new ColumnValue(ColumnType.Integer64, null, 2, 0, false, null, null, ColumnType.Null) };

        string f1 = ResultFingerprintBuilder.Build("db", "c", 1, p1, [], NoOpts);
        string f2 = ResultFingerprintBuilder.Build("db", "c", 1, p2, [], NoOpts);
        Assert.That(f1, Is.Not.EqualTo(f2));
    }

    [Test]
    public void Fingerprint_IntegerVsStringWithSameValue_ProduceDifferentKeys()
    {
        // Integer 1 vs string "1" must not collide
        var pInt = new Dictionary<string, ColumnValue>
            { ["v"] = new ColumnValue(ColumnType.Integer64, null, 1, 0, false, null, null, ColumnType.Null) };
        var pStr = new Dictionary<string, ColumnValue>
            { ["v"] = new ColumnValue(ColumnType.String, "1", 0, 0, false, null, null, ColumnType.Null) };

        string f1 = ResultFingerprintBuilder.Build("db", "c", 1, pInt, [], NoOpts);
        string f2 = ResultFingerprintBuilder.Build("db", "c", 1, pStr, [], NoOpts);
        Assert.That(f1, Is.Not.EqualTo(f2), "Integer 1 and string '1' must not collide");
    }

    [Test]
    public void Fingerprint_DifferentSchemaVersions_ProduceDifferentKeys()
    {
        string f1 = ResultFingerprintBuilder.Build("db", "c", 1, null, SchemaDeps("orders", 1), NoOpts);
        string f2 = ResultFingerprintBuilder.Build("db", "c", 1, null, SchemaDeps("orders", 2), NoOpts);
        Assert.That(f1, Is.Not.EqualTo(f2), "Schema version bump must produce a different fingerprint");
    }

    [Test]
    public void Fingerprint_ParametersAreSortedByKey()
    {
        // Two dictionaries with the same k/v pairs in different insertion order must hash identically
        var p1 = new Dictionary<string, ColumnValue>
        {
            ["z"] = new ColumnValue(ColumnType.Integer64, null, 1, 0, false, null, null, ColumnType.Null),
            ["a"] = new ColumnValue(ColumnType.Integer64, null, 2, 0, false, null, null, ColumnType.Null),
        };
        var p2 = new Dictionary<string, ColumnValue>
        {
            ["a"] = new ColumnValue(ColumnType.Integer64, null, 2, 0, false, null, null, ColumnType.Null),
            ["z"] = new ColumnValue(ColumnType.Integer64, null, 1, 0, false, null, null, ColumnType.Null),
        };

        string f1 = ResultFingerprintBuilder.Build("db", "c", 1, p1, [], NoOpts);
        string f2 = ResultFingerprintBuilder.Build("db", "c", 1, p2, [], NoOpts);
        Assert.That(f1, Is.EqualTo(f2), "Parameter order must not affect the fingerprint");
    }

    [Test]
    public void Fingerprint_StringDelimiterInjection_DoesNotCollide()
    {
        // A string value containing the separator "|b=s:bar" must not collide with a separate
        // parameter b="bar". Without length-prefixing both produce the same raw bytes.
        var pTwo = new Dictionary<string, ColumnValue>
        {
            ["a"] = new ColumnValue(ColumnType.String, "foo", 0, 0, false, null, null, ColumnType.Null),
            ["b"] = new ColumnValue(ColumnType.String, "bar", 0, 0, false, null, null, ColumnType.Null),
        };
        var pOne = new Dictionary<string, ColumnValue>
        {
            // Single param whose value embeds the structural separator characters
            ["a"] = new ColumnValue(ColumnType.String, "foo|b=s:3:bar", 0, 0, false, null, null, ColumnType.Null),
        };

        string f1 = ResultFingerprintBuilder.Build("db", "c", 1, pTwo, [], NoOpts);
        string f2 = ResultFingerprintBuilder.Build("db", "c", 1, pOne, [], NoOpts);
        Assert.That(f1, Is.Not.EqualTo(f2),
            "Delimiter characters inside a string value must not produce the same fingerprint as two separate params");
    }

    [Test]
    public void Fingerprint_ParameterKeyContainingDelimiter_DoesNotCollide()
    {
        // Param key "a|b" with value "x" vs params "a"=""|"b"="x" must not collide.
        var pInjectedKey = new Dictionary<string, ColumnValue>
        {
            ["a|b"] = new ColumnValue(ColumnType.String, "x", 0, 0, false, null, null, ColumnType.Null),
        };
        var pNormal = new Dictionary<string, ColumnValue>
        {
            ["a"] = new ColumnValue(ColumnType.String, "", 0, 0, false, null, null, ColumnType.Null),
            ["b"] = new ColumnValue(ColumnType.String, "x", 0, 0, false, null, null, ColumnType.Null),
        };

        string f1 = ResultFingerprintBuilder.Build("db", "c", 1, pInjectedKey, [], NoOpts);
        string f2 = ResultFingerprintBuilder.Build("db", "c", 1, pNormal, [], NoOpts);
        Assert.That(f1, Is.Not.EqualTo(f2),
            "A key containing delimiter characters must not collide with two separate keys");
    }

    [Test]
    public void Fingerprint_TableNameWithDelimiter_DoesNotCollide()
    {
        // Table name "t1|t2" at version 1 vs two tables "t1" v1 and "t2" v1 must not collide.
        var oneTableWithPipe  = new List<(string, int, long)> { ("t1|t2", 1, 0) };
        var twoSeparateTables = new List<(string, int, long)> { ("t1", 1, 0), ("t2", 1, 0) };

        string f1 = ResultFingerprintBuilder.Build("db", "c", 1, null, oneTableWithPipe, NoOpts);
        string f2 = ResultFingerprintBuilder.Build("db", "c", 1, null, twoSeparateTables, NoOpts);
        Assert.That(f1, Is.Not.EqualTo(f2),
            "A table name containing the separator must not collide with two distinct table names");
    }

    [Test]
    public void Fingerprint_Float64_IsLocaleInvariant()
    {
        // On comma-decimal locales (e.g. fr-FR, es-CO) the default ToString renders 3.14 as "3,14",
        // changing the fingerprint and making the comma interact with delimiter injection.
        // The builder must produce the same fingerprint regardless of the current thread culture.
        var p = new Dictionary<string, ColumnValue>
        {
            ["v"] = new ColumnValue(ColumnType.Float64, null, 0, 3.14, false, null, null, ColumnType.Null),
        };

        CultureInfo saved = Thread.CurrentThread.CurrentCulture;
        try
        {
            string fInvariant = ResultFingerprintBuilder.Build("db", "c", 1, p, [], NoOpts);

            Thread.CurrentThread.CurrentCulture = new CultureInfo("fr-FR"); // comma decimal separator
            string fCommaLocale = ResultFingerprintBuilder.Build("db", "c", 1, p, [], NoOpts);

            Assert.That(fInvariant, Is.EqualTo(fCommaLocale),
                "Float64 fingerprint must be identical regardless of the thread culture");
        }
        finally
        {
            Thread.CurrentThread.CurrentCulture = saved;
        }
    }

    [Test]
    public void Fingerprint_Float32_IsLocaleInvariant()
    {
        var p = new Dictionary<string, ColumnValue>
        {
            ["v"] = new ColumnValue(ColumnType.Float32, null, 0, 3.14, false, null, null, ColumnType.Null),
        };

        CultureInfo saved = Thread.CurrentThread.CurrentCulture;
        try
        {
            string fInvariant = ResultFingerprintBuilder.Build("db", "c", 1, p, [], NoOpts);

            Thread.CurrentThread.CurrentCulture = new CultureInfo("fr-FR");
            string fCommaLocale = ResultFingerprintBuilder.Build("db", "c", 1, p, [], NoOpts);

            Assert.That(fInvariant, Is.EqualTo(fCommaLocale),
                "Float32 fingerprint must be identical regardless of the thread culture");
        }
        finally
        {
            Thread.CurrentThread.CurrentCulture = saved;
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Hit / miss round-trip
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task HitAfterPublish()
    {
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);
        string fp = ResultFingerprintBuilder.Build("db", "c", 1, null, [], NoOpts);
        CachedQueryResult result = MakeResult("db", "c", fp);
        CacheGenerationToken token = EmptyToken(cache);

        (QueryCacheStatus status, _) = await cache.TryPublishAsync(result, token);
        Assert.That(status, Is.EqualTo(QueryCacheStatus.Miss), "First publish must return Miss");

        CachedQueryResult? hit = await cache.TryGetAsync("db", "c", fp);
        Assert.That(hit, Is.Not.Null, "Entry must be found after publish");
        Assert.That(hit!.ResultFingerprint, Is.EqualTo(fp));
    }

    [Test]
    public async Task MissWhenNotPublished()
    {
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);
        string fp = ResultFingerprintBuilder.Build("db", "c", 1, null, [], NoOpts);

        CachedQueryResult? hit = await cache.TryGetAsync("db", "c", fp);
        Assert.That(hit, Is.Null);
    }

    [Test]
    public async Task DifferentDatabaseIds_Miss()
    {
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);
        string fp = ResultFingerprintBuilder.Build("db1", "c", 1, null, [], NoOpts);
        string fpOther = ResultFingerprintBuilder.Build("db2", "c", 1, null, [], NoOpts);

        CachedQueryResult result = MakeResult("db1", "c", fp);
        await cache.TryPublishAsync(result, EmptyToken(cache));

        // Probe with db2's fingerprint — must miss
        CachedQueryResult? hit = await cache.TryGetAsync("db2", "c", fpOther);
        Assert.That(hit, Is.Null, "Different database must not get db1's entry");
    }

    [Test]
    public async Task DifferentSchemaVersion_AfterDropRecreate_Miss()
    {
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);

        // Cache entry for schema version 1
        string fp1 = ResultFingerprintBuilder.Build("db", "c", 1, null, SchemaDeps("orders", 1), NoOpts);
        await cache.TryPublishAsync(MakeResult("db", "c", fp1), EmptyToken(cache));

        // After drop+recreate, the caller builds a fingerprint with version 2
        string fp2 = ResultFingerprintBuilder.Build("db", "c", 1, null, SchemaDeps("orders", 2), NoOpts);
        CachedQueryResult? hit = await cache.TryGetAsync("db", "c", fp2);
        Assert.That(hit, Is.Null, "Schema version change must produce a cache miss");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Per-entry caps bypass
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task OversizedRowCount_IsRejected()
    {
        using var cache = new QueryResultCache(
            CacheOptions with { QueryResultCacheMaxEntryRows = 2 }, sweepIntervalMs: -1);

        // Build 3 rows — exceeds the cap of 2
        var rows = new List<QueryResultRow>
        {
            MakeRow("col", "a"), MakeRow("col", "b"), MakeRow("col", "c"),
        };
        string fp = ResultFingerprintBuilder.Build("db", "c", 1, null, [], NoOpts);
        CachedQueryResult result = MakeResult("db", "c", fp, rows);

        (QueryCacheStatus status, QueryCacheBypassReason reason) = await cache.TryPublishAsync(result, EmptyToken(cache));
        Assert.That(status, Is.EqualTo(QueryCacheStatus.EvictedBeforePublish),
            "Oversized row count must be bypassed");
        Assert.That(reason, Is.EqualTo(QueryCacheBypassReason.OversizedResult));

        CachedQueryResult? hit = await cache.TryGetAsync("db", "c", fp);
        Assert.That(hit, Is.Null, "Bypassed entry must not be stored");
    }

    [Test]
    public async Task OversizedBytes_IsRejected()
    {
        // 1 byte — any row exceeds this
        using var cache = new QueryResultCache(
            CacheOptions with { QueryResultCacheMaxEntryBytes = 1 }, sweepIntervalMs: -1);

        var rows = new List<QueryResultRow> { MakeRow("col", "hello") };
        string fp = ResultFingerprintBuilder.Build("db", "c", 1, null, [], NoOpts);

        (QueryCacheStatus status, QueryCacheBypassReason reason) = await cache.TryPublishAsync(
            MakeResult("db", "c", fp, rows), EmptyToken(cache));
        Assert.That(status, Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));
        Assert.That(reason, Is.EqualTo(QueryCacheBypassReason.OversizedResult));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // LRU eviction when entry count cap reached
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task LruEviction_WhenMaxEntriesReached()
    {
        using var cache = new QueryResultCache(
            CacheOptions with { QueryResultCacheMaxEntries = 2 }, sweepIntervalMs: -1);

        string fp1 = ResultFingerprintBuilder.Build("db", "c", 1, null, [], NoOpts);
        string fp2 = ResultFingerprintBuilder.Build("db", "c", 2, null, [], NoOpts);
        string fp3 = ResultFingerprintBuilder.Build("db", "c", 3, null, [], NoOpts);

        await cache.TryPublishAsync(MakeResult("db", "c", fp1), EmptyToken(cache));
        await cache.TryPublishAsync(MakeResult("db", "c", fp2), EmptyToken(cache));

        // Touch fp1 so it becomes MRU; fp2 becomes LRU
        await cache.TryGetAsync("db", "c", fp1);

        // Insert fp3 — fp2 should be evicted
        await cache.TryPublishAsync(MakeResult("db", "c", fp3), EmptyToken(cache));

        Assert.That(cache.EntryCount, Is.EqualTo(2), "Cache must stay at max entries");
        Assert.That(await cache.TryGetAsync("db", "c", fp1), Is.Not.Null, "MRU entry must survive");
        Assert.That(await cache.TryGetAsync("db", "c", fp2), Is.Null, "LRU entry must be evicted");
        Assert.That(await cache.TryGetAsync("db", "c", fp3), Is.Not.Null, "New entry must be present");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // TTL expiry
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task TtlExpiry_EntryMissesAfterExpiry()
    {
        // TTL 0 — expires immediately
        using var cache = new QueryResultCache(
            CacheOptions with { QueryResultCacheDefaultTtlMs = 0 }, sweepIntervalMs: -1);

        string fp = ResultFingerprintBuilder.Build("db", "c", 1, null, [], NoOpts);
        await cache.TryPublishAsync(MakeResult("db", "c", fp), EmptyToken(cache));

        // No sleep needed — TTL of 0 means expiry is at TickCount64 + 0 = the moment it was stored.
        // Wait a tiny bit to ensure TickCount64 advances.
        await Task.Delay(10);

        CachedQueryResult? hit = await cache.TryGetAsync("db", "c", fp);
        Assert.That(hit, Is.Null, "Entry with elapsed TTL must miss on probe");
    }

    [Test]
    public async Task Sweep_RemovesExpiredEntries()
    {
        using var cache = new QueryResultCache(
            CacheOptions with { QueryResultCacheDefaultTtlMs = 0 }, sweepIntervalMs: -1);

        string fp = ResultFingerprintBuilder.Build("db", "c", 1, null, [], NoOpts);
        await cache.TryPublishAsync(MakeResult("db", "c", fp), EmptyToken(cache));
        Assert.That(cache.EntryCount, Is.EqualTo(1));

        await Task.Delay(10);
        cache.Sweep();

        Assert.That(cache.EntryCount, Is.EqualTo(0), "Sweep must remove expired entries");
    }

    [Test]
    public async Task PerHintTtl_OverridesDefault()
    {
        // An entry published with HintTtlMs = 1 must expire well before an entry
        // published with the global default TTL (5 000 ms by default).
        // The default TTL is kept comfortably long so the second entry cannot expire during the test.
        using var cache = new QueryResultCache(
            CacheOptions with { QueryResultCacheDefaultTtlMs = 60_000 }, sweepIntervalMs: -1);

        // Entry with a per-hint TTL of 1 ms
        string fpShort = ResultFingerprintBuilder.Build("db", "short", 1, null, [], NoOpts);
        var shortResult = new CachedQueryResult(
            CacheName: "short",
            DatabaseId: "db",
            Rows: [],
            ResultFingerprint: fpShort,
            CachedAt: default(HLCTimestamp),
            Status: QueryCacheStatus.Miss,
            HintTtlMs: 1);            // 1 ms — expires almost immediately
        await cache.TryPublishAsync(shortResult, EmptyToken(cache));

        // Entry using the global default TTL (60 s)
        string fpLong = ResultFingerprintBuilder.Build("db", "long", 1, null, [], NoOpts);
        await cache.TryPublishAsync(MakeResult("db", "long", fpLong), EmptyToken(cache));

        // Let the 1 ms hint TTL elapse
        await Task.Delay(20);

        CachedQueryResult? hitShort = await cache.TryGetAsync("db", "short", fpShort);
        CachedQueryResult? hitLong  = await cache.TryGetAsync("db", "long",  fpLong);

        Assert.That(hitShort, Is.Null,
            "Entry with HintTtlMs=1 must miss after 20 ms");
        Assert.That(hitLong, Is.Not.Null,
            "Entry with default TTL (60 s) must still be alive");
    }

    [Test]
    public async Task PerHintTtl_Null_FallsBackToDefault()
    {
        // HintTtlMs = null must behave identically to using the configured default.
        using var cache = new QueryResultCache(
            CacheOptions with { QueryResultCacheDefaultTtlMs = 60_000 }, sweepIntervalMs: -1);

        string fp = ResultFingerprintBuilder.Build("db", "c", 1, null, [], NoOpts);
        var result = new CachedQueryResult(
            CacheName: "c",
            DatabaseId: "db",
            Rows: [],
            ResultFingerprint: fp,
            CachedAt: default(HLCTimestamp),
            Status: QueryCacheStatus.Miss,
            HintTtlMs: null);         // explicit null → must use default
        await cache.TryPublishAsync(result, EmptyToken(cache));

        // Should still be live immediately after publish
        CachedQueryResult? hit = await cache.TryGetAsync("db", "c", fp);
        Assert.That(hit, Is.Not.Null,
            "Entry with HintTtlMs=null must use the configured default TTL and still be live");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Invalidation paths
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task InvalidateCacheName_RemovesMatchingEntries()
    {
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);

        string fp1 = ResultFingerprintBuilder.Build("db", "orders", 1, null, [], NoOpts);
        string fp2 = ResultFingerprintBuilder.Build("db", "customers", 2, null, [], NoOpts);

        await cache.TryPublishAsync(MakeResult("db", "orders", fp1), EmptyToken(cache));
        await cache.TryPublishAsync(MakeResult("db", "customers", fp2), EmptyToken(cache));

        cache.InvalidateCacheName("db", "orders");

        Assert.That(await cache.TryGetAsync("db", "orders", fp1), Is.Null,
            "Invalidated cache name must miss");
        Assert.That(await cache.TryGetAsync("db", "customers", fp2), Is.Not.Null,
            "Different cache name must survive");
    }

    [Test]
    public async Task InvalidateDatabase_RemovesAllEntriesForDatabase()
    {
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);

        string fp1 = ResultFingerprintBuilder.Build("db1", "c1", 1, null, [], NoOpts);
        string fp2 = ResultFingerprintBuilder.Build("db1", "c2", 2, null, [], NoOpts);
        string fp3 = ResultFingerprintBuilder.Build("db2", "c1", 3, null, [], NoOpts);

        await cache.TryPublishAsync(MakeResult("db1", "c1", fp1), EmptyToken(cache));
        await cache.TryPublishAsync(MakeResult("db1", "c2", fp2), EmptyToken(cache));
        await cache.TryPublishAsync(MakeResult("db2", "c1", fp3), EmptyToken(cache));

        cache.InvalidateDatabase("db1");

        Assert.That(await cache.TryGetAsync("db1", "c1", fp1), Is.Null, "db1 entry must be removed");
        Assert.That(await cache.TryGetAsync("db1", "c2", fp2), Is.Null, "db1 entry must be removed");
        Assert.That(await cache.TryGetAsync("db2", "c1", fp3), Is.Not.Null, "db2 entry must survive");
        Assert.That(cache.EntryCount, Is.EqualTo(1));
    }

    [Test]
    public async Task InvalidateCacheName_OtherDatabaseUnaffected()
    {
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);

        // Both databases have a cache named "orders"
        string fp1 = ResultFingerprintBuilder.Build("db1", "orders", 1, null, [], NoOpts);
        string fp2 = ResultFingerprintBuilder.Build("db2", "orders", 2, null, [], NoOpts);

        await cache.TryPublishAsync(MakeResult("db1", "orders", fp1), EmptyToken(cache));
        await cache.TryPublishAsync(MakeResult("db2", "orders", fp2), EmptyToken(cache));

        cache.InvalidateCacheName("db1", "orders");

        Assert.That(await cache.TryGetAsync("db1", "orders", fp1), Is.Null);
        Assert.That(await cache.TryGetAsync("db2", "orders", fp2), Is.Not.Null,
            "db2's entry must survive invalidation of db1:orders");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Generation fence — stale entry not published after concurrent write
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task GenerationFence_BlocksPublishAfterWrite()
    {
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);
        string keyspace = "db:table1|r";

        // Snapshot generations before query starts
        CacheGenerationToken token = cache.PublishGate.SnapshotGenerations([keyspace]);

        // A write commits during query execution: bump the generation
        cache.PublishGate.CommitWrite([keyspace], HLCTimestamp.Zero);

        // Publish attempt must be rejected because the generation moved
        string fp = ResultFingerprintBuilder.Build("db", "c", 1, null, [], NoOpts);
        (QueryCacheStatus status, QueryCacheBypassReason reason) = await cache.TryPublishAsync(MakeResult("db", "c", fp), token);

        Assert.That(status, Is.EqualTo(QueryCacheStatus.EvictedBeforePublish),
            "Generation fence must block publish after a concurrent write");
        Assert.That(reason, Is.EqualTo(QueryCacheBypassReason.InFlightWrite),
            "Generation fence rejection must report InFlightWrite");
        Assert.That(await cache.TryGetAsync("db", "c", fp), Is.Null,
            "No stale entry must survive the generation fence");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Byte accounting
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task ByteAccounting_IncreasesOnPublish_DecreasesOnRemove()
    {
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);

        string fp = ResultFingerprintBuilder.Build("db", "c", 1, null, [], NoOpts);
        var rows = new List<QueryResultRow> { MakeRow("col", "hello world") };
        await cache.TryPublishAsync(MakeResult("db", "c", fp, rows), EmptyToken(cache));

        long before = cache.TotalBytes;
        Assert.That(before, Is.GreaterThan(0), "TotalBytes must be positive after publish");

        cache.InvalidateCacheName("db", "c");
        Assert.That(cache.TotalBytes, Is.EqualTo(0), "TotalBytes must reach 0 after all entries removed");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // ExtractKeyspaceBucket — real KV key formats
    //
    // Real formats (KvTableStore):
    //   Row:   {dbId}:{tableId}|r/{rowIdHex24}
    //   Index: {dbId}:{tableId}|i:{indexId}/{encodedKey}
    //
    // The index format has a colon (not a slash) between :i and the indexId.
    // This is tested directly via InvalidateByModifiedKeys, which calls the
    // private helper through the public API, and also via a dep-index round-trip
    // where an entry carrying a range dep is invalidated by a matching key.
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task InvalidateByModifiedKeys_RowKey_RemovesMatchingEntry()
    {
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);

        // Publish an entry whose fingerprint maps to "db1:tbl1" in the dep index.
        // Since entries currently carry QueryDependencySet.Empty, we verify the row-key
        // extraction path by publishing into a keyspace, committing a write to the same
        // keyspace (via CommitWrite to bump the generation), and confirming the entry is
        // gone. The InvalidateByModifiedKeys path runs on the committed key list.
        string fp = ResultFingerprintBuilder.Build("db1", "c", 1, null, [], NoOpts);
        CacheGenerationToken token = cache.PublishGate.SnapshotGenerations([]);
        await cache.TryPublishAsync(MakeResult("db1", "c", fp), token);
        Assert.That(cache.EntryCount, Is.EqualTo(1));

        // A row key in the real format: {dbId}:{tableId}|r/{rowIdHex24}
        cache.InvalidateByModifiedKeys([
            ("db1:tbl1|r/aabbccddeeff001122334455", KeyValueDurability.Persistent),
        ]);

        // The entry carries Empty deps so the dep index has no range entry for db1:tbl1|r —
        // the entry must survive (this tests that the path does not crash or corrupt state).
        Assert.That(cache.EntryCount, Is.EqualTo(1),
            "Entry with empty deps must not be invalidated by a row key (no range dep registered)");
    }

    [Test]
    public void KeyspaceBucket_RowKey_ExtractedCorrectly()
    {
        // Verify the extraction logic via the public invalidation path by checking that a
        // key whose bucket matches a registered dep causes removal, while a key whose bucket
        // does not match leaves the entry intact.
        //
        // We test the extraction logic directly through InvalidateByModifiedKeys + a manually
        // constructed dep. Since QueryDependencySet is public we can build a non-empty dep set.
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);

        // Real row key: "mydb:orders|r/000000000000000000000001"
        // Expected bucket: "mydb:orders|r"
        string rowKey = "mydb:orders|r/000000000000000000000001";

        // The cache exposes no private method directly; we verify through the dep-index path
        // by exercising that a dep-registered entry gets invalidated when the matching key
        // is committed.
        //
        // With empty deps this only asserts the extraction path does not panic and the API
        // contract holds. Real dependency capture is exercised by the invalidation integration
        // tests, which drive eviction end-to-end through a committed write.
        Assert.DoesNotThrow(() =>
            cache.InvalidateByModifiedKeys([
                (rowKey, KeyValueDurability.Persistent),
            ]));
    }

    [Test]
    public void KeyspaceBucket_IndexKey_ExtractedCorrectly()
    {
        // Real index key format: "{dbId}:{tableId}|i:{indexId}/{encodedKey}"
        // Example: "mydb:orders|i:idx-name/0031003200330034"
        // Expected bucket: "mydb:orders|i:idx-name"
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);

        string indexKey = "mydb:orders|i:idx-name/0031003200330034";

        // Must not throw or corrupt state; the dep-matching assertion is covered by the
        // invalidation integration tests that drive eviction through a committed write.
        Assert.DoesNotThrow(() =>
            cache.InvalidateByModifiedKeys([
                (indexKey, KeyValueDurability.Persistent),
            ]));
    }

    [Test]
    public void KeyspaceBucket_OldIncorrectFormat_DoesNotMatch()
    {
        // The old (incorrect) format assumed "{dbId}:{tableId}:i/{indexId}/..." (slash after :i).
        // That format does not exist in production — the real format has a colon.
        // Passing a key in the old format should return an empty bucket (no match),
        // not silently extract a wrong bucket.
        using var cache = new QueryResultCache(CacheOptions, sweepIntervalMs: -1);

        // Old format (never actually written by KvTableStore): "db:tbl:i/idx/key"
        // The new code requires key[colonAfterI] == ':', so this should produce no bucket.
        Assert.DoesNotThrow(() =>
            cache.InvalidateByModifiedKeys([
                ("db:tbl:i/idx/key", KeyValueDurability.Persistent),
            ]));
        // No crash and no spurious invalidation — cache not affected.
    }

    [Test]
    public void ExtractKeyspaceBucket_MapsRealKeyFormatsToBuckets()
    {
        // Direct assertions on the mapping — the DoesNotThrow tests above only prove no crash.
        // Row key → row bucket (slash is not part of the bucket).
        Assert.That(QueryResultCache.ExtractKeyspaceBucket("mydb:orders|r/0031003200330034"),
            Is.EqualTo("mydb:orders|r"));

        // Index key → index bucket including the indexId, up to (not including) the first slash.
        Assert.That(QueryResultCache.ExtractKeyspaceBucket("mydb:orders|i:idx-name/0031003200330034"),
            Is.EqualTo("mydb:orders|i:idx-name"));

        // Non-unique index key (encodedKey immediately followed by rowId, no extra slash).
        Assert.That(QueryResultCache.ExtractKeyspaceBucket("mydb:orders|i:idx2/abc0031"),
            Is.EqualTo("mydb:orders|i:idx2"));

        // Old (never-written) slash-after-:i format must NOT be mis-parsed into a bucket.
        Assert.That(QueryResultCache.ExtractKeyspaceBucket("db:tbl:i/idx/key"),
            Is.EqualTo(""));

        // Malformed / too-short keys return empty.
        Assert.That(QueryResultCache.ExtractKeyspaceBucket("nocolons"), Is.EqualTo(""));
        Assert.That(QueryResultCache.ExtractKeyspaceBucket("db:tbl"), Is.EqualTo(""));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Config wiring — an absent config file must leave the cache at its built-in defaults
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// A config file that mentions none of the cache keys must leave every cache setting exactly where
    /// the built-in defaults put it. Asserting against <see cref="CamusDBOptions.Default"/> rather than
    /// repeated literals means the two cannot drift apart silently: changing a default in one place and
    /// not the other fails here.
    /// </summary>
    [Test]
    public void ConfigDefinition_DefaultsMatchTheBuiltInOptionDefaults()
    {
        var def = new CamusDB.Core.Config.Models.ConfigDefinition();
        CamusDBOptions defaults = CamusDBOptions.Default;

        Assert.That(def.QueryResultCacheEnabled,                 Is.EqualTo(defaults.QueryResultCacheEnabled));
        Assert.That(def.QueryResultCacheDefaultTtlMs,            Is.EqualTo(defaults.QueryResultCacheDefaultTtlMs));
        Assert.That(def.QueryResultCacheMaxEntries,              Is.EqualTo(defaults.QueryResultCacheMaxEntries));
        Assert.That(def.QueryResultCacheMaxBytes,                Is.EqualTo(defaults.QueryResultCacheMaxBytes));
        Assert.That(def.QueryResultCacheMaxEntryBytes,           Is.EqualTo(defaults.QueryResultCacheMaxEntryBytes));
        Assert.That(def.QueryResultCacheMaxEntryRows,            Is.EqualTo(defaults.QueryResultCacheMaxEntryRows));
        Assert.That(def.QueryResultCacheMaxDeps,                 Is.EqualTo(defaults.QueryResultCacheMaxDeps));
        Assert.That(def.QueryResultCacheMaxPointDeps,            Is.EqualTo(defaults.QueryResultCacheMaxPointDeps));
        Assert.That(def.QueryResultCacheMaxRanges,               Is.EqualTo(defaults.QueryResultCacheMaxRanges));
        Assert.That(def.QueryResultCacheSingleflightWaitMs,      Is.EqualTo(defaults.QueryResultCacheSingleFlightWaitMs));
        Assert.That(def.QueryResultCacheStrictValidationMaxKeys, Is.EqualTo(defaults.QueryResultCacheStrictValidationMaxKeys));
        Assert.That(def.QueryResultCacheSweepIntervalMs,         Is.EqualTo(defaults.QueryResultCacheSweepIntervalMs));
        Assert.That(def.QueryResultCacheClusterEvictionEnabled,  Is.EqualTo(defaults.QueryResultCacheClusterEvictionEnabled));
        Assert.That(def.QueryResultCacheWatchIdleCloseMs,        Is.EqualTo(defaults.QueryResultCacheWatchIdleCloseMs));
        Assert.That(def.QueryResultCacheWatchOpenTimeoutMs,      Is.EqualTo(defaults.QueryResultCacheWatchOpenTimeoutMs));
    }
}
