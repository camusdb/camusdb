
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Config;
using CamusDB.Core.Transactions;
using CamusDB.Core.Transactions.Models;
using Kommander.Time;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Tests for the strict-validation read path (<c>{cache=name, strict}</c>).
///
/// Strict cache hits are validated against current KV state before rows are served.
/// These tests exercise:
/// <list type="bullet">
///   <item><description>TTL expiry: expired entries are swept on probe and return a miss.</description></item>
///   <item><description>StrictValidator: stale point/range deps are detected and entries evicted.</description></item>
///   <item><description>Probe limit: too many deps cause fail-closed eviction.</description></item>
///   <item><description>Autocommit bypass: strict SELECTs with ReadTimestamp=Zero never publish.</description></item>
///   <item><description>Non-strict entries are served without KV validation.</description></item>
/// </list>
/// </summary>
[TestFixture]
// Serial: boots an embedded Kahuna node per test. Running node-booting fixtures concurrently
// multiplies live nodes and is what exhausted memory in the suite before they were serialized.
[NonParallelizable]
public sealed class TestQueryResultCacheStrictValidation : CommandsExecutor.BaseTest
{
    private QueryResultCache? _cache;

    /// <summary>
    /// Every engine this fixture builds gets its own cache, and honours <paramref name="options"/>.
    /// The options-taking overload is the one to override: the parameterless factory routes through it,
    /// so a test that asks for particular cache limits still gets the injected cache.
    /// </summary>
    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        _cache = new QueryResultCache(options, sweepIntervalMs: -1);
        CommandValidator validator = new(options);
        CatalogsManager catalogsManager = new(logger);
        return new(validator, catalogsManager, logger, options,
                   sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false,
                   cache: _cache);
    }

    /// <summary>
    /// The cache the last-built engine uses. A test that never builds an engine (it drives the
    /// cache directly) gets a standalone cache with the fixture options, so it runs the same alone
    /// as after another test of this class.
    /// </summary>
    private QueryResultCache Cache => _cache ??= new QueryResultCache(Options, sweepIntervalMs: -1);

    [SetUp]
    public void ForgetTheCacheOfTheLastTest() => _cache = null;

    // ─────────────────────────────────────────────────────────────────────────
    // Helpers
    // ─────────────────────────────────────────────────────────────────────────

    private static async Task<List<QueryResultRow>> SelectAllStrict(
        string dbname, CommandExecutor executor, string cacheName)
    {
        KvTransaction readTx = KvTransaction.CreateReadOnly();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(readTx, dbname,
                $"SELECT * FROM orders{{cache={cacheName}, strict}}",
                null));
        List<QueryResultRow> rows = new();
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);
        return rows;
    }

    private static async Task<List<QueryResultRow>> SelectAll(
        string dbname, CommandExecutor executor, string cacheName)
    {
        KvTransaction readTx = KvTransaction.CreateReadOnly();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(readTx, dbname,
                $"SELECT * FROM orders{{cache={cacheName}}}",
                null));
        List<QueryResultRow> rows = new();
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);
        return rows;
    }

    private static async Task CreateOrdersTable(string dbname, DatabaseDescriptor database, CommandExecutor executor)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            tx, dbname,
            "CREATE TABLE orders (id STRING NOT NULL PRIMARY KEY, amount int64 NOT NULL)",
            null));
    }

    private static async Task InsertOrder(string dbname, DatabaseDescriptor database, CommandExecutor executor,
        string id, int amount)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname,
            $"INSERT INTO orders (id, amount) VALUES (\"{id}\", {amount})", null));
        await database.Transactions.CommitAsync(tx);
    }

    private static CachedQueryResult MakeStrictResult(
        string cacheName, string dbId, IReadOnlyList<QueryResultRow> rows, string fp = "test-fp")
        => new(
            CacheName: cacheName,
            DatabaseId: dbId,
            Rows: rows,
            ResultFingerprint: fp,
            CachedAt: HLCTimestamp.Zero,
            Status: QueryCacheStatus.Miss,
            HintIsStrict: true);

    // ─────────────────────────────────────────────────────────────────────────
    // Test 1: TTL expiry — expired entry is swept on probe, returns miss
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// An entry injected with a 1 ms TTL must be reported as a miss once it expires.
    /// <see cref="QueryResultCache.TryGetWithDepsAsync"/> removes the expired entry on probe.
    /// </summary>
    [Test]
    public async Task TryGetWithDeps_ExpiredEntry_ReturnsNullAndRemovesEntry()
    {
        const string dbId = "db1";
        const string cacheName = "orders";
        const string fp = "test-fp-ttl";

        var result = new CachedQueryResult(
            CacheName: cacheName,
            DatabaseId: dbId,
            Rows: [],
            ResultFingerprint: fp,
            CachedAt: HLCTimestamp.Zero,
            Status: QueryCacheStatus.Miss,
            HintIsStrict: true);

        Cache.InjectEntryForTest(result, QueryDependencySet.Empty, ttlMs: 1);
        Assert.That(Cache.EntryCount, Is.EqualTo(1));

        await Task.Delay(5); // let TTL expire

        var hit = await Cache.TryGetWithDepsAsync(dbId, cacheName, fp);
        Assert.That(hit, Is.Null, "Expired entry must return null on probe");
        Assert.That(Cache.EntryCount, Is.EqualTo(0), "Expired entry must be removed on probe");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Test 2: StrictValidator — stale range dep detected, entry invalid
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// <see cref="StrictValidator.ValidateAsync"/> returns <c>false</c> when any key in a
    /// range dep has <c>LastModified &gt; CachedAt</c>. An injected entry with
    /// <c>CachedAt=HLCTimestamp.Zero</c> is guaranteed stale because all committed rows
    /// have <c>LastModified &gt; Zero</c>.
    /// </summary>
    [Test]
    public async Task StrictValidator_StaleRangeDep_ReturnsFalse()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        TrackDatabase(dbname, executor);

        await CreateOrdersTable(dbname, database, executor);
        await InsertOrder(dbname, database, executor, "o1", 10);

        // First SELECT populates cache entry (non-strict).
        List<QueryResultRow> staleRows = await SelectAll(dbname, executor, "orders_val");

        TableSchema ordersSchema = database.Schema.Tables["orders"];

        var staleResult = MakeStrictResult("orders_val", database.Id, staleRows, "test-fp-range");

        // Range dep pointing to the real orders row keyspace.
        var deps = new QueryDependencySet(
            rangeDeps: [$"{database.Id}:{ordersSchema.Id}|r"],
            pointDeps: [],
            schemaDeps: []);

        // Validate: range scan will find rows with LastModified > Zero → stale.
        StrictValidation answer = await StrictValidator.ValidateAsync(
            staleResult, deps, TestNode!.Clock.Now(), database.Options, TestNode!.Kahuna, default);

        Assert.That(answer, Is.EqualTo(StrictValidation.Stale),
            "A range dep covering rows written after CachedAt=Zero must fail validation");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Test 2b: StrictValidator — stale point dep (LastModified > CachedAt) → invalid
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// <see cref="StrictValidator.ValidateAsync"/> returns <c>false</c> when a point dep's
    /// <c>LastModified</c> is greater than the entry's <c>CachedAt</c>. An injected result
    /// with <c>CachedAt=HLCTimestamp.Zero</c> guarantees this: every committed row has
    /// <c>LastModified &gt; Zero</c>.
    /// </summary>
    [Test]
    public async Task StrictValidator_StalePointDep_LastModifiedAfterCachedAt_ReturnsFalse()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        TrackDatabase(dbname, executor);

        await CreateOrdersTable(dbname, database, executor);
        await InsertOrder(dbname, database, executor, "o1", 10);

        List<QueryResultRow> fetchedRows = await SelectAll(dbname, executor, "pt_stale_tmp");
        Assert.That(fetchedRows, Has.Count.EqualTo(1));

        TableSchema ordersSchema = database.Schema.Tables["orders"];
        string rowPointKey = $"{database.Id}:{ordersSchema.Id}|r/{fetchedRows[0].RowId}";

        var staleResult = MakeStrictResult("pt_stale", database.Id, fetchedRows, "test-fp-point-stale");

        // Point dep: the row was committed after Zero, so LastModified > CachedAt=Zero.
        var deps = new QueryDependencySet(
            rangeDeps: [],
            pointDeps: [rowPointKey],
            schemaDeps: []);

        StrictValidation answer = await StrictValidator.ValidateAsync(
            staleResult, deps, TestNode!.Clock.Now(), database.Options, TestNode!.Kahuna, default);

        Assert.That(answer, Is.EqualTo(StrictValidation.Stale),
            "A point dep whose row has LastModified > CachedAt must fail validation (stale update detected)");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Test 2c: StrictValidator — absent point dep (deleted row) → invalid
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// <see cref="StrictValidator.ValidateAsync"/> returns <c>false</c> when a point dep
    /// key no longer exists in Kahuna (<c>DoesNotExist</c>), indicating the row was physically
    /// deleted. This is the critical case that range scans cannot detect — a deleted key has no
    /// <c>LastModified</c> entry, so without the point dep the validator would incorrectly
    /// return <c>true</c> and serve stale rows that include the deleted row.
    /// </summary>
    [Test]
    public async Task StrictValidator_AbsentPointDep_DeletedRow_ReturnsFalse()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        TrackDatabase(dbname, executor);

        await CreateOrdersTable(dbname, database, executor);
        await InsertOrder(dbname, database, executor, "o1", 10);

        // Capture the row before it is deleted.
        List<QueryResultRow> fetchedRows = await SelectAll(dbname, executor, "pt_del_tmp");
        Assert.That(fetchedRows, Has.Count.EqualTo(1));

        TableSchema ordersSchema = database.Schema.Tables["orders"];
        string rowPointKey = $"{database.Id}:{ordersSchema.Id}|r/{fetchedRows[0].RowId}";

        // Delete the row so its KV key no longer exists in Kahuna.
        KvTransaction txDel = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(
            txDel, dbname, "DELETE FROM orders WHERE id = \"o1\"", null));
        await database.Transactions.CommitAsync(txDel);

        var staleResult = MakeStrictResult("pt_del", database.Id, fetchedRows, "test-fp-point-del");

        // Point dep: the key was deleted — DoesNotExist in Kahuna.
        var deps = new QueryDependencySet(
            rangeDeps: [],
            pointDeps: [rowPointKey],
            schemaDeps: []);

        StrictValidation answer = await StrictValidator.ValidateAsync(
            staleResult, deps, TestNode!.Clock.Now(), database.Options, TestNode!.Kahuna, default);

        Assert.That(answer, Is.EqualTo(StrictValidation.Stale),
            "A point dep whose row was deleted (DoesNotExist) must fail validation");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Test 4: StrictValidator — an entry with no keys passes
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// <see cref="StrictValidator.ValidateAsync"/> returns <c>true</c> when the entry has no key
    /// and no range to compare. The schema of an entry has a check of its own
    /// (<see cref="CatalogDependencyCheck"/>).
    /// </summary>
    [Test]
    public async Task StrictValidator_NoPointOrRange_ReturnsTrue()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        TrackDatabase(dbname, executor);

        await CreateOrdersTable(dbname, database, executor);

        TableSchema ordersSchema = database.Schema.Tables["orders"];

        // Make a fake result whose CachedAt is far in the future so even if probed, nothing
        // would be newer (but since there are no KV deps to probe, this is moot).
        var validResult = new CachedQueryResult(
            CacheName: "orders_valid",
            DatabaseId: database.Id,
            Rows: [],
            ResultFingerprint: "test-fp-valid",
            CachedAt: new HLCTimestamp(0, long.MaxValue, 0),
            Status: QueryCacheStatus.Miss,
            HintIsStrict: true);

        var deps = new QueryDependencySet(
            rangeDeps: [],
            pointDeps: [],
            schemaDeps: [(ordersSchema.Id!, ordersSchema.Version, 0L)]);

        StrictValidation answer = await StrictValidator.ValidateAsync(
            validResult, deps, TestNode!.Clock.Now(), database.Options, TestNode!.Kahuna, default);

        Assert.That(answer, Is.EqualTo(StrictValidation.Valid),
            "An entry with no KV deps must pass validation");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Test 5: StrictValidator — probe limit exceeded, fail closed
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// An entry with more keys than <see cref="CamusDBOptions.QueryResultCacheStrictValidationMaxKeys"/> is not checked,
    /// and the answer does not say that its data changed.
    /// </summary>
    [Test]
    public async Task StrictValidator_ProbeLimitExceeded_KnowsNothing([Values(2, 3)] int keys)
    {
        // The validator reads its probe limit from the database's own options, so the ceiling is part of
        // how this database is created.
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(
            Options with { QueryResultCacheStrictValidationMaxKeys = 2 });
        TrackDatabase(dbname, executor);

        await CreateOrdersTable(dbname, database, executor);

        var staleResult = MakeStrictResult("orders_limit", database.Id, [], "test-fp-limit");

        // The keys do not exist, so a check that reads them finds a change.
        var deps = new QueryDependencySet(
            rangeDeps: [],
            pointDeps: [.. Enumerable.Range(1, keys).Select(key => $"fake-key-{key}")],
            schemaDeps: []);

        StrictValidation answer = await StrictValidator.ValidateAsync(
            staleResult, deps, TestNode!.Clock.Now(), database.Options, TestNode!.Kahuna, default);

        Assert.That(answer, Is.EqualTo(keys > 2 ? StrictValidation.LimitReached : StrictValidation.Stale));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Test 6: InvalidateEntry removes the result that was observed, and no other
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// A reader keeps the entry that it found while it compares it with the store. A write evicts that entry in the
    /// meantime, and another reader stores a new one under the same key. The first reader then rejects the entry that
    /// it checked, and the new one must stay.
    /// </summary>
    [Test]
    public async Task InvalidateEntry_LeavesTheEntryThatReplacedTheObservedOne()
    {
        using QueryResultCache cache = new(Options, sweepIntervalMs: -1);

        CachedQueryResult Result(string fingerprint) => new(
            CacheName: "c", DatabaseId: "db1", Rows: [], ResultFingerprint: fingerprint,
            CachedAt: HLCTimestamp.Zero, Status: QueryCacheStatus.Miss, HintIsStrict: true);

        async Task<CachedQueryResult?> Probe(string fingerprint) => (await cache.TryGetWithDepsAsync("db1", "c", fingerprint))?.Result;

        await cache.TryPublishAsync(Result("fp-1"), cache.PublishGate.SnapshotGenerations([]), QueryDependencySet.Empty);
        await cache.TryPublishAsync(Result("fp-2"), cache.PublishGate.SnapshotGenerations([]), QueryDependencySet.Empty);
        CachedQueryResult observed = (await Probe("fp-1"))!;

        cache.InvalidateEntry(observed);
        Assert.That(await Probe("fp-1"), Is.Null);
        Assert.That(await Probe("fp-2"), Is.Not.Null, "another statement");

        await cache.TryPublishAsync(Result("fp-1"), cache.PublishGate.SnapshotGenerations([]), QueryDependencySet.Empty);
        cache.InvalidateEntry(observed);
        Assert.That(await Probe("fp-1"), Is.Not.Null, "the entry that replaced the observed one");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Test 7: strict hint + autocommit never publishes
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// An autocommit SELECT runs with <see cref="KvTransaction.CreateReadOnly"/>, which sets
    /// <c>ReadTimestamp=HLCTimestamp.Zero</c>. A <c>{cache=name, strict}</c> hint on such a
    /// query must bypass publication because <c>CachedAt=Zero</c> would make every subsequent
    /// strict validation fail.
    /// </summary>
    [Test]
    public async Task StrictHint_AutocommitReadOnly_DoesNotPopulateCache()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        TrackDatabase(dbname, executor);

        await CreateOrdersTable(dbname, database, executor);
        await InsertOrder(dbname, database, executor, "o1", 99);

        // Autocommit strict SELECT — ReadTimestamp=Zero, must not publish.
        List<QueryResultRow> rows = await SelectAllStrict(dbname, executor, "strict_auto");
        Assert.That(rows, Has.Count.EqualTo(1), "Live rows must still be returned");
        Assert.That(Cache.EntryCount, Is.EqualTo(0),
            "Strict query with CachedAt=Zero must never populate the cache");

        // Running it again also misses (never populates).
        List<QueryResultRow> rows2 = await SelectAllStrict(dbname, executor, "strict_auto");
        Assert.That(rows2, Has.Count.EqualTo(1));
        Assert.That(Cache.EntryCount, Is.EqualTo(0), "Cache must remain empty after repeated strict autocommit reads");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Test 8: non-strict entries ARE published and served without validation
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// A non-strict SELECT with <c>ReadTimestamp=Zero</c> (autocommit) still publishes to
    /// the cache. A second SELECT must serve the cached rows and not probe Kahuna.
    /// </summary>
    [Test]
    public async Task NonStrictHint_AutocommitReadOnly_PublishesAndServes()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        TrackDatabase(dbname, executor);

        await CreateOrdersTable(dbname, database, executor);
        await InsertOrder(dbname, database, executor, "o1", 7);

        // First non-strict SELECT — cache miss, publishes.
        List<QueryResultRow> first = await SelectAll(dbname, executor, "ns_cache");
        Assert.That(first, Has.Count.EqualTo(1));
        Assert.That(Cache.EntryCount, Is.EqualTo(1), "Non-strict autocommit SELECT must publish to the cache");

        // Second SELECT — must be a cache hit (no new publish).
        List<QueryResultRow> second = await SelectAll(dbname, executor, "ns_cache");
        Assert.That(second, Has.Count.EqualTo(1), "Second SELECT must return cached rows");
        Assert.That(Cache.EntryCount, Is.EqualTo(1), "Cache must still have exactly one entry after a hit");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Test 9: strict entry with truncated point deps is never published
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// When a strict query fetches more rows than <see cref="CamusDBOptions.QueryResultCacheMaxPointDeps"/>,
    /// <see cref="QueryDependencyCollector.PointDepsTruncated"/> is set. A physical delete of
    /// an untracked row would be invisible to strict validation — the deleted key is gone from
    /// Kahuna and the range scan finds nothing newer than <c>CachedAt</c>. Publishing such an
    /// entry would cause <see cref="StrictValidator"/> to incorrectly return <see langword="true"/>
    /// and serve stale rows. The publish must be bypassed.
    ///
    /// <para>Non-strict entries are unaffected: same-node <c>InvalidateByModifiedKeys</c> range
    /// matching catches deletes regardless of point capping.</para>
    /// </summary>
    [Test]
    public async Task StrictCollector_PointDepsTruncated_BypassesPublish()
    {
        // A point-dep cap of 1, so a 2-row result forces truncation.
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(
        Options with { QueryResultCacheMaxPointDeps = 1 });
        TrackDatabase(dbname, executor);

        await CreateOrdersTable(dbname, database, executor);
        await InsertOrder(dbname, database, executor, "o1", 1);
        await InsertOrder(dbname, database, executor, "o2", 2);

        // Non-strict SELECT with 2 rows: point-dep cap=1, one dep truncated, but non-strict
        // entries are exempt — the entry IS published (range dep covers the bucket).
        List<QueryResultRow> nonStrictRows = await SelectAll(dbname, executor, "ns_ptcap");
        Assert.That(nonStrictRows, Has.Count.EqualTo(2));
        Assert.That(Cache.EntryCount, Is.EqualTo(1),
            "Non-strict entry must still publish when point deps are truncated");

        Cache.InvalidateCacheName(database.Id, "ns_ptcap");

        // Strict SELECT with 2 rows: point-dep cap=1, one dep truncated, must bypass publish.
        List<QueryResultRow> strictRows = await SelectAllStrict(dbname, executor, "s_ptcap");
        Assert.That(strictRows, Has.Count.EqualTo(2), "Live rows must still be delivered");
        Assert.That(Cache.EntryCount, Is.EqualTo(0),
            "Strict entry with truncated point deps must be bypassed, not published");

        // Running again still bypasses (the condition is structural, not transient).
        List<QueryResultRow> strictRows2 = await SelectAllStrict(dbname, executor, "s_ptcap");
        Assert.That(strictRows2, Has.Count.EqualTo(2));
        Assert.That(Cache.EntryCount, Is.EqualTo(0),
        "Strict entry with truncated point deps must never populate the cache");
    }
}
