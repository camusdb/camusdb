
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.SQLParser;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Unit tests for the syntax of <c>{cache=name}</c> and for the hint that <see cref="HintedStatement"/>
/// finds in a parsed statement. No test here opens a database.
/// </summary>
[TestFixture]
public class TestSqlCacheHint
{
    private static SelectQuery ParseSelect(string sql)
    {
        NodeAst ast = SQLParserProcessor.Parse(sql);
        return new SelectQueryCreator().CreateSelectQuery(ast);
    }

    /// <summary>The hint of the whole statement, or null when the statement has none.</summary>
    private static CacheHintOptions? HintOf(string sql) => HintedStatement.Of(SQLParserProcessor.Parse(sql))?.Hint;

    // ---------------------------------------------------------------------
    // Queries without a hint remain on the uncached path
    // ---------------------------------------------------------------------

    [Test]
    public void NoHint_StatementHasNoHint()
    {
        Assert.That(HintOf("SELECT * FROM orders"), Is.Null, "A statement without a hint must not have one");
    }

    [Test]
    public void NoHint_ForceIndex_CacheHintIsNull()
    {
        // FORCE_INDEX is an index hint, so the statement has no cache hint.
        const string sql = "SELECT * FROM orders @{FORCE_INDEX=idx_created_at}";
        SelectQuery q = ParseSelect(sql);
        Assert.That(HintOf(sql), Is.Null);
        Assert.That((q.Source as TableSource)?.ForcedIndexName, Is.EqualTo("idx_created_at"));
    }

    // ---------------------------------------------------------------------
    // Basic {cache=name} round-trip
    // ---------------------------------------------------------------------

    [Test]
    public void BasicHint_IsTheHintOfTheStatement()
    {
        CacheHintOptions? hint = HintOf("SELECT id, total FROM orders {cache=recent_orders}");
        Assert.That(hint, Is.Not.Null);
        Assert.That(hint!.CacheName, Is.EqualTo("recent_orders"));
        Assert.That(hint.TtlMs, Is.Null, "No ttl= specified");
        Assert.That(hint.IsStrict, Is.False, "No strict flag");
    }

    [Test]
    public void BasicHint_CacheName_IsLowercased()
    {
        // Cache names are lowercased at parse time by the grammar's identifier production
        // (ToLowerInvariant), so comparisons are case-insensitive and locale-independent.
        CacheHintOptions? hint = HintOf("SELECT * FROM orders {cache=RecentOrders}");
        Assert.That(hint!.CacheName, Is.EqualTo("recentorders"),
            "Cache names are lowercased at parse time");
    }

    [Test]
    public void BasicHint_WithAlias_ParsesCorrectly()
    {
        const string sql = "SELECT o.id FROM orders o {cache=aliased_cache}";
        Assert.That(HintOf(sql)!.CacheName, Is.EqualTo("aliased_cache"));
        TableSource? ts = ParseSelect(sql).Source as TableSource;
        Assert.That(ts!.Alias, Is.EqualTo("o"));
    }

    // ---------------------------------------------------------------------
    // Optional ttl= and strict options
    // ---------------------------------------------------------------------

    [Test]
    public void HintWithTtlSeconds_ParsesAsMs()
    {
        // {cache=name, ttl=30s} must convert to 30000 ms.
        CacheHintOptions? hint = HintOf("SELECT * FROM orders {cache=hot_orders, ttl=30s}");
        Assert.That(hint!.TtlMs, Is.EqualTo(30_000));
        Assert.That(hint.IsStrict, Is.False);
    }

    [Test]
    public void HintWithTtlMilliseconds_ParsesDirectly()
    {
        CacheHintOptions? hint = HintOf("SELECT * FROM orders {cache=hot_orders, ttl=3000ms}");
        Assert.That(hint!.TtlMs, Is.EqualTo(3000));
    }

    [Test]
    public void HintWithTtlMinutes_ParsesAsMs()
    {
        CacheHintOptions? hint = HintOf("SELECT * FROM orders {cache=hot_orders, ttl=2m}");
        Assert.That(hint!.TtlMs, Is.EqualTo(120_000));
    }

    [Test]
    public void HintWithTtlHours_ParsesAsMs()
    {
        CacheHintOptions? hint = HintOf("SELECT * FROM orders {cache=hot_orders, ttl=1h}");
        Assert.That(hint!.TtlMs, Is.EqualTo(3_600_000));
    }

    [Test]
    public void HintWithTtlBareInteger_ParsesAsMs()
    {
        // Bare integer without unit suffix is treated as milliseconds.
        CacheHintOptions? hint = HintOf("SELECT * FROM orders {cache=hot_orders, ttl=5000}");
        Assert.That(hint!.TtlMs, Is.EqualTo(5000));
    }

    [Test]
    public void HintWithStrict_ParsesStrictFlag()
    {
        CacheHintOptions? hint = HintOf("SELECT * FROM orders {cache=strict_orders, strict}");
        Assert.That(hint!.IsStrict, Is.True);
        Assert.That(hint.TtlMs, Is.Null);
    }

    [Test]
    public void HintWithTtlAndStrict_ParsesBothOptions()
    {
        CacheHintOptions? hint = HintOf("SELECT * FROM orders {cache=full_opts, ttl=5s, strict}");
        Assert.That(hint!.CacheName, Is.EqualTo("full_opts"));
        Assert.That(hint.TtlMs, Is.EqualTo(5000));
        Assert.That(hint.IsStrict, Is.True);
    }

    [Test]
    public void HintWithStrictAndTtl_OptionOrderDoesNotMatter()
    {
        // strict before ttl
        CacheHintOptions? hint = HintOf("SELECT * FROM orders {cache=opts_reversed, strict, ttl=1s}");
        Assert.That(hint!.TtlMs, Is.EqualTo(1000));
        Assert.That(hint.IsStrict, Is.True);
    }

    // ---------------------------------------------------------------------
    // Invalid or duplicate hints produce deterministic errors
    // ---------------------------------------------------------------------

    [Test]
    public void UnknownHintKey_Throws()
    {
        // {flavor=vanilla} is not a recognised hint.
        var ex = Assert.Throws<CamusDBException>(() =>
            ParseSelect("SELECT * FROM orders {flavor=vanilla}"));
        Assert.That(ex!.Message, Does.Contain("flavor"),
            "Error should name the unknown hint key");
    }

    [Test]
    public void UnknownCacheHintOption_Throws()
    {
        var ex = Assert.Throws<CamusDBException>(() =>
            ParseSelect("SELECT * FROM orders {cache=c, freshness=high}"));
        Assert.That(ex!.Message, Does.Contain("freshness"),
            "Error should name the unknown option");
    }

    [Test]
    public void TtlZero_Throws()
    {
        var ex = Assert.Throws<CamusDBException>(() =>
            ParseSelect("SELECT * FROM orders {cache=c, ttl=0}"));
        Assert.That(ex!.Message, Does.Contain("ttl"),
            "Zero TTL must be rejected with a clear error");
    }

    [Test]
    public void TtlOverflow_Throws()
    {
        // 9999999999 > int.MaxValue — must be rejected, not silently dropped.
        var ex = Assert.Throws<CamusDBException>(() =>
            ParseSelect("SELECT * FROM orders {cache=c, ttl=9999999999}"));
        Assert.That(ex!.Message, Does.Contain("ttl"),
            "Out-of-range TTL must be rejected with a clear error");
    }

    [Test]
    public void TtlUnknownUnit_Throws()
    {
        var ex = Assert.Throws<CamusDBException>(() =>
            ParseSelect("SELECT * FROM orders {cache=c, ttl=30y}"));
        Assert.That(ex!.Message, Does.Contain("y"),
            "Unknown TTL unit must be named in the error");
    }

    [Test]
    public void TtlNonNumericValue_ThrowsHelpfulMessage()
    {
        // 'ttl' is a known option — a non-numeric value must report the value problem,
        // not "unknown option 'ttl'".
        var ex = Assert.Throws<CamusDBException>(() =>
            ParseSelect("SELECT * FROM orders {cache=c, ttl=soon}"));
        Assert.That(ex!.Message, Does.Contain("ttl").And.Contain("integer"),
            "A bad ttl value must name ttl and say it needs an integer, not call ttl unknown");
    }

    [Test]
    public void TtlUnitOverflow_Throws()
    {
        // A value that overflows int.MaxValue even before applying the unit multiplier
        // must be rejected, not silently wrapped by the internal long multiplication.
        var ex = Assert.Throws<CamusDBException>(() =>
            ParseSelect("SELECT * FROM orders {cache=c, ttl=99999999999h}"));
        Assert.That(ex!.Message, Does.Contain("ttl"),
            "An out-of-range unit TTL must be rejected with a clear error");
    }

    [Test]
    public void MultipleCacheHints_OnJoin_Throws()
    {
        // Two table sources in a join, each with a cache hint — must be rejected.
        var ex = Assert.Throws<CamusDBException>(() =>
            HintOf(
                "SELECT * FROM orders {cache=c1} INNER JOIN items {cache=c2} ON orders.id = items.order_id"));
        Assert.That(ex!.Message, Does.Contain("at most one"),
            "A SELECT with multiple cache hints must throw with a clear message");
    }

    // ---------------------------------------------------------------------
    // One hint applies to the whole statement, at any place
    // ---------------------------------------------------------------------

    [TestCase("SELECT * FROM orders WHERE id IN (SELECT id FROM items {cache=c})", TestName = "AHintAtAnyPlace_InASubqueryOfWhere")]
    [TestCase("SELECT (SELECT max(id) FROM items {cache=c}) AS m FROM orders", TestName = "AHintAtAnyPlace_InASubqueryOfTheSelectList")]
    [TestCase("SELECT d.id FROM (SELECT id FROM items {cache=c}) d", TestName = "AHintAtAnyPlace_InADerivedTable")]
    [TestCase("WITH w AS (SELECT id FROM items {cache=c}) SELECT id FROM w", TestName = "AHintAtAnyPlace_InACte")]
    [TestCase("SELECT id FROM orders UNION SELECT id FROM items {cache=c}", TestName = "AHintAtAnyPlace_InABranchOfAUnion")]
    [TestCase("SELECT * FROM orders o JOIN items {cache=c} ON o.id = items.id", TestName = "AHintAtAnyPlace_OnTheSecondTableOfAJoin")]
    [TestCase("SELECT * FROM orders {cache=c} JOIN items {cache=C} ON orders.id = items.id", TestName = "AHintAtAnyPlace_TwoTimesTheSame")]
    public void AHintAppliesToTheWholeStatement(string sql) =>
        Assert.That(HintOf(sql)?.CacheName, Is.EqualTo("c"));

    /// <summary>
    /// A statement has one entry, so two hints that do not agree have no meaning together. Each place of the second
    /// hint is found, and hints that differ in the options only are refused too.
    /// </summary>
    [TestCase("SELECT * FROM orders {cache=c1} WHERE id IN (SELECT id FROM items {cache=c2})", TestName = "TwoHints_OuterAndSubquery")]
    [TestCase("SELECT id FROM orders {cache=c1} UNION SELECT id FROM items {cache=c2}", TestName = "TwoHints_BranchesOfAUnion")]
    [TestCase("SELECT * FROM orders {cache=c1} JOIN items {cache=c1, strict} ON orders.id = items.id", TestName = "TwoHints_OneIsStrict")]
    [TestCase("SELECT * FROM orders {cache=c1, ttl=1s} JOIN items {cache=c1, ttl=2s} ON orders.id = items.id", TestName = "TwoHints_OtherTtl")]
    public void TwoDifferentHints_AreRefused(string sql)
    {
        CamusDBException? ex = Assert.Throws<CamusDBException>(() => HintOf(sql));

        Assert.That(ex!.Code, Is.EqualTo(CamusDBErrorCodes.InvalidInput));
        Assert.That(ex.Message, Does.Contain("at most one"));
    }

    // ---------------------------------------------------------------------
    // Cache hint coexists with WHERE / ORDER BY / LIMIT
    // ---------------------------------------------------------------------

    [Test]
    public void HintWithWhereOrderByLimit_ParsesCompletely()
    {
        const string sql = "SELECT id, total FROM orders {cache=paged} WHERE status = 1 ORDER BY total DESC LIMIT 20";
        SelectQuery q = ParseSelect(sql);
        Assert.That(HintOf(sql)!.CacheName, Is.EqualTo("paged"));
        Assert.That(q.Where, Is.Not.Null);
        Assert.That(q.OrderBy, Is.Not.Null);
        Assert.That(q.Limit, Is.Not.Null);
    }

    // ---------------------------------------------------------------------
    // EVICT keyword is reserved; CACHE and ALL remain valid identifiers
    // ---------------------------------------------------------------------

    [Test]
    public void CacheUsedAsTableName_ParsesWithoutError()
    {
        // 'cache' is not a reserved word — schemas using it as an identifier must not break.
        NodeAst ast = SQLParserProcessor.Parse("SELECT * FROM cache");
        Assert.That(ast.nodeType, Is.EqualTo(NodeType.Select));
    }

    [Test]
    public void AllUsedAsColumnName_ParsesWithoutError()
    {
        // 'all' is not a reserved word — schemas using it as an identifier must not break.
        NodeAst ast = SQLParserProcessor.Parse("SELECT all FROM perms");
        Assert.That(ast.nodeType, Is.EqualTo(NodeType.Select));
    }

    [Test]
    public void EvictCacheByName_ParsesAsEvictCacheNode()
    {
        NodeAst ast = SQLParserProcessor.Parse("EVICT CACHE 'robots-by-date'");
        Assert.That(ast.nodeType, Is.EqualTo(NodeType.EvictCache));
        Assert.That(ast.yytext, Is.EqualTo("'robots-by-date'"),
            "yytext carries the raw quoted string; executor strips quotes");
    }

    [Test]
    public void EvictCacheAll_ParsesAsEvictCacheAllNode()
    {
        NodeAst ast = SQLParserProcessor.Parse("EVICT CACHE ALL");
        Assert.That(ast.nodeType, Is.EqualTo(NodeType.EvictCacheAll));
    }

    [Test]
    public void EvictCacheAll_CaseInsensitive()
    {
        NodeAst ast = SQLParserProcessor.Parse("evict cache all");
        Assert.That(ast.nodeType, Is.EqualTo(NodeType.EvictCacheAll));
    }

    [Test]
    public void EvictWrongKeyword_ThrowsHelpfulError()
    {
        Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("EVICT NOTHING 'x'"),
            "A wrong contextual keyword after EVICT should throw a parse error");
    }

    // ---------------------------------------------------------------------
    // The @{cache=name} form is an accepted alias of {cache=name}
    // ---------------------------------------------------------------------

    [Test]
    public void AtBraceCacheHint_ParsesAsCacheHint()
    {
        // @{cache=name} must produce the same CacheHint as {cache=name}, not a forced-index hint.
        const string sql = "SELECT * FROM orders @{cache=recent_orders}";
        SelectQuery q = ParseSelect(sql);
        CacheHintOptions? hint = HintOf(sql);
        Assert.That(hint, Is.Not.Null, "@{cache=...} must be recognised as a cache hint");
        Assert.That(hint!.CacheName, Is.EqualTo("recent_orders"));
        Assert.That(hint.TtlMs, Is.Null);
        Assert.That(hint.IsStrict, Is.False);
        Assert.That((q.Source as TableSource)?.ForcedIndexName, Is.Null,
            "A cache hint must not be mistaken for a forced index");
    }

    [Test]
    public void AtBraceCacheHint_WithOptions_ParsesOptions()
    {
        CacheHintOptions? hint = HintOf("SELECT * FROM orders @{cache=hot, ttl=30s, strict}");
        Assert.That(hint!.CacheName, Is.EqualTo("hot"));
        Assert.That(hint.TtlMs, Is.EqualTo(30_000));
        Assert.That(hint.IsStrict, Is.True);
    }

    [Test]
    public void AtBraceCacheHint_CaseInsensitiveKeyAndLowercasedName()
    {
        CacheHintOptions? hint = HintOf("SELECT * FROM orders @{CACHE=RecentOrders}");
        Assert.That(hint!.CacheName, Is.EqualTo("recentorders"),
            "The cache key is case-insensitive and the name is lowercased, matching the bare form");
    }

    [Test]
    public void AtBraceForceIndex_StillWorks_NoCacheHint()
    {
        // Regression: the non-cache key path (FORCE_INDEX) must be unchanged.
        const string sql = "SELECT * FROM orders @{FORCE_INDEX=idx_created_at}";
        SelectQuery q = ParseSelect(sql);
        Assert.That(HintOf(sql), Is.Null);
        Assert.That((q.Source as TableSource)?.ForcedIndexName, Is.EqualTo("idx_created_at"));
    }

    [Test]
    public void AtBraceForceIndex_WithOptions_Throws()
    {
        // Options are only meaningful for the cache hint; a forced index with ttl/strict must error.
        var ex = Assert.Throws<CamusDBException>(() =>
            ParseSelect("SELECT * FROM orders @{FORCE_INDEX=idx, ttl=1s}"));
        Assert.That(ex!.Message, Does.Contain("cache").And.Contain("FORCE_INDEX").IgnoreCase);
    }
}
