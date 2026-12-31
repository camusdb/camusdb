/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.SQLParser;

/// <summary>
/// Which statements a full parser cache keeps. A new statement always gets an entry, and the statements that no
/// lookup used leave first. The evidence is the hit and miss counters of the cache instance: <see cref="SQLParserProcessor.TotalParses"/>
/// counts the parses of every fixture that runs at the same time.
/// </summary>
[TestFixture]
public sealed class TestSQLParserCacheEviction
{
    private const string Hot = "SELECT id FROM hot WHERE x = @x";

    private static string Unique(int i) => $"SELECT id FROM adhoc WHERE x = {i}";

    private static SqlParserCache CacheOf(int maxEntries, long maxBytes = 0) =>
        new(null, ttlSeconds: 300, maxEntries: maxEntries, sweepSeconds: 60, maxBytes: maxBytes);

    private static bool IsCached(SqlParserCache cache, string sql) => cache.Entries.Any(e => e.Sql == sql);

    private static void AssertConsistent(SqlParserCache cache)
    {
        ICollection<ParsedSqlCacheEntry> entries = cache.Entries;
        Assert.AreEqual(entries.Count, cache.Count, "the entry count differs from what a lookup can find");
        Assert.AreEqual(entries.Sum(e => e.EstimatedBytes), cache.ApproxBytes, "the byte count differs from what a lookup can find");
    }

    [Test]
    public async Task StatementThatArrivesAfterAFlood_IsParsedOnce()
    {
        await using SqlParserCache cache = CacheOf(maxEntries: 8);

        for (int i = 0; i < 50; i++)
            SQLParserProcessor.Parse(Unique(i), cache);

        for (int i = 0; i < 10; i++)
            SQLParserProcessor.Parse(Hot, cache);

        Assert.AreEqual(51, cache.Misses);
        Assert.AreEqual(9, cache.Hits);
        Assert.AreEqual(8, cache.Count);
        Assert.AreEqual(43, cache.Evictions);
    }

    /// <summary>
    /// A request looks up its statement more than once, so the one-time statements are marked as used too. When each
    /// entry has the mark, the hand clears them all and takes the entry where it started. That can be the statement
    /// in use, which then costs one more parse.
    /// </summary>
    [Test]
    public async Task StatementInUse_IsParsedAtMostTwiceInAFlood([Values(1, 2, 4)] int lookupsPerStatement)
    {
        await using SqlParserCache cache = CacheOf(maxEntries: 4);
        SQLParserProcessor.Parse(Hot, cache);

        for (int i = 0; i < 200; i++)
        {
            for (int lookup = 0; lookup < lookupsPerStatement; lookup++)
                SQLParserProcessor.Parse(Unique(i), cache);

            SQLParserProcessor.Parse(Hot, cache);
        }

        Assert.LessOrEqual(cache.Misses - 200, 2, "the misses of the statement in use, which was looked up 201 times");
        AssertConsistent(cache);
    }

    /// <summary>The entry of a request must stay while other requests store theirs, or the request parses its text again.</summary>
    [Test]
    public async Task NewStatement_StaysWhileOthersAreStored([Values(2, 4, 16)] int maxEntries, [Values] bool othersAreUsed)
    {
        await using SqlParserCache cache = CacheOf(maxEntries);

        for (int i = 0; i < maxEntries; i++)
        {
            SQLParserProcessor.Parse(Unique(i), cache);

            if (othersAreUsed)
                SQLParserProcessor.Parse(Unique(i), cache);
        }

        SQLParserProcessor.Parse(Hot, cache);

        for (int i = 0; i < maxEntries - 1; i++)
        {
            SQLParserProcessor.Parse(Unique(1000 + i), cache);
            Assert.IsTrue(IsCached(cache, Hot), $"evicted by store {i + 1} after it");
        }

        SQLParserProcessor.Parse(Unique(2000), cache);
        Assert.IsFalse(IsCached(cache, Hot), "with no use it is the next one to leave");
    }

    [Test]
    public async Task LowerEntryLimit_KeepsTheStatementsInUse()
    {
        await using SqlParserCache cache = CacheOf(maxEntries: 0);

        for (int i = 0; i < 10; i++)
            SQLParserProcessor.Parse(Unique(i), cache);

        foreach (int used in new[] { 0, 4, 9 })
            SQLParserProcessor.Parse(Unique(used), cache);

        cache.Retune(ttlSeconds: 300, maxEntries: 3, sweepSeconds: 60, maxBytes: 0);

        CollectionAssert.AreEquivalent(new[] { Unique(0), Unique(4), Unique(9) }, cache.Entries.Select(e => e.Sql));
        AssertConsistent(cache);
    }

    [Test]
    public async Task LargeStatement_EvictsAsManyAsItNeeds()
    {
        string large = $"SELECT id FROM t WHERE name = '{new string('x', 400)}'";
        long budget = 20 * 32 * Unique(10).Length;
        await using SqlParserCache cache = CacheOf(maxEntries: 0, maxBytes: budget);

        for (int i = 10; i < 30; i++)
            SQLParserProcessor.Parse(Unique(i), cache);
        Assert.AreEqual((20, budget), (cache.Count, cache.ApproxBytes), "sanity: the budget is full");

        SQLParserProcessor.Parse(Unique(10), cache);
        SQLParserProcessor.Parse(large, cache);

        Assert.IsTrue(IsCached(cache, large));
        Assert.IsTrue(IsCached(cache, Unique(10)), "the statement in use stays");
        Assert.IsFalse(IsCached(cache, Unique(11)));
        Assert.LessOrEqual(cache.ApproxBytes, budget);
        Assert.Greater(cache.ApproxBytes + 32 * Unique(10).Length, budget, "no more entries left than necessary");
        AssertConsistent(cache);
    }

    /// <summary>A thread finds an expired entry, and another thread changes it before the first one removes it.</summary>
    [Test]
    public async Task LateRemovalOfAnExpiredEntry_LeavesTheLiveOne([Values] bool replaced)
    {
        await using SqlParserCache cache = CacheOf(maxEntries: 8);
        NodeAst tree = SQLParserProcessor.Parse(Hot);

        cache.Store(Hot, tree, ttlMs: 1);
        ParsedSqlCacheEntry expired = cache.Entries.Single();
        Thread.Sleep(20);

        if (replaced)
            SQLParserProcessor.Parse(Hot, cache);
        else
            cache.Store(Hot, tree);

        Assert.AreEqual(replaced, !ReferenceEquals(expired, cache.Entries.Single()), "sanity");

        cache.RemoveExpired(expired);

        Assert.IsTrue(cache.TryGet(Hot, out _));
        AssertConsistent(cache);
    }

    [Test]
    public async Task Clear_ResetsTheCounts()
    {
        await using SqlParserCache cache = CacheOf(maxEntries: 4, maxBytes: 1024 * 1024);

        for (int i = 0; i < 10; i++)
            SQLParserProcessor.Parse(Unique(i), cache);

        cache.Clear();
        Assert.AreEqual((0, 0L, 0L), (cache.Count, cache.ApproxBytes, cache.Evictions));

        for (int i = 0; i < 10; i++)
            SQLParserProcessor.Parse(Unique(i), cache);

        Assert.AreEqual(4, cache.Count, "the cache works as before after a clear");
        AssertConsistent(cache);
    }

    /// <summary>
    /// The shape of a parallel restore: each thread sends unique statements to a cache that is at its byte limit. An
    /// error in an eviction would fail the statement of the user, because the store runs inside the parse.
    /// </summary>
    [Test]
    public async Task ParallelStoresAtTheByteLimit_DoNotFail()
    {
        const long budget = 256 * 1024;
        await using SqlParserCache cache = CacheOf(maxEntries: 2048, maxBytes: budget);

        await Task.WhenAll(Enumerable.Range(0, 8).Select(worker => Task.Run(() =>
        {
            for (int i = 0; i < 3000; i++)
                SQLParserProcessor.Parse(Unique(worker * 10_000 + i), cache);
        })));

        Assert.AreEqual(24_000, cache.Misses);
        Assert.AreEqual(24_000, cache.Evictions + cache.Count, "each statement got an entry");
        Assert.LessOrEqual(cache.ApproxBytes, budget);
        AssertConsistent(cache);
    }

    /// <summary>
    /// Lookups, stores, expiries, sweeps, clears and limit changes at the same time. A change that reached only one of
    /// the two structures would leave them different, and the limits would then apply to a wrong count. A clear makes
    /// them equal again, so one case runs without it.
    /// </summary>
    [Test]
    public async Task ConcurrentChanges_LeaveTheCountsEqualToTheContents([Values] bool withClears)
    {
        const int texts = 200;
        string[] sql = [.. Enumerable.Range(0, texts).Select(i => Unique(i) + new string(' ', i % 7 * 10))];
        NodeAst[] trees = [.. sql.Select(SQLParserProcessor.Parse)];
        (int entries, long bytes)[] limits = [(0, 0), (50, 0), (3, 0), (0, 40_000), (100, 60_000), (1, 5_000)];

        await using SqlParserCache cache = CacheOf(maxEntries: 50);
        int wrongTrees = 0;

        await Task.WhenAll(Enumerable.Range(0, 8).Select(worker => Task.Run(() =>
        {
            Random random = new(worker);

            for (int i = 0; i < 40_000; i++)
            {
                int text = random.Next(texts);

                switch (random.Next(2000))
                {
                    case 0 when withClears:
                        cache.Clear();
                        break;
                    case < 5:
                        (int entries, long bytes) = limits[random.Next(limits.Length)];
                        cache.Retune(ttlSeconds: 300, entries, sweepSeconds: 60, bytes);
                        break;
                    case < 20:
                        cache.Sweep();
                        break;
                    case < 300:
                        cache.Store(sql[text], trees[text], ttlMs: 1);
                        break;
                    default:
                        if (!cache.TryGet(sql[text], out NodeAst? tree))
                            cache.Store(sql[text], trees[text]);
                        else if (!ReferenceEquals(tree, trees[text]))
                            Interlocked.Increment(ref wrongTrees);
                        break;
                }
            }
        })));

        Assert.AreEqual(0, wrongTrees, "a lookup returned the tree of another text");
        AssertConsistent(cache);

        cache.Retune(ttlSeconds: 300, maxEntries: 5, sweepSeconds: 60, maxBytes: 0);
        Assert.LessOrEqual(cache.Count, 5);
        AssertConsistent(cache);

        cache.Retune(ttlSeconds: 300, maxEntries: 0, sweepSeconds: 60, maxBytes: 0);
        for (int i = 0; i < texts; i++)
            cache.Store(sql[i], trees[i], ttlMs: 1);
        Assert.AreEqual(texts, cache.Count);

        Thread.Sleep(50);
        cache.Sweep();
        Assert.AreEqual((0, 0L), (cache.Count, cache.ApproxBytes));
    }
}
