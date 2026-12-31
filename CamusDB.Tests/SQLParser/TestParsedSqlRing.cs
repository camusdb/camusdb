/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;

using NUnit.Framework;

using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.SQLParser;

/// <summary>The eviction order of the parser cache: which entry the hand of the ring selects.</summary>
[TestFixture]
public sealed class TestParsedSqlRing
{
    private static readonly NodeAst Tree = SQLParserProcessor.Parse("SELECT 1");

    private static ParsedSqlCacheEntry Entry(string name, long bytes = 1) => new(name, Tree, expirationTicks: 0, bytes);

    private static (ParsedSqlRing ring, Dictionary<string, ParsedSqlCacheEntry> entries) RingOf(params string[] names)
    {
        ParsedSqlRing ring = new();
        Dictionary<string, ParsedSqlCacheEntry> entries = names.ToDictionary(n => n, n => Entry(n));

        foreach (string name in names)
            ring.Add(entries[name]);

        return (ring, entries);
    }

    private static string Evict(ParsedSqlRing ring)
    {
        ParsedSqlCacheEntry victim = ring.NextVictim()!;
        ring.Remove(victim);
        return victim.Sql;
    }

    private static string EvictAll(ParsedSqlRing ring)
    {
        List<string> order = [];
        while (ring.Count > 0)
            order.Add(Evict(ring));
        return string.Join(" ", order);
    }

    [Test]
    public void UnusedEntries_LeaveInTheOrderTheyArrived()
    {
        (ParsedSqlRing ring, _) = RingOf("a", "b", "c");

        Assert.AreEqual("a b c", EvictAll(ring));
        Assert.IsNull(ring.NextVictim());
        Assert.AreEqual(0, ring.Bytes);
    }

    [Test]
    public void UsedEntry_IsPassedOnce()
    {
        (ParsedSqlRing ring, Dictionary<string, ParsedSqlCacheEntry> entries) = RingOf("a", "b", "c");
        entries["a"].MarkUsed();
        entries["a"].MarkUsed();
        entries["b"].MarkUsed();

        Assert.AreEqual("c a b", EvictAll(ring));
    }

    [Test]
    public void EachEntryIsUsed_TheHandStopsAfterOneTurn()
    {
        (ParsedSqlRing ring, Dictionary<string, ParsedSqlCacheEntry> entries) = RingOf("a", "b", "c");

        foreach (ParsedSqlCacheEntry entry in entries.Values)
            entry.MarkUsed();

        Assert.AreEqual("a", ring.NextVictim()!.Sql);
        Assert.IsFalse(entries.Values.Any(e => e.TakeUsed()), "the turn clears each flag");
    }

    [Test]
    public void NewEntry_IsTheLastOneTheHandExamines()
    {
        (ParsedSqlRing ring, _) = RingOf("a", "b", "c", "d");

        Assert.AreEqual("a", Evict(ring));
        Assert.AreEqual("b", Evict(ring));
        ring.Add(Entry("new"));

        Assert.AreEqual("c d new", EvictAll(ring));
    }

    [TestCase("a", "b c")]
    [TestCase("b", "a c")]
    [TestCase("c", "a b")]
    public void RemovedEntry_LeavesTheOrderOfTheOthers(string removed, string expected)
    {
        (ParsedSqlRing ring, Dictionary<string, ParsedSqlCacheEntry> entries) = RingOf("a", "b", "c");

        ring.Remove(entries[removed]);

        Assert.IsNull(entries[removed].Next, "a removed entry must not keep the others in memory");
        Assert.IsNull(entries[removed].Previous);
        Assert.AreEqual(2, ring.Count);
        Assert.AreEqual(expected, EvictAll(ring));
    }

    [Test]
    public void BytesFollowTheEntries()
    {
        ParsedSqlRing ring = new();
        ParsedSqlCacheEntry small = Entry("small", bytes: 10), large = Entry("large", bytes: 1000);

        ring.Add(small);
        ring.Add(large);
        Assert.AreEqual(1010, ring.Bytes);

        ring.Remove(small);
        Assert.AreEqual(1000, ring.Bytes);

        ring.Clear();
        Assert.AreEqual((0, 0L), (ring.Count, ring.Bytes));

        ring.Add(small);
        Assert.AreEqual("small", EvictAll(ring), "a cleared ring can be used again");
    }
}
