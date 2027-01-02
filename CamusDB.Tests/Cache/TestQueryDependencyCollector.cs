
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Linq;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using Kommander.Time;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Unit tests for <see cref="QueryDependencyCollector"/> and <see cref="DependencyIndex"/>.
///
/// Covers the accumulator contract: correct recording, deduplication, cap enforcement,
/// <see cref="QueryDependencySet"/> construction, and the empty-set cleanup invariant on
/// <see cref="DependencyIndex.Remove"/>.
/// </summary>
[TestFixture]
public sealed class TestQueryDependencyCollector
{
    private static QueryDependencyCollector Collector(CamusDBOptions options, bool strict = false) => new(new CachePublishGate(), HLCTimestamp.Zero, options, strict);

    // ─────────────────────────────────────────────────────────────────────────
    // Basic record and build
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public void EmptyCollector_BuildsEmptySet()
    {
        var col = Collector(CamusDBOptions.Default);
        Assert.That(col.CapExceeded, Is.False);

        QueryDependencySet deps = col.Build();
        Assert.That(deps.RangeDeps.Count, Is.EqualTo(0));
        Assert.That(deps.PointDeps.Count, Is.EqualTo(0));
        Assert.That(deps.SchemaDeps.Count, Is.EqualTo(0));
    }

    [Test]
    public void RecordRange_AppearsInBuild()
    {
        var col = Collector(CamusDBOptions.Default);
        col.RecordRange("db1:tbl1|r", "db1:tbl1|r");
        col.RecordRange("db1:tbl1|r", "db1:tbl1|i:idx-abc");

        QueryDependencySet deps = col.Build();
        Assert.That(deps.RangeDeps, Contains.Item("db1:tbl1|r"));
        Assert.That(deps.RangeDeps, Contains.Item("db1:tbl1|i:idx-abc"));
    }

    [Test]
    public void RecordRange_DedupesIdentical()
    {
        var col = Collector(CamusDBOptions.Default);
        col.RecordRange("db1:tbl1|r", "db1:tbl1|r");
        col.RecordRange("db1:tbl1|r", "db1:tbl1|r");

        QueryDependencySet deps = col.Build();
        Assert.That(deps.RangeDeps.Count, Is.EqualTo(1));
    }

    [Test]
    public void RecordPoint_AppearsInBuild()
    {
        var col = Collector(CamusDBOptions.Default);
        col.RecordRange("db1:tbl1|r", "db1:tbl1|i:1");
        col.RecordPoint("db1:tbl1|r", "db1:tbl1|r/000000000000000000000001");
        col.RecordPoint("db1:tbl1|r", "db1:tbl1|r/000000000000000000000002");

        QueryDependencySet deps = col.Build();
        Assert.That(deps.PointDeps.Count, Is.EqualTo(2));
        Assert.That(deps.PointDeps, Contains.Item("db1:tbl1|r/000000000000000000000001"));
    }

    [Test]
    public void RecordSchema_AppearsInBuild()
    {
        var col = Collector(CamusDBOptions.Default);
        col.RecordSchema("db1:tbl-id-1|r", "tbl-id-1", 3);

        QueryDependencySet deps = col.Build();
        Assert.That(deps.SchemaDeps.Count, Is.EqualTo(1));
        Assert.That(deps.SchemaDeps[0].TableId, Is.EqualTo("tbl-id-1"));
        Assert.That(deps.SchemaDeps[0].SchemaVersion, Is.EqualTo(3));
    }

    [Test]
    public void RecordSchema_DedupesForSameTableId()
    {
        var col = Collector(CamusDBOptions.Default);
        col.RecordSchema("db1:tbl-id-1|r", "tbl-id-1", 3);
        col.RecordSchema("db1:tbl-id-1|r", "tbl-id-1", 3);  // duplicate
        col.RecordSchema("db1:tbl-id-2|r", "tbl-id-2", 1);

        QueryDependencySet deps = col.Build();
        Assert.That(deps.SchemaDeps.Count, Is.EqualTo(2));
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Total dep cap
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public void TotalDepCap_SetsCapExceeded()
    {
        // The collector fixes its caps when constructed, so the cap under test is stated as options
        // rather than assigned to a global and restored afterwards.
        var col = Collector(CamusDBOptions.Default with { QueryResultCacheMaxDeps = 3 });
        {
            col.RecordRange("r1", "r1");
            col.RecordRange("r2", "r2");
            col.RecordRange("r3", "r3");
            col.RecordRange("r4", "r4");  // exceeds cap of 3

            Assert.That(col.CapExceeded, Is.True);
        }
    }

    [Test]
    public void WhenCapExceeded_BuildReturnsEmpty()
    {
        // The collector fixes its caps when constructed, so the cap under test is stated as options
        // rather than assigned to a global and restored afterwards.
        var col = Collector(CamusDBOptions.Default with { QueryResultCacheMaxDeps = 1 });
        {
            col.RecordRange("r1", "r1");
            col.RecordRange("r2", "r2");

            Assert.That(col.CapExceeded, Is.True);

            QueryDependencySet deps = col.Build();
            Assert.That(deps.RangeDeps.Count, Is.EqualTo(0),
                "Build() must return QueryDependencySet.Empty when total cap is exceeded");
        }
    }

    [Test]
    public void AfterCapExceeded_FurtherRecordCallsAreNoOps()
    {
        // The collector fixes its caps when constructed, so the cap under test is stated as options
        // rather than assigned to a global and restored afterwards.
        var col = Collector(CamusDBOptions.Default with { QueryResultCacheMaxDeps = 1 });
        {
            col.RecordRange("r1", "r1");
            col.RecordRange("r2", "r2");  // triggers cap

            Assert.DoesNotThrow(() => col.RecordRange("r3", "r3"));
            Assert.DoesNotThrow(() => col.RecordPoint("db1:t1|r", "db1:t1|r/p1"));
            Assert.DoesNotThrow(() => col.RecordSchema("db1:t1|r", "t1", 1));
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Row keys: when they are recorded, and what takes their place at the cap
    // ─────────────────────────────────────────────────────────────────────────

    private const string Orders = "db:orders|r";
    private const string Refunds = "db:refunds|r";

    /// <summary>
    /// Every write to a table matches the range of its rows, so the row keys of a full scan would only take the room of
    /// the tables that need theirs. A strict entry keeps them, because the range does not show a delete.
    /// </summary>
    [Test]
    public void ARowOfATableWithItsRowRange_IsRecordedForAStrictEntryOnly([Values] bool strict)
    {
        QueryDependencyCollector collector = Collector(CamusDBOptions.Default, strict);

        collector.RecordRange(Orders, Orders);
        collector.RecordPoint(Orders, Orders + "/1");
        collector.RecordPoint(Refunds, Refunds + "/1");

        Assert.That(collector.Build().PointDeps, Is.EquivalentTo(strict ? new[] { Orders + "/1", Refunds + "/1" } : [Refunds + "/1"]));
    }

    /// <summary>
    /// At the cap the row range of the table takes the place of its row keys. The keys of another table stay, and the
    /// room that is free again serves the tables after it.
    /// </summary>
    [Test]
    public void ARowPastTheCap_IsCoveredByTheRowRangeOfItsTable()
    {
        QueryDependencyCollector collector = Collector(CamusDBOptions.Default with { QueryResultCacheMaxPointDeps = 3 });
        const string users = "db:orders2|r";

        collector.RecordPoint(Refunds, Refunds + "/1");
        collector.RecordPoint(Orders, Orders + "/1");
        collector.RecordPoint(Orders, Orders + "/2");
        Assert.That(collector.Build().RangeDeps, Is.Empty);

        collector.RecordPoint(Orders, Orders + "/3");
        collector.RecordPoint(Orders, Orders + "/4");
        collector.RecordPoint(users, users + "/1");

        QueryDependencySet deps = collector.Build();
        Assert.That(collector.CapExceeded, Is.False);
        Assert.That(deps.RangeDeps, Is.EqualTo(new[] { Orders }));
        Assert.That(deps.PointDeps, Is.EquivalentTo(new[] { Refunds + "/1", users + "/1" }));
    }

    /// <summary>With no room for the range either, a write to the row would leave the entry in place, so there is none.</summary>
    [Test]
    public void ARowPastTheCapWithNoRoomForARange_RefusesTheEntry()
    {
        QueryDependencyCollector collector = Collector(CamusDBOptions.Default with { QueryResultCacheMaxPointDeps = 1, QueryResultCacheMaxRanges = 1 });

        collector.RecordRange(Orders, "db:orders|i:1");
        collector.RecordPoint(Orders, Orders + "/1");
        Assert.That(collector.CapExceeded, Is.False);

        collector.RecordPoint(Orders, Orders + "/2");
        Assert.That(collector.CapExceeded, Is.True);
    }

    /// <summary>
    /// A nested loop records the same inner rows once for each outer row. A repeated key at the cap needs no room, so a
    /// strict entry stays complete. The first new key is what makes it incomplete.
    /// </summary>
    [Test]
    public void ARepeatedRowAtTheCap_LeavesAStrictEntryComplete()
    {
        QueryDependencyCollector collector = Collector(CamusDBOptions.Default with { QueryResultCacheMaxPointDeps = 2 }, strict: true);

        collector.RecordPoint(Orders, Orders + "/1");
        collector.RecordPoint(Orders, Orders + "/2");
        collector.RecordPoint(Orders, Orders + "/1");
        Assert.That(collector.CapExceeded, Is.False);

        collector.RecordPoint(Orders, Orders + "/3");
        Assert.That(collector.CapExceeded, Is.True);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Range dep cap — overflow fails closed (CapExceeded), not truncated
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public void RangeDepCap_SetsCapExceeded()
    {
        // The collector fixes its caps when constructed, so the cap under test is stated as options
        // rather than assigned to a global and restored afterwards.
        var col = Collector(CamusDBOptions.Default with { QueryResultCacheMaxRanges = 2 });
        {
            col.RecordRange("db:tbl1|r", "db:tbl1|r");
            col.RecordRange("db:tbl2|r", "db:tbl2|r");
            col.RecordRange("db:tbl3|r", "db:tbl3|r");  // exceeds cap

            Assert.That(col.CapExceeded, Is.True,
                "Exceeding the range-dep cap must set CapExceeded — a truncated range set is not safe to publish");
        }
    }

    [Test]
    public void RangeDepCap_BuildReturnsEmpty()
    {
        // The collector fixes its caps when constructed, so the cap under test is stated as options
        // rather than assigned to a global and restored afterwards.
        var col = Collector(CamusDBOptions.Default with { QueryResultCacheMaxRanges = 1 });
        {
            col.RecordRange("db:tbl1|r", "db:tbl1|r");
            col.RecordRange("db:tbl2|r", "db:tbl2|r");  // triggers cap

            QueryDependencySet deps = col.Build();
            Assert.That(deps.RangeDeps.Count, Is.EqualTo(0),
                "Build() must return QueryDependencySet.Empty when the range cap is exceeded");
        }
    }

    [Test]
    public void RangeDepCap_DuplicatesDoNotCountTowardCap()
    {
        // The collector fixes its caps when constructed, so the cap under test is stated as options
        // rather than assigned to a global and restored afterwards.
        var col = Collector(CamusDBOptions.Default with { QueryResultCacheMaxRanges = 1 });
        {
            col.RecordRange("db:tbl1|r", "db:tbl1|r");
            col.RecordRange("db:tbl1|r", "db:tbl1|r");  // duplicate — must not count
            col.RecordRange("db:tbl1|r", "db:tbl1|r");  // duplicate — must not count

            // Only one distinct bucket was recorded; cap is 1 so it must not be exceeded.
            Assert.That(col.CapExceeded, Is.False,
                "Duplicate range buckets must not count toward the range-dep cap");

            QueryDependencySet deps = col.Build();
            Assert.That(deps.RangeDeps.Count, Is.EqualTo(1));
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Round-trip through QueryDependencySet
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Only the check of a strict entry reads the intervals. Above the limit one index has none, and the check then reads
    /// that index whole. The other index keeps its own.
    /// </summary>
    [Test]
    public void TheIntervalsOfAnIndex_AreKeptForAStrictEntry_UpToALimit([Values] bool strict)
    {
        QueryDependencyCollector col = new(new CachePublishGate(), default, CamusDBOptions.Default, strict);

        foreach (string index in new[] { "db:tbl|i:few", "db:tbl|i:many" })
            col.RecordRange("db:tbl|r", index);

        col.RecordIndexRead("db:tbl|i:few", KeyInterval.Of("db:tbl|i:few/a"));
        col.RecordIndexRead("db:tbl|i:few", KeyInterval.Of("db:tbl|i:few/a"));

        for (int key = 0; key < QueryDependencyCollector.MaxIndexReads - 1; key++)
            col.RecordIndexRead("db:tbl|i:many", KeyInterval.Of($"db:tbl|i:many/{key}"));

        Assert.That(col.Build().IndexReads.Values.Sum(intervals => intervals.Count), Is.EqualTo(strict ? QueryDependencyCollector.MaxIndexReads : 0));

        col.RecordIndexRead("db:tbl|i:many", KeyInterval.Of("db:tbl|i:many/last"));
        col.RecordIndexRead("db:tbl|i:many", KeyInterval.Of("db:tbl|i:many/0"));
        col.RecordIndexRead("db:tbl|i:few", new("db:tbl|i:few/b", false, null, false));

        QueryDependencySet deps = col.Build();
        Assert.That(deps.RangeDeps, Has.Count.EqualTo(2));
        Assert.That(deps.IndexReads.Keys, Is.EqualTo(strict ? new[] { "db:tbl|i:few" } : []));

        if (strict)
            Assert.That(deps.IndexReads["db:tbl|i:few"], Has.Count.EqualTo(2));
    }

    [Test]
    public void Build_RoundTrip_AllThreeKinds()
    {
        var col = Collector(CamusDBOptions.Default);
        col.RecordRange("db:tbl|r", "db:tbl|v");
        col.RecordRange("db:tbl|r", "db:tbl|i:idx1");
        col.RecordPoint("db:tbl|r", "db:tbl|r/000000000000000000000001");
        col.RecordSchema("db:tbl|r", "tbl-uuid", 5, 7L);

        QueryDependencySet deps = col.Build();

        Assert.That(deps.RangeDeps.Count, Is.EqualTo(2));
        Assert.That(deps.PointDeps.Count, Is.EqualTo(1));
        Assert.That(deps.SchemaDeps.Count, Is.EqualTo(1));
        Assert.That(deps.SchemaDeps[0], Is.EqualTo(("tbl-uuid", 5, 7L)),
            "the contents generation must round-trip alongside the id and schema version");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // DependencyIndex.Remove — empty-set leak prevention
    //
    // Point keys are per-row (one per fetched row × per cached entry). After an entry
    // is evicted, Remove must delete the dictionary key when its set empties — not just
    // clear the set — otherwise a long-running process accumulates one empty HashSet per
    // row ever cached.
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public void DependencyIndex_Remove_DeletesEmptyPointEntry()
    {
        var index = new DependencyIndex();

        var deps = new QueryDependencySet(
            ["db:tbl|r"],
            ["db:tbl|r/000000000000000000000001"],
            []);

        index.Add("entry-1", deps, "db");

        // Verify the point key is findable before removal
        Assert.That(index.FindByPoint("db:tbl|r/000000000000000000000001").Any(), Is.True);

        index.Remove("entry-1", deps, "db");

        // After removal the key must no longer be findable (empty set deleted, not retained)
        Assert.That(index.FindByPoint("db:tbl|r/000000000000000000000001").Any(), Is.False,
            "Empty point-index bucket must be removed from the dictionary, not left as an empty set");
    }

    [Test]
    public void DependencyIndex_Remove_RetainsPointEntryWhenOtherEntriesStillReferenceIt()
    {
        var index = new DependencyIndex();

        string pointKey = "db:tbl|r/000000000000000000000001";
        var deps = new QueryDependencySet(["db:tbl|r"], [pointKey], []);

        index.Add("entry-1", deps, "db");
        index.Add("entry-2", deps, "db");

        index.Remove("entry-1", deps, "db");

        // entry-2 still depends on the same key — the bucket must remain
        Assert.That(index.FindByPoint(pointKey).Any(), Is.True,
            "Point-index bucket must survive while another entry still references it");
        Assert.That(index.FindByPoint(pointKey), Contains.Item("entry-2"));
    }

    [Test]
    public void DependencyIndex_Remove_DeletesEmptyRangeAndSchemaEntries()
    {
        var index = new DependencyIndex();

        var deps = new QueryDependencySet(
            ["db:tbl|r"],
            [],
            [("tbl-id", 1, 0L)]);

        index.Add("entry-1", deps, "db");
        index.Remove("entry-1", deps, "db");

        Assert.That(index.FindByKeyspace("db:tbl|r").Any(), Is.False,
            "Empty range bucket must be removed");
        Assert.That(index.FindByTableSchema("db", "tbl-id").Any(), Is.False,
            "Empty schema bucket must be removed");
    }
}
