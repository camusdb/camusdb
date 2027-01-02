
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Transactions;
using Kommander.Time;
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The fence that <see cref="QueryDependencyCollector"/> takes at the first touch of a table, against the
/// writes that meet it: before the touch, across it, and after it.
/// </summary>
[TestFixture]
public sealed class TestQueryDependencyCollectorFence
{
    private const string Orders = "db1:orders|r";

    private const string Refunds = "db1:refunds|r";

    /// <summary>The snapshot of the statement in every test that has one.</summary>
    private static readonly HLCTimestamp Snapshot = At(100);

    private CachePublishGate gate = null!;

    [SetUp]
    public void NewGate() => gate = new CachePublishGate();

    private static HLCTimestamp At(long physical) => new(1, physical, 0);

    private QueryDependencyCollector Collector(HLCTimestamp? snapshot = null, CamusDBOptions? options = null, bool strict = false) =>
        new(gate, snapshot ?? Snapshot, options ?? CamusDBOptions.Default, strict);

    private void Commit(string keyspace, long commit)
    {
        gate.MarkWriteInFlight([keyspace]);
        gate.CommitWrite([keyspace], At(commit));
    }

    /// <summary>Seals the collector and offers the token to the gate, as the runner of a cached statement does.</summary>
    private bool Publishes(QueryDependencyCollector collector) =>
        collector.Seal(out CacheGenerationToken? token, out _) == QueryCacheBypassReason.None
        && gate.TryPublishUnderGeneration(token!, () => { });

    [Test]
    public void ATableWithNoWriteAfterTheSnapshot_Publishes([Values(0, 99, 100)] long commit)
    {
        if (commit > 0)
            Commit(Orders, commit);

        QueryDependencyCollector collector = Collector();
        collector.TouchTable(Orders);

        Assert.That(collector.PublishBlocked, Is.False);
        Assert.That(Publishes(collector), Is.True);
    }

    /// <summary>
    /// The first table is read before the write and the second after it. The generation of the second is
    /// current at its touch, so only the commit time shows that the snapshot does not hold the write.
    /// </summary>
    [Test]
    public void ACommitAboveTheSnapshot_BeforeALateTouch_BlocksThePublish()
    {
        QueryDependencyCollector collector = Collector();
        collector.TouchTable(Orders);

        Commit(Refunds, 101);
        Assert.That(collector.PublishBlocked, Is.False, "the statement did not read the second table yet");

        collector.TouchTable(Refunds);

        Assert.That(collector.PublishBlocked, Is.True);
        Assert.That(collector.SawWriteInProgress, Is.False);
        Assert.That(collector.Seal(out CacheGenerationToken? token, out _), Is.EqualTo(QueryCacheBypassReason.InFlightWrite));
        Assert.That(token, Is.Null);
    }

    /// <summary>A read of the latest committed values runs after the touch, so it shows the write.</summary>
    [Test]
    public void ACommitBeforeTheTouch_IsVisible_ToAStatementWithNoSnapshot()
    {
        QueryDependencyCollector collector = Collector(HLCTimestamp.Zero);
        Commit(Orders, 101);
        collector.TouchTable(Orders);

        Assert.That(Publishes(collector), Is.True);
    }

    [Test]
    public void AWriteInProgressOnTheSecondTable_BlocksThePublish([Values] bool commits)
    {
        QueryDependencyCollector collector = Collector();
        collector.TouchTable(Orders);

        gate.MarkWriteInFlight([Refunds]);
        collector.TouchTable(Refunds);

        Assert.That(collector.SawWriteInProgress, Is.True);
        Assert.That(collector.PublishBlocked, Is.True);

        // The rows were read while the outcome was open, so no later outcome makes them safe to keep.
        if (commits)
            gate.CommitWrite([Refunds], At(101));
        else
            gate.AbortWrite([Refunds]);

        collector.TouchTable(Refunds);
        Assert.That(collector.PublishBlocked, Is.True);
        Assert.That(Publishes(collector), Is.False);
    }

    [Test]
    public void AWriteAfterTheTouch_OfAnyTouchedTable_RefusesThePublish([Values(Orders, Refunds)] string written)
    {
        QueryDependencyCollector collector = Collector();
        collector.TouchTable(Orders);
        collector.TouchTable(Refunds);

        Commit(written, 101);

        Assert.That(collector.PublishBlocked, Is.False, "the gate finds it, at the publish");
        Assert.That(Publishes(collector), Is.False);
    }

    /// <summary>A statement can read a table many times. Only the fence from before its first read covers all its rows.</summary>
    [Test]
    public void ASecondTouch_KeepsTheFenceOfTheFirst([Values(99, 101)] long commit)
    {
        QueryDependencyCollector collector = Collector();
        collector.TouchTable(Orders);
        Commit(Orders, commit);

        collector.TouchTable(Orders);
        collector.RecordRange(Orders, "db1:orders|i:total");
        collector.RecordSchema(Orders, "orders", 1);

        collector.Seal(out CacheGenerationToken? token, out _);
        Assert.That(token!.Generations[Orders], Is.Zero);
        Assert.That(gate.TryPublishUnderGeneration(token, () => { }), Is.False);
    }

    /// <summary>
    /// An index read is fenced through the rows of its table, because a write can change a row and leave the
    /// index alone.
    /// </summary>
    [Test]
    public void EveryRecordOfARangeOrASchema_TakesTheFenceOfItsTable()
    {
        (string Name, Action<QueryDependencyCollector> Record)[] records =
        [
            ("rows", c => c.RecordRange(Orders, Orders)),
            ("index", c => c.RecordRange(Orders, "db1:orders|i:total")),
            ("schema", c => c.RecordSchema(Orders, "orders", 1)),
        ];

        foreach ((string name, Action<QueryDependencyCollector> record) in records)
        {
            NewGate();
            QueryDependencyCollector collector = Collector();
            record(collector);
            Commit(Orders, 101);

            collector.Seal(out CacheGenerationToken? token, out _);
            Assert.That(token!.Generations.Keys, Is.EqualTo(new[] { Orders }), name);
            Assert.That(gate.TryPublishUnderGeneration(token, () => { }), Is.False, name);
        }
    }

    [Test]
    public void ACapThatIsPassed_GivesNoTokenAndNoDependencies()
    {
        QueryDependencyCollector collector = Collector(options: CamusDBOptions.Default with { QueryResultCacheMaxRanges = 1 });
        collector.RecordRange(Orders, Orders);
        collector.RecordRange(Refunds, Refunds);

        Assert.That(collector.Seal(out CacheGenerationToken? token, out QueryDependencySet deps),
            Is.EqualTo(QueryCacheBypassReason.DependencyLimitExceeded));
        Assert.That(token, Is.Null);
        Assert.That(deps.RangeDeps, Is.Empty);
    }

    [Test]
    public void MoreRowKeysThanTheCap_RefuseAStrictEntryOnly([Values] bool strict)
    {
        QueryDependencyCollector collector = Collector(options: CamusDBOptions.Default with { QueryResultCacheMaxPointDeps = 1 }, strict: strict);
        collector.RecordRange(Orders, Orders);
        collector.RecordPoint(Orders, Orders + "/1");
        collector.RecordPoint(Orders, Orders + "/2");

        Assert.That(collector.Seal(out _, out _),
            Is.EqualTo(strict ? QueryCacheBypassReason.DependencyLimitExceeded : QueryCacheBypassReason.None));
    }

    /// <summary>
    /// Two cursors of one transaction are open. The second takes over the records, so the first misses its
    /// later reads and must not publish. The end of the first leaves the records of the second in place.
    /// </summary>
    [Test]
    public void ASecondStatementOfTheTransaction_BlocksTheFirstAndKeepsItsOwnCapture()
    {
        KvTransaction tx = KvTransaction.CreateSnapshotReadOnly(Snapshot);
        QueryDependencyCollector first = Collector();
        QueryDependencyCollector second = Collector();

        Assert.That(tx.DependencyCollector, Is.Null);

        tx.BeginDependencyCapture(first);
        tx.DependencyCollector!.RecordRange(Orders, Orders);
        tx.BeginDependencyCapture(second);
        tx.DependencyCollector!.RecordRange(Refunds, Refunds);

        Assert.That(first.Seal(out _, out _), Is.EqualTo(QueryCacheBypassReason.InTransaction));

        tx.EndDependencyCapture(first);
        Assert.That(tx.DependencyCollector, Is.SameAs(second));
        Assert.That(Publishes(second), Is.True);

        tx.EndDependencyCapture(second);
        Assert.That(tx.DependencyCollector, Is.Null);
    }

    [Test]
    public async Task RecordsOfManyFlows_AreAllKept()
    {
        const int flows = 8, tables = 40, rows = 200;

        QueryDependencyCollector collector = Collector(options: CamusDBOptions.Default with
        {
            QueryResultCacheMaxDeps = 1_000_000, QueryResultCacheMaxPointDeps = 1_000_000, QueryResultCacheMaxRanges = 1_000_000
        }, strict: true);

        await Task.WhenAll(Enumerable.Range(0, flows).Select(flow => Task.Run(() =>
        {
            for (int table = 0; table < tables; table++)
            {
                string rowKeySpace = $"db1:t{table}|r";
                collector.RecordRange(rowKeySpace, rowKeySpace);
                collector.RecordSchema(rowKeySpace, $"t{table}", 1);

                for (int row = 0; row < rows / flows; row++)
                    collector.RecordPoint(rowKeySpace, $"{rowKeySpace}/{flow}-{row}");
            }
        })));

        Assert.That(collector.Seal(out CacheGenerationToken? token, out QueryDependencySet deps), Is.EqualTo(QueryCacheBypassReason.None));
        Assert.That(token!.Generations, Has.Count.EqualTo(tables));
        Assert.That(deps.RangeDeps, Has.Count.EqualTo(tables));
        Assert.That(deps.SchemaDeps, Has.Count.EqualTo(tables));
        Assert.That(deps.PointDeps, Has.Count.EqualTo(tables * rows));
    }
}
