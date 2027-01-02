
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using CamusDB.Core.Cache;
using CamusDB.Core.Cache.Cluster;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The gate compares a write with what a statement read. A write to other rows of the same table does not refuse the
/// result, and a write that the eviction would match always does.
/// </summary>
[TestFixture]
public sealed class TestCachePublishGateReads
{
    private const string Orders = "db1:orders|r";

    private const string ByCode = "db1:orders|i:code";

    private static HLCTimestamp At(long time) => new(1, time, 0);

    private static string Row(int row) => $"{Orders}/{row:D2}";

    private static CacheWrite Write(params string[] keys) =>
        CacheWrite.OfKeys(keys.Select(key => (key, KeyValueDurability.Persistent)).ToList());

    /// <summary>A statement that read rows 1 and 2 through the index <see cref="ByCode"/>, or the ranges of <paramref name="buckets"/>.</summary>
    private static CacheGenerationToken Read(CachePublishGate gate, HLCTimestamp at, params string[] buckets)
    {
        CacheGenerationToken token = new(at);
        gate.BeginRead(token, Orders);
        token.Reads = buckets.Length == 0
            ? new([ByCode], [Row(1), Row(2)])
            : new([.. buckets], []);

        return token;
    }

    private static bool Publish(CachePublishGate gate, CacheGenerationToken token) => gate.TryPublish(token, () => { });

    [TestCase("db1:orders|r/03", true, TestName = "a row that the statement did not read")]
    [TestCase("db1:orders|r/02", false, TestName = "a row that the statement read")]
    [TestCase("db1:orders|i:name/x", true, TestName = "an index that the statement did not read")]
    [TestCase("db1:orders|i:code/x", false, TestName = "the index that the statement read")]
    [TestCase("db1:orders2|r/02", true, TestName = "a row of a table whose id starts with the same letters")]
    [TestCase("db1/meta/table:orders", true, TestName = "a key of no table")]
    public void AWriteDuringTheRun_IsComparedByItsKeys(string key, bool stored)
    {
        foreach (bool ended in new[] { false, true })
        {
            CachePublishGate gate = new();
            CacheGenerationToken token = Read(gate, At(10));
            CacheWrite write = Write(key);

            gate.BeginWrite(write);

            if (ended)
                gate.EndWrite(write, At(20));

            Assert.That(Publish(gate, token), Is.EqualTo(stored), ended ? "after the commit" : "before the outcome");
        }
    }

    [Test]
    public void AStatementThatScannedTheTable_IsRefusedByEveryRow()
    {
        CachePublishGate gate = new();
        CacheGenerationToken token = Read(gate, At(10), Orders);
        CacheWrite write = Write(Row(99));

        gate.BeginWrite(write);
        Assert.That(Publish(gate, token), Is.False);

        gate.AbortWrite(write);
        Assert.That(Publish(gate, token), Is.True, "nothing committed");
    }

    /// <summary>An index build writes index keys alone. The statement took its fence for the row keyspace of the table.</summary>
    [Test]
    public void AWriteOfIndexKeysAlone_CountsForItsTable()
    {
        CachePublishGate gate = new();
        CacheGenerationToken token = Read(gate, At(10));
        CacheWrite write = Write($"{ByCode}/a", $"{ByCode}/b");

        gate.BeginWrite(write);
        gate.EndWrite(write, At(20));

        Assert.That(write.RowKeySpaces, Is.EqualTo(new[] { Orders }));
        Assert.That(Publish(gate, token), Is.False);
    }

    /// <summary>A snapshot from before the commit, and a fence from after it. No write is left to compare.</summary>
    [Test]
    public void AStatementThatTouchesTheTableAfterTheCommit_NeedsASnapshotAboveIt([Values] bool above)
    {
        CachePublishGate gate = new();
        CacheWrite write = Write(Row(3));
        gate.BeginWrite(write);
        gate.EndWrite(write, At(20));

        Assert.That(Publish(gate, Read(gate, At(above ? 20 : 19))), Is.EqualTo(above));
    }

    [Test]
    public void AWriteWithUnknownKeys_RefusesEveryStatementOfTheTable_AndIsReportedAtTheTouch()
    {
        CachePublishGate gate = new();
        CacheGenerationToken before = Read(gate, At(10));
        gate.BeginWrite(CacheWrite.OfTables([Orders]));

        Assert.That(gate.BeginRead(new(At(10)), Orders).WriteInProgress, Is.True);
        Assert.That(Publish(gate, before), Is.False);

        CachePublishGate other = new();
        other.BeginWrite(Write(Row(1)));
        Assert.That(other.BeginRead(new(At(10)), Orders).WriteInProgress, Is.False, "the publish compares the keys");
    }

    /// <summary>
    /// The statement ends before it says what it read, for example in a test that has no collector. Every write then
    /// concerns it.
    /// </summary>
    [Test]
    public void AStatementWithNoReads_IsRefusedByEveryWrite()
    {
        CachePublishGate gate = new();
        CacheGenerationToken token = new(At(10));
        gate.BeginRead(token, Orders);
        gate.BeginWrite(Write(Row(3)));

        Assert.That(Publish(gate, token), Is.False);
    }

    /// <summary>A write above the limit is compared by its buckets alone, so a row of its table can be one of its keys.</summary>
    [Test]
    public void ALargeWrite_IsComparedByItsBuckets()
    {
        string[] keys = [.. Enumerable.Range(0, CacheWrite.MaxComparedKeys + 1).Select(row => $"{Orders}/x{row}")];

        foreach ((CacheWrite write, bool stored) in new[] { (Write(keys[1..]), true), (Write(keys), false) })
        {
            CachePublishGate gate = new();
            CacheGenerationToken byKey = Read(gate, At(10)), byIndex = Read(gate, At(10), ByCode);
            gate.BeginWrite(write);

            Assert.That(Publish(gate, byKey), Is.EqualTo(stored));
            Assert.That(Publish(gate, byIndex), Is.True, "the statement read no row");
        }
    }

    /// <summary>
    /// The gate keeps the finished writes for the open statements, up to a number of keys. A statement from before a
    /// write that it no longer has is refused, and a later one is not.
    /// </summary>
    [Test]
    public void WhenTheGateDropsAWrite_AStatementFromBeforeItIsRefused()
    {
        CachePublishGate gate = new();
        CacheGenerationToken before = Read(gate, At(10));
        int perWrite = CacheWrite.MaxComparedKeys, writes = CachePublishGate.MaxKeptKeys / perWrite;

        void Commit(int number)
        {
            CacheWrite write = Write([.. Enumerable.Range(0, perWrite).Select(row => $"{Orders}/{number}-{row}")]);
            gate.BeginWrite(write);
            gate.EndWrite(write, At(20 + number));
        }

        for (int i = 0; i < writes; i++)
            Commit(i);

        Assert.That(Publish(gate, before), Is.True, "every write is kept, and none has a row of the statement");

        CacheGenerationToken after = Read(gate, At(1_000));
        Commit(writes);

        Assert.That(Publish(gate, before), Is.False);
        Assert.That(Publish(gate, after), Is.True);
        Assert.That(gate.Size.KeptWrites, Is.InRange(1, writes / 2));

        gate.EndRead(before);
        gate.EndRead(after);
        Assert.That(gate.Size.KeptWrites, Is.Zero, "no statement is open");
    }

    /// <summary>A write can begin while the gate compares the earlier ones with no lock.</summary>
    [Test]
    public void AWriteThatBeginsDuringThePublish_IsComparedToo()
    {
        CachePublishGate gate = new();
        CacheGenerationToken token = Read(gate, At(10));
        CacheWrite late = Write(Row(2));

        CacheWrite first = CacheWrite.OfKeys(new KeysWithAction([Row(3)], () => gate.BeginWrite(late)));
        gate.BeginWrite(first);

        Assert.That(Publish(gate, token), Is.False);
        Assert.That(late.BeginNumber, Is.Positive, "the write began during the comparison");
    }

    /// <summary>Runs an action at the second enumeration. The first one is the construction of the write.</summary>
    private sealed class KeysWithAction(string[] keys, Action action) : IReadOnlyCollection<(string key, KeyValueDurability durability)>
    {
        private int reads;

        public int Count => keys.Length;

        public IEnumerator<(string key, KeyValueDurability durability)> GetEnumerator()
        {
            if (++reads == 2)
                action();

            return keys.Select(key => (key, KeyValueDurability.Persistent)).GetEnumerator();
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }

    // ── Writes that a watch reports ──────────────────────────────────────────

    private static void Report(CachePublishGate gate, params (string Key, long At)[] writes)
    {
        List<WatchedWrite> list = [.. writes.Select(write => new WatchedWrite(write.Key, At(write.At)))];
        list.Sort(WatchedWrite.CompareForEviction);
        gate.ApplyWatchedWrites(Orders, list, At(writes.Max(write => write.At)), () => { });
    }

    [TestCase(3, 20, true, TestName = "another row, above the snapshot")]
    [TestCase(2, 20, false, TestName = "a row of the statement, above the snapshot")]
    [TestCase(2, 10, true, TestName = "a row of the statement, at the snapshot")]
    public void AWatchedWriteDuringTheRun_IsComparedByItsKeyAndItsTime(int row, long time, bool stored)
    {
        CachePublishGate gate = new();
        gate.BeginWatch(Orders, At(5), () => { });
        CacheGenerationToken token = Read(gate, At(10));

        // The report also has a write that the statement saw and one to another row.
        Report(gate, (Row(1), 9), (Row(row), time), (Row(7), 30));

        Assert.That(Publish(gate, token), Is.EqualTo(stored));
    }

    /// <summary>The watch can miss a write from before it began or after it ended, and it does not know the key.</summary>
    [Test]
    public void TheBeginAndTheEndOfAWatch_ConcernEveryRow()
    {
        CachePublishGate gate = new();
        CacheGenerationToken below = Read(gate, At(10)), above = Read(gate, At(30));

        gate.BeginWatch(Orders, At(20), () => { });
        Assert.That(Publish(gate, below), Is.False);
        Assert.That(Publish(gate, above), Is.True, "its snapshot holds every write from before the watch");

        gate.EndWatch(Orders, At(40), () => { });
        Assert.That(Publish(gate, above), Is.False);
        Assert.That(Publish(gate, Read(gate, At(39))), Is.False);
        Assert.That(Publish(gate, Read(gate, At(40))), Is.True);
    }

    /// <summary>A read of the latest values has no time to compare with the time of a report that comes late.</summary>
    [Test]
    public void AReadWithNoSnapshot_IsRefusedWhileTheTableIsWatched()
    {
        CachePublishGate gate = new();
        CacheGenerationToken before = Read(gate, HLCTimestamp.Zero);
        Assert.That(Publish(gate, before), Is.True);

        gate.BeginWatch(Orders, At(20), () => { });
        Assert.That(Publish(gate, before), Is.False);
        Assert.That(Publish(gate, Read(gate, HLCTimestamp.Zero)), Is.False);
    }

    // ── Life of the states ───────────────────────────────────────────────────

    /// <summary>A cursor that nobody reads never closes its token.</summary>
    [Test]
    public void TheSweep_ClosesAStatementThatStaysOpen()
    {
        CachePublishGate gate = new();
        CacheGenerationToken token = Read(gate, At(10));
        Assert.That(Publish(gate, token), Is.True);

        gate.Sweep(Environment.TickCount64 + CachePublishGate.MaxReadAgeMs + 1_000);

        Assert.That(Publish(gate, token), Is.False, "the gate kept no write for it from then on");
        Assert.That(gate.Size.OpenReads, Is.Zero);
        gate.EndRead(token);
        Assert.That(gate.Size.OpenReads, Is.Zero);
    }

    [Test]
    public void TheSweep_RemovesATableThatNothingUses_AndKeepsItsCommitTime()
    {
        CachePublishGate gate = new();
        CacheWrite write = Write(Row(1));
        gate.BeginWrite(write);

        long later = Environment.TickCount64 + CachePublishGate.MaxIdleAgeMs + 1_000;
        gate.Sweep(later);
        Assert.That(gate.Size.Tables, Is.EqualTo(1), "the write has no outcome");

        gate.EndWrite(write, At(50));
        gate.Sweep(Environment.TickCount64);
        Assert.That(gate.Size.Tables, Is.EqualTo(1), "the table was in use a moment ago");

        gate.Sweep(later);
        Assert.That(gate.Size.Tables, Is.Zero);

        Assert.That(Publish(gate, Read(gate, At(49))), Is.False, "the statement does not hold the write");
        Assert.That(Publish(gate, Read(gate, At(50))), Is.True);
    }

    [Test]
    public void TheSweep_KeepsAWatchedTable()
    {
        CachePublishGate gate = new();
        gate.BeginWatch(Orders, At(20), () => { });
        gate.Sweep(Environment.TickCount64 + CachePublishGate.MaxIdleAgeMs + 1_000);

        Assert.That(gate.Size.Tables, Is.EqualTo(1));
    }
}
