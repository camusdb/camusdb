/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor.Models;
using Kommander.Time;

namespace CamusDB.Tests.Catalogs;

/// <summary>
/// The apply of the edition deltas on its own: each delta is safe to apply two times, as a Raft re-delivery
/// or a replay at restart does, and the rules of the edition records hold in log order.
/// </summary>
[TestFixture]
internal sealed class TestEditionDeltaApplier
{
    private static readonly HLCTimestamp At = new(1, 1_000_000, 0);

    private static SchemaChangeLogEntry Entry<T>(SchemaOp op, T payload) => new()
    {
        Ts = At,
        Database = "db",
        FromVersion = 1,
        ToVersion = 2,
        Op = op,
        Payload = SchemaChangeLogEntryCodec.EncodePayload(payload),
    };

    private static SchemaBeginEditionPayload Begin(long number, string name) => new()
    {
        Number = number,
        Name = name,
        ParentNumber = 0,
        CreatedAt = At,
    };

    private static SchemaEditionStatePayload Step(long number, EditionState from, EditionState to, bool endsBlock = false, bool clears = false, string? error = null) => new()
    {
        Number = number,
        ExpectedState = from,
        State = to,
        EndsBlock = endsBlock,
        ClearsMigration = clears,
        At = At,
        Error = error,
    };

    [Test]
    public void BeginEdition_AppliedTwice_CreatesOneRecord()
    {
        Schema schema = new();
        SchemaBeginEditionPayload payload = Begin(1, "v1");

        Assert.IsFalse(EditionDeltaApplier.WasApplied(schema, Entry(SchemaOp.BeginEdition, payload)));

        EditionDeltaApplier.ApplyBeginEdition(schema, payload);
        SchemaEditions first = schema.Editions!;

        Assert.IsTrue(EditionDeltaApplier.WasApplied(schema, Entry(SchemaOp.BeginEdition, payload)));
        EditionDeltaApplier.ApplyBeginEdition(schema, payload);

        Assert.AreSame(first, schema.Editions);
        Assert.AreEqual(2, schema.Editions!.Records.Count);
        Assert.AreEqual(EditionState.Starting, schema.Editions.Find("v1")!.State);
        Assert.IsTrue(schema.Editions.Migration!.Recording);
    }

    [Test]
    public void BeginEdition_WhileAMigrationIsLive_OrWithAUsedName_IsRefused()
    {
        Schema schema = new();
        EditionDeltaApplier.ApplyBeginEdition(schema, Begin(1, "v1"));

        SchemaDeltaRefusedException e = Assert.Throws<SchemaDeltaRefusedException>(() => EditionDeltaApplier.ApplyBeginEdition(schema, Begin(2, "v2")))!;
        Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, e.Code);

        e = Assert.Throws<SchemaDeltaRefusedException>(() => EditionDeltaApplier.ApplyBeginEdition(schema, Begin(2, "V1")))!;
        Assert.AreEqual(CamusDBErrorCodes.EditionAlreadyExists, e.Code);
    }

    [Test]
    public void StateSteps_AppliedTwice_ChangeTheRecordOnce()
    {
        Schema schema = new();
        EditionDeltaApplier.ApplyBeginEdition(schema, Begin(1, "v1"));

        SchemaEditionStatePayload end = Step(1, EditionState.Starting, EditionState.Active, endsBlock: true);
        EditionDeltaApplier.ApplySetEditionState(schema, end);
        Assert.IsTrue(EditionDeltaApplier.WasApplied(schema, Entry(SchemaOp.SetEditionState, end)));
        SchemaEditions afterEnd = schema.Editions!;
        EditionDeltaApplier.ApplySetEditionState(schema, end);
        Assert.AreSame(afterEnd, schema.Editions);
        Assert.IsFalse(schema.Editions!.Migration!.Recording);

        SchemaEditionStatePayload start = Step(1, EditionState.Active, EditionState.Completing);
        start.ParentState = EditionState.Retired;
        EditionDeltaApplier.ApplySetEditionState(schema, start);
        EditionDeltaApplier.ApplySetEditionState(schema, start);
        Assert.AreEqual(EditionState.Completing, schema.Editions!.Find(1)!.State);
        Assert.AreEqual(EditionState.Retired, schema.Editions.Find(0)!.State);

        SchemaEditionStatePayload error = Step(1, EditionState.Completing, EditionState.Completing, error: "CADB0502: busy");
        Assert.IsFalse(EditionDeltaApplier.WasApplied(schema, Entry(SchemaOp.SetEditionState, error)));
        EditionDeltaApplier.ApplySetEditionState(schema, error);
        Assert.IsTrue(EditionDeltaApplier.WasApplied(schema, Entry(SchemaOp.SetEditionState, error)));
        Assert.AreEqual("CADB0502: busy", schema.Editions!.Find(1)!.LastError);
        Assert.AreEqual(EditionState.Completing, schema.Editions.Find(1)!.State);

        SchemaEditionStatePayload finish = Step(1, EditionState.Completing, EditionState.Current, clears: true);
        EditionDeltaApplier.ApplySetEditionState(schema, finish);
        EditionDeltaApplier.ApplySetEditionState(schema, finish);
        EditionRecord current = schema.Editions!.Find(1)!;
        Assert.AreEqual(EditionState.Current, current.State);
        Assert.IsNull(current.LastError);
        Assert.IsNull(current.Migration);
        Assert.AreSame(current, schema.Editions.Current);
    }

    [Test]
    public void StateStep_FromAnotherState_IsRefused()
    {
        Schema schema = new();
        EditionDeltaApplier.ApplyBeginEdition(schema, Begin(1, "v1"));
        EditionDeltaApplier.ApplySetEditionState(schema, Step(1, EditionState.Starting, EditionState.Active, endsBlock: true));
        EditionDeltaApplier.ApplySetEditionState(schema, Step(1, EditionState.Active, EditionState.RollingBack));

        SchemaDeltaRefusedException e = Assert.Throws<SchemaDeltaRefusedException>(
            () => EditionDeltaApplier.ApplySetEditionState(schema, Step(1, EditionState.Active, EditionState.Completing)))!;
        Assert.AreEqual(CamusDBErrorCodes.ConcurrentSchemaChange, e.Code);
    }

    private static Schema ActiveWithDeadline(HLCTimestamp deadline)
    {
        Schema schema = new();
        SchemaBeginEditionPayload begin = Begin(1, "v1");
        begin.Deadline = deadline;
        EditionDeltaApplier.ApplyBeginEdition(schema, begin);
        EditionDeltaApplier.ApplySetEditionState(schema, Step(1, EditionState.Starting, EditionState.Active, endsBlock: true));
        return schema;
    }

    /// <summary>
    /// The refusal of the previous edition applies one time: a re-delivered entry finds it recorded and changes
    /// nothing, and a new deadline takes it back.
    /// </summary>
    /// <summary>
    /// A forget marks each finished edition and skips a live one. A second apply changes nothing. A forgotten edition
    /// leaves the listing, keeps its name and its number, and is still found by name.
    /// </summary>
    [Test]
    public void Forget_AppliedTwice_MarksFinishedEditionsOnce_AndKeepsTheirNames()
    {
        Schema schema = new()
        {
            Editions = new SchemaEditions(
            [
                new EditionRecord { Number = 0, Name = "base", State = EditionState.Retired, CreatedAt = At, StateChangedAt = At },
                new EditionRecord { Number = 1, Name = "v1", State = EditionState.RolledBack, ParentNumber = 0, CreatedAt = At, StateChangedAt = At, LastError = "x" },
                new EditionRecord { Number = 2, Name = "v2", State = EditionState.Current, ParentNumber = 0, CreatedAt = At, StateChangedAt = At },
            ]),
        };

        SchemaEditionForgetPayload forget = new() { Numbers = [0, 1, 2, 9] };
        Assert.IsFalse(EditionDeltaApplier.WasApplied(schema, Entry(SchemaOp.ForgetEditions, forget)));

        EditionDeltaApplier.ApplyForgetEditions(schema, forget);
        SchemaEditions forgotten = schema.Editions!;

        Assert.IsTrue(EditionDeltaApplier.WasApplied(schema, Entry(SchemaOp.ForgetEditions, forget)));
        Assert.IsTrue(forgotten.Find("base")!.Forgotten);
        Assert.IsTrue(forgotten.Find("v1")!.Forgotten);
        Assert.IsNull(forgotten.Find("v1")!.LastError);
        Assert.IsFalse(forgotten.Find("v2")!.Forgotten);
        Assert.That(forgotten.Listed.Select(record => record.Name), Is.EqualTo(new[] { "v2" }));
        Assert.AreEqual(3, forgotten.Records.Count);
        Assert.AreEqual(3, forgotten.NextNumber);

        EditionDeltaApplier.ApplyForgetEditions(schema, forget);
        Assert.AreSame(forgotten, schema.Editions);
        CollectionAssert.AreEquivalent(new long[] { 0, 1, 2, 9 }, EditionDeltaApplier.RecordsWrittenBy(schema, Entry(SchemaOp.ForgetEditions, forget)));
    }

    /// <summary>
    /// A forget of many finished editions changes each of them and publishes one new snapshot, with the records in
    /// number order. The live edition and the names stay.
    /// </summary>
    [Test]
    public void Forget_ManyEditions_MarksEachOne_InOneSnapshot()
    {
        List<EditionRecord> records = [new EditionRecord { Number = 0, Name = "base", State = EditionState.Retired, CreatedAt = At, StateChangedAt = At }];
        for (int i = 1; i < 2000; i++)
            records.Add(new EditionRecord { Number = i, Name = "v" + i, State = EditionState.Retired, ParentNumber = i - 1, CreatedAt = At, StateChangedAt = At });
        records.Add(new EditionRecord { Number = 2000, Name = "v2000", State = EditionState.Current, ParentNumber = 1999, CreatedAt = At, StateChangedAt = At });

        Schema schema = new() { Editions = new SchemaEditions(records) };
        SchemaEditionForgetPayload forget = new() { Numbers = Enumerable.Range(0, 1980).Select(n => (long)n).ToList() };

        long before = System.GC.GetAllocatedBytesForCurrentThread();
        EditionDeltaApplier.ApplyForgetEditions(schema, forget);
        long allocated = System.GC.GetAllocatedBytesForCurrentThread() - before;

        SchemaEditions forgotten = schema.Editions!;
        Assert.AreEqual(2001, forgotten.Records.Count);
        Assert.AreEqual(21, forgotten.Listed.Count());
        Assert.IsTrue(forgotten.Find("v1979")!.Forgotten);
        Assert.IsFalse(forgotten.Find("v1980")!.Forgotten);
        Assert.AreEqual(EditionState.Current, forgotten.Current.State);
        Assert.That(forgotten.Records.Select(record => record.Number), Is.Ordered);

        // One copy of the list and one record for each forgotten edition; a copy for each record was 64 MB here.
        Assert.That(allocated, Is.LessThan(4_000_000), "allocated bytes");
    }

    [Test]
    public void Refusal_AppliedTwice_RecordsItOnce_AndANewDeadlineTakesItBack()
    {
        HLCTimestamp deadline = new(1, 2_000_000, 0);
        Schema schema = ActiveWithDeadline(deadline);

        SchemaEditionRefusalPayload refusal = new() { Number = 1, Deadline = deadline, At = new HLCTimestamp(1, 2_000_100, 0) };
        Assert.IsFalse(EditionDeltaApplier.WasApplied(schema, Entry(SchemaOp.RefusePreviousEdition, refusal)));

        EditionDeltaApplier.ApplyRefusePreviousEdition(schema, refusal);
        SchemaEditions refused = schema.Editions!;
        Assert.IsTrue(EditionDeltaApplier.WasApplied(schema, Entry(SchemaOp.RefusePreviousEdition, refusal)));
        Assert.IsTrue(refused.Migrating!.RefusesPrevious);
        Assert.AreEqual(refusal.At, refused.Migrating.PreviousRefusedAt);

        EditionDeltaApplier.ApplyRefusePreviousEdition(schema, refusal);
        Assert.AreSame(refused, schema.Editions);

        SchemaEditionDeadlinePayload extended = new() { Number = 1, Deadline = new HLCTimestamp(1, 9_000_000, 0) };
        EditionDeltaApplier.ApplySetEditionDeadline(schema, extended);
        Assert.IsFalse(schema.Editions!.Migrating!.RefusesPrevious);
        Assert.IsTrue(schema.Editions.Migrating.PreviousRefusedAt.IsNull());
        Assert.IsFalse(EditionDeltaApplier.WasApplied(schema, Entry(SchemaOp.RefusePreviousEdition, refusal)));
    }

    /// <summary>
    /// A refusal that a new deadline overtook, and a refusal of an edition that left the active state, are refused
    /// on every node and change nothing. A removed deadline closes nothing either.
    /// </summary>
    [Test]
    public void Refusal_ThatANewDeadlineOrAStepOvertook_IsRefused()
    {
        HLCTimestamp deadline = new(1, 2_000_000, 0);
        Schema schema = ActiveWithDeadline(deadline);
        SchemaEditionRefusalPayload stale = new() { Number = 1, Deadline = deadline, At = new HLCTimestamp(1, 2_000_100, 0) };

        EditionDeltaApplier.ApplySetEditionDeadline(schema, new SchemaEditionDeadlinePayload { Number = 1, Deadline = new HLCTimestamp(1, 9_000_000, 0) });
        SchemaDeltaRefusedException moved = Assert.Throws<SchemaDeltaRefusedException>(
            () => EditionDeltaApplier.ApplyRefusePreviousEdition(schema, stale))!;
        Assert.AreEqual(CamusDBErrorCodes.ConcurrentSchemaChange, moved.Code);
        Assert.IsFalse(schema.Editions!.Migrating!.RefusesPrevious);

        EditionDeltaApplier.ApplySetEditionDeadline(schema, new SchemaEditionDeadlinePayload { Number = 1, Deadline = HLCTimestamp.Zero });
        Assert.Throws<SchemaDeltaRefusedException>(() => EditionDeltaApplier.ApplyRefusePreviousEdition(
            schema, new SchemaEditionRefusalPayload { Number = 1, Deadline = HLCTimestamp.Zero, At = stale.At }));

        Schema rolling = ActiveWithDeadline(deadline);
        EditionDeltaApplier.ApplySetEditionState(rolling, Step(1, EditionState.Active, EditionState.RollingBack));
        SchemaDeltaRefusedException stepped = Assert.Throws<SchemaDeltaRefusedException>(
            () => EditionDeltaApplier.ApplyRefusePreviousEdition(rolling, stale))!;
        Assert.AreEqual(CamusDBErrorCodes.ConcurrentSchemaChange, stepped.Code);
        Assert.IsTrue(rolling.Editions!.Find(1)!.PreviousRefusedAt.IsNull());
    }

    /// <summary>
    /// The lookup of an edition by name and by number finds each record of a database that keeps many retired
    /// records, matches a name with no regard to case, and gives null for a record that does not exist. The live
    /// records are checked first, the others through a map by name and a binary search by number.
    /// </summary>
    [Test]
    public void Find_ByNameAndByNumber_AmongManyRetiredRecords()
    {
        List<EditionRecord> records = [];
        for (int i = 999; i >= 0; i--)
            records.Add(new EditionRecord
            {
                Number = i,
                Name = "e" + i,
                State = i == 999 ? EditionState.Current : EditionState.Retired,
                CreatedAt = At,
                StateChangedAt = At,
            });

        SchemaEditions editions = new(records);

        Assert.AreSame(editions.Current, editions.Find("E999"));
        Assert.AreSame(editions.Current, editions.Find(999));

        foreach (int number in new[] { 0, 1, 2, 499, 500, 998 })
        {
            Assert.AreEqual(number, editions.Find("e" + number)!.Number);
            Assert.AreEqual("e" + number, editions.Find(number)!.Name);
        }

        Assert.IsNull(editions.Find("missing"));
        Assert.IsNull(editions.Find(1000));
        Assert.IsNull(editions.Find(-1));
    }
}
