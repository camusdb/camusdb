/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;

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
