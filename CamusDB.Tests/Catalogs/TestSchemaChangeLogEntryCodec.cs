/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Serializer;

using Kommander.Time;

using NUnit.Framework;

namespace CamusDB.Tests.Catalogs;

[TestFixture]
public sealed class TestSchemaChangeLogEntryCodec
{
    /// <summary>
    /// One representative entry per <see cref="SchemaOp"/>, each carrying the payload type its op
    /// really uses. Round-tripping all of them proves two things at once: the frame preserves the
    /// entry, and every payload type is registered for source-generated serialization — an
    /// unregistered one throws instead of silently falling back to reflection.
    /// </summary>
    private static ExtensionDefinition ExtensionRecord() => new()
    {
        Name = "geo",
        Version = "1.2.0",
        Sha256 = new string('e', 64),
        Requires = ["units"],
        Members =
        [
            new() { Kind = ExtensionMemberKind.Function, Name = "distance" },
            new() { Kind = ExtensionMemberKind.Trigger, Name = "Geo.AuditTrigger" },
        ],
        InstalledAt = new HLCTimestamp(1, 2, 3),
        UpdatedAt = new HLCTimestamp(4, 5, 6),
    };

    private static InlineFunctionDefinition FunctionRecord() => new()
    {
        Name = "slugify",
        Parameters = [new InlineFunctionParameter { Name = "s", Type = ColumnType.String }, new InlineFunctionParameter { Name = "tags", Type = ColumnType.Array, ElementType = ColumnType.String }],
        ReturnType = ColumnType.Array,
        ReturnElementType = ColumnType.String,
        NullInput = InlineFunctionNullInput.Called,
        Source = "return s.Split('-');",
        SourceSha256 = "ab12",
        LanguageVersion = "CSharp12",
        RuleRevision = 1,
        Owner = "root",
        OwnerId = "u-1",
        CreatedAt = new HLCTimestamp(1, 2, 3),
        UpdatedAt = new HLCTimestamp(4, 5, 6),
        Generation = 3,
    };

    private static SchemaSetPublicExecutePayload PublicExecutePayload(string name) => new()
    {
        Name = name,
        CreatedAt = new HLCTimestamp(1, 2, 3),
        PublicExecute = true,
        UpdatedAt = new HLCTimestamp(4, 5, 6),
    };

    private static InlineProcedureDefinition ProcedureRecord() => new()
    {
        Name = "transfer",
        Parameters = [new InlineFunctionParameter { Name = "amount", Type = ColumnType.Integer64 }, new InlineFunctionParameter { Name = "tags", Type = ColumnType.Array, ElementType = ColumnType.String }],
        Source = "await Sql.ExecuteAsync(\"DELETE FROM x\");",
        SourceSha256 = "cd34",
        LanguageVersion = "CSharp13",
        RuleRevision = 3,
        CalledFunctions = ["normalize", "slugify"],
        SqlFunctions = ["count", "geo.near"],
        Owner = "root",
        OwnerId = "u-1",
        CreatedAt = new HLCTimestamp(1, 2, 3),
        UpdatedAt = new HLCTimestamp(4, 5, 6),
        Generation = 2,
    };

    private static IEnumerable<TestCaseData> EveryOp()
    {
        foreach ((SchemaOp op, object payload) in Payloads())
            yield return new TestCaseData(op, payload).SetName($"RoundTrip_{op}");
    }

    private static IEnumerable<(SchemaOp, object)> Payloads()
    {
        yield return (SchemaOp.CreateTable, CreateTablePayload());

        SchemaCreateTablePayload adopting = CreateTablePayload();
        adopting.AdoptStagingTableId = "B7";
        yield return (SchemaOp.CreatePopulatedMaterializedView, adopting);

        yield return (SchemaOp.DropTable, new SchemaDropTablePayload { TableName = "robots", Deferred = true, ExpectedTableId = "A0" });
        yield return (SchemaOp.AddColumn, AlterColumnPayload());
        yield return (SchemaOp.DropColumn, AlterColumnPayload());
        yield return (SchemaOp.AddIndex, IndexPayload());
        yield return (SchemaOp.DropIndex, IndexPayload());
        yield return (SchemaOp.SetElementState, new SchemaElementStatePayload
        {
            TableName = "robots",
            ElementName = "name",
            ElementKind = SchemaElementKind.Column,
            State = SchemaElementState.Public
        });
        yield return (SchemaOp.RenameTable, RenamePayload(SchemaRenameKind.Table));
        yield return (SchemaOp.RenameColumn, RenamePayload(SchemaRenameKind.Column));
        yield return (SchemaOp.RenameIndex, RenamePayload(SchemaRenameKind.Index));
        yield return (SchemaOp.AddCheckConstraint, new SchemaCheckConstraintPayload
        {
            TableName = "robots",
            ConstraintName = "robots_age_positive",
            Expression = "age > 0",
            ReferencedColumns = ["age"]
        });
        yield return (SchemaOp.DropCheckConstraint, new SchemaCheckConstraintPayload
        {
            TableName = "robots",
            ConstraintName = "robots_age_positive"
        });
        yield return (SchemaOp.SetColumnNotNull, new SchemaSetColumnNotNullPayload
        {
            TableName = "robots",
            ColumnName = "name",
            NotNull = true,
            ConstraintName = "robots_name_not_null"
        });
        yield return (SchemaOp.RelinkTable, new SchemaRelinkTablePayload
        {
            TableId = "A0",
            TableName = "robots_recovered",
            Version = 3,
            Kind = RelationKind.Table,
            Columns = [ColumnPayload("id", ColumnType.Id)]
        });
        yield return (SchemaOp.SetTableSettings, new SchemaSetTableSettingsPayload
        {
            TableName = "robots",
            Settings = new Dictionary<string, string> { ["ttl_column"] = "created_at" },
            RemovedKeys = ["ttl_interval"]
        });
        yield return (SchemaOp.SetComment, new SchemaSetCommentPayload
        {
            TableName = "robots",
            Target = CommentTarget.Column,
            ElementName = "name",
            Comment = "the robot's name"
        });
        yield return (SchemaOp.CreateView, ViewPayload());
        yield return (SchemaOp.ReplaceView, ViewPayload());
        yield return (SchemaOp.DropView, new SchemaDropViewPayload { ViewName = "active_robots" });
        yield return (SchemaOp.RenameView, RenamePayload(SchemaRenameKind.Table));
        yield return (SchemaOp.SetViewDefinition, new SchemaSetViewDefinitionPayload
        {
            ViewName = "active_robots",
            Definition = new ViewDefinition { Sql = "SELECT * FROM machines" }
        });
        yield return (SchemaOp.SetMaterializedViewState, new SchemaSetMatViewStatePayload
        {
            TableId = "A0",
            IsPopulated = true,
            RefreshedAt = new HLCTimestamp(1, 500, 7),
            SwapToTableId = "A1",
            ExpectedMetadataGeneration = 4
        });
        yield return (SchemaOp.SetColumnStorage, new SchemaSetColumnStoragePayload
        {
            TableName = "robots",
            ColumnName = "name",
            Storage = ColumnStorageStrategy.External
        });
        yield return (SchemaOp.TruncateTable, new SchemaTruncateTablePayload
        {
            TableId = "A0",
            TableName = "robots",
            ExpectedStorageId = "A0",
            ExpectedContentsGeneration = 1
        });
        yield return (SchemaOp.CreateSequence, new SchemaSequencePayload
        {
            SequenceId = "A2",
            SequenceName = "order_no",
            StartValue = 10,
            Increment = 5,
            MinValue = 10,
            MaxValue = 1000,
            CacheSize = 1,
            OwnedByTableId = "A0",
            Comment = "order numbers"
        });
        yield return (SchemaOp.DropSequence, new SchemaDropSequencePayload
        {
            SequenceName = "order_no",
            SequenceId = "A2"
        });
        yield return (SchemaOp.RenameSequence, new SchemaRenamePayload
        {
            Kind = SchemaRenameKind.Sequence,
            TableName = "order_no",
            NewName = "order_number"
        });
        yield return (SchemaOp.AddForeignKey, AddForeignKeyPayload());
        yield return (SchemaOp.CreateTrigger, new SchemaCreateTriggerPayload
        {
            TableName = "robots",
            TableId = "A0",
            Trigger = new TriggerDefinition
            {
                Name = "audit",
                Timing = TriggerFireTiming.Before,
                Events = TriggerEventSet.Insert | TriggerEventSet.Delete,
                TypeName = "Ext.AuditTrigger",
                ExtensionName = "ext",
                CreatedAt = new HLCTimestamp(1, 2, 3),
            },
        });
        yield return (SchemaOp.DropTrigger, new SchemaDropTriggerPayload { TableName = "robots", TableId = "A0", TriggerName = "audit" });
        yield return (SchemaOp.CreateExtension, new SchemaExtensionPayload { Extension = ExtensionRecord() });
        yield return (SchemaOp.UpdateExtension, new SchemaExtensionPayload { Extension = ExtensionRecord(), FromVersion = "0.9.0" });
        yield return (SchemaOp.DropExtension, new SchemaDropExtensionPayload { ExtensionName = "geo", Version = "1.2.0", InstalledAt = new HLCTimestamp(1, 2, 3) });
        yield return (SchemaOp.CreateFunction, new SchemaFunctionPayload { Function = FunctionRecord() });
        yield return (SchemaOp.ReplaceFunction, new SchemaFunctionPayload { Function = FunctionRecord(), FromGeneration = 2 });
        yield return (SchemaOp.DropFunction, new SchemaDropFunctionPayload { FunctionName = "slugify", CreatedAt = new HLCTimestamp(1, 2, 3) });
        yield return (SchemaOp.SetFunctionOwner, new SchemaSetFunctionOwnerPayload
        {
            FunctionName = "slugify",
            CreatedAt = new HLCTimestamp(1, 2, 3),
            Owner = "analyst",
            OwnerId = "u-7",
            UpdatedAt = new HLCTimestamp(4, 5, 6),
        });
        yield return (SchemaOp.CreateProcedure, new SchemaProcedurePayload { Procedure = ProcedureRecord() });
        yield return (SchemaOp.ReplaceProcedure, new SchemaProcedurePayload { Procedure = ProcedureRecord(), FromGeneration = 1 });
        yield return (SchemaOp.DropProcedure, new SchemaDropProcedurePayload { ProcedureName = "transfer", CreatedAt = new HLCTimestamp(1, 2, 3) });
        yield return (SchemaOp.SetProcedureOwner, new SchemaSetProcedureOwnerPayload
        {
            ProcedureName = "transfer",
            CreatedAt = new HLCTimestamp(1, 2, 3),
            Owner = "analyst",
            OwnerId = "u-7",
            UpdatedAt = new HLCTimestamp(4, 5, 6),
        });
        yield return (SchemaOp.SetExtensionPublicExecute, PublicExecutePayload("geo"));
        yield return (SchemaOp.SetFunctionPublicExecute, PublicExecutePayload("slugify"));
        yield return (SchemaOp.SetProcedurePublicExecute, PublicExecutePayload("transfer"));
        yield return (SchemaOp.BeginEdition, new SchemaBeginEditionPayload
        {
            Number = 2,
            Name = "v2",
            ParentNumber = 1,
            CreatedAt = new HLCTimestamp(1, 2, 3),
            Deadline = new HLCTimestamp(4, 5, 6),
        });
        yield return (SchemaOp.SetEditionState, new SchemaEditionStatePayload
        {
            Number = 2,
            ExpectedState = CamusDB.Core.Catalogs.Editions.EditionState.Active,
            State = CamusDB.Core.Catalogs.Editions.EditionState.Completing,
            ParentState = CamusDB.Core.Catalogs.Editions.EditionState.Retired,
            At = new HLCTimestamp(7, 8, 9),
            Error = "step failed",
        });
        yield return (SchemaOp.SetEditionDeadline, new SchemaEditionDeadlinePayload { Number = 2, Deadline = new HLCTimestamp(4, 5, 6) });
        yield return (SchemaOp.RefusePreviousEdition, new SchemaEditionRefusalPayload { Number = 2, Deadline = new HLCTimestamp(4, 5, 6), At = new HLCTimestamp(4, 6, 0) });
        yield return (SchemaOp.ForgetEditions, new SchemaEditionForgetPayload { Numbers = [0, 2] });
        yield return (SchemaOp.SetColumnUsing, new SchemaColumnUsingPayload
        {
            TableName = "robots",
            ColumnId = "c7",
            Expression = new ColumnUsingExpression("upper(__camus_col_c2)", ColumnType.String, ["c2"], ColumnUsingDirection.Down, "v2", "name")
        });
        yield return (SchemaOp.PendingChangeSet, new SchemaChangeSetPayload
        {
            ChangeSetId = "c1",
            BaseVersion = 7,
            Deltas = [SchemaChangeLogEntryCodec.Encode(Entry(SchemaOp.CreateTable, EncodePayload(CreateTablePayload())))],
        });
        yield return (SchemaOp.PublishChangeSet, new SchemaChangeSetDecisionPayload { ChangeSetId = "c1" });
        yield return (SchemaOp.AbortChangeSet, new SchemaChangeSetDecisionPayload { ChangeSetId = "c1" });
        yield return (SchemaOp.AlterSequence, new SchemaAlterSequencePayload
        {
            SequenceId = "A2",
            StartValue = 20,
            Increment = 2,
            MinValue = 20,
            MaxValue = 2000,
            CacheSize = 4,
            SetOwner = true,
            OwnedByTableId = "A0",
            Comment = "retuned",
            SetComment = true
        });
    }

    /// <summary>
    /// A foreign-key state change is carried by the same op as a column or index state change, told
    /// apart only by the element kind. The kind must survive both the framed and the legacy form, or a
    /// follower would look for a column of that name.
    /// </summary>
    [Test]
    public void SetElementState_RoundTripsTheForeignKeyKind()
    {
        SchemaElementStatePayload payload = new()
        {
            TableName = "robots",
            ElementName = "robots_name_fkey",
            ElementKind = SchemaElementKind.ForeignKey,
            State = SchemaElementState.Public
        };

        SchemaChangeLogEntry framed = SchemaChangeLogEntryCodec.Decode(SchemaChangeLogEntryCodec.Encode(Entry(SchemaOp.SetElementState, EncodePayload(payload))));
        Assert.AreEqual(SchemaElementKind.ForeignKey, framed.GetPayload<SchemaElementStatePayload>().ElementKind);

        SchemaChangeLogEntry legacy = Entry(SchemaOp.SetElementState, Serializator.Serialize(payload));
        legacy.PayloadFormat = SchemaPayloadFormat.Utf16Legacy;
        SchemaChangeLogEntry legacyRoundTrip = SchemaChangeLogEntryCodec.Decode(Serializator.Serialize(legacy));
        Assert.AreEqual(SchemaElementKind.ForeignKey, legacyRoundTrip.GetPayload<SchemaElementStatePayload>().ElementKind);
    }

    [Test]
    public void CreateTable_RoundTripsForeignKeysAndTheOwnedIndex()
    {
        SchemaChangeLogEntry roundTrip = SchemaChangeLogEntryCodec.Decode(SchemaChangeLogEntryCodec.Encode(
            Entry(SchemaOp.CreateTable, EncodePayload(CreateTablePayload()))));

        SchemaCreateTablePayload decoded = roundTrip.GetPayload<SchemaCreateTablePayload>();
        ForeignKeySchema constraint = decoded.ForeignKeys!.Single();

        Assert.AreEqual("robots_name_fkey", constraint.Name);
        Assert.AreEqual("B7", constraint.ReferencedTableId);
        Assert.AreEqual(ForeignKeyAction.Restrict, constraint.OnUpdate);
        Assert.AreEqual(SchemaElementState.WriteOnly, constraint.State);
        Assert.AreEqual(constraint.Id, decoded.Indexes!.Single().OwnerConstraintId);
        Assert.AreEqual(constraint.BackingIndexId, decoded.Indexes!.Single().KvId);
    }

    [Test]
    public void AddForeignKey_RoundTripsTheConstraintAndTheClaimedIndex()
    {
        SchemaChangeLogEntry roundTrip = SchemaChangeLogEntryCodec.Decode(SchemaChangeLogEntryCodec.Encode(
            Entry(SchemaOp.AddForeignKey, EncodePayload(AddForeignKeyPayload()))));

        SchemaAddForeignKeyPayload decoded = roundTrip.GetPayload<SchemaAddForeignKeyPayload>();

        Assert.AreEqual("robots", decoded.TableName);
        Assert.AreEqual("A0", decoded.TableId);
        Assert.AreEqual("000000000000000000000201", decoded.ClaimedIndexId);
        Assert.AreEqual("robots_name_fkey", decoded.ForeignKey!.Name);
        Assert.AreEqual(decoded.ClaimedIndexId, decoded.ForeignKey.BackingIndexId);
        Assert.AreEqual(ForeignKeyAction.Restrict, decoded.ForeignKey.OnUpdate);
        Assert.AreEqual(SchemaElementState.WriteOnly, decoded.ForeignKey.State);
    }

    [Test]
    public void Payloads_CoverEverySchemaOp()
    {
        HashSet<SchemaOp> covered = [.. Payloads().Select(entry => entry.Item1)];

        Assert.That(covered, Is.EquivalentTo(Enum.GetValues<SchemaOp>()));
    }

    [TestCaseSource(nameof(EveryOp))]
    public void Encode_RoundTripsEveryOpThroughTheFramedFormat(SchemaOp op, object payload)
    {
        SchemaChangeLogEntry entry = Entry(op, EncodePayload(payload));

        SchemaChangeLogEntry roundTrip = SchemaChangeLogEntryCodec.Decode(SchemaChangeLogEntryCodec.Encode(entry));

        AssertSameEntry(entry, roundTrip);
        Assert.AreEqual(SchemaPayloadFormat.Utf8, roundTrip.PayloadFormat);
        AssertPayloadDecodes(roundTrip, payload);
    }

    [TestCaseSource(nameof(EveryOp))]
    public void Decode_ReadsPreFramingBytesForEveryOp(SchemaOp op, object payload)
    {
        // Built exactly as this engine wrote entries before the frame existed: the entry as UTF-16
        // JSON, with a payload that is itself UTF-16 JSON. Both are still sitting in Raft logs.
        SchemaChangeLogEntry entry = Entry(op, Serializator.Serialize(payload));
        entry.PayloadFormat = SchemaPayloadFormat.Utf16Legacy;

        SchemaChangeLogEntry roundTrip = SchemaChangeLogEntryCodec.Decode(Serializator.Serialize(entry));

        AssertSameEntry(entry, roundTrip);
        Assert.AreEqual(SchemaPayloadFormat.Utf16Legacy, roundTrip.PayloadFormat);
        AssertPayloadDecodes(roundTrip, payload);
    }

    [Test]
    public void Encode_ProducesSmallerBytesThanThePreFramingFormat()
    {
        SchemaChangeLogEntry framed = Entry(SchemaOp.CreateTable, EncodePayload(CreateTablePayload()));
        SchemaChangeLogEntry legacy = Entry(SchemaOp.CreateTable, Serializator.Serialize(CreateTablePayload()));

        Assert.Less(SchemaChangeLogEntryCodec.Encode(framed).Length, Serializator.Serialize(legacy).Length);
    }

    [Test]
    public void TryReadHeader_ReadsDatabaseIdAndVersionsFromAFramedEntry()
    {
        SchemaChangeLogEntry entry = Entry(SchemaOp.DropTable, EncodePayload(new SchemaDropTablePayload { TableName = "robots" }));
        entry.Database = "some_database_id";
        entry.FromVersion = 41;
        entry.ToVersion = 42;

        byte[] bytes = SchemaChangeLogEntryCodec.Encode(entry);

        Assert.True(SchemaChangeLogEntryCodec.TryReadHeader(bytes, out SchemaEntryHeader header));
        Assert.AreEqual("some_database_id", System.Text.Encoding.UTF8.GetString(header.DatabaseId));
        Assert.AreEqual(41, header.FromVersion);
        Assert.AreEqual(42, header.ToVersion);
    }

    [Test]
    public void TryReadHeader_RejectsPreFramingBytes()
    {
        byte[] legacy = Serializator.Serialize(Entry(SchemaOp.DropTable, []));

        Assert.False(SchemaChangeLogEntryCodec.TryReadHeader(legacy, out _));
    }

    [Test]
    public void TryReadHeader_RejectsATruncatedHeader()
    {
        byte[] bytes = SchemaChangeLogEntryCodec.Encode(Entry(SchemaOp.DropTable, []));

        // Cut inside the header the frame announces: the database id and the two versions no longer
        // fit, so there is nothing to read even though the magic byte is intact.
        Assert.False(SchemaChangeLogEntryCodec.TryReadHeader(bytes.AsSpan(0, 6), out _));
        Assert.False(SchemaChangeLogEntryCodec.TryReadHeader([], out _));
    }

    [Test]
    public void TryReadHeader_AllocatesNothing()
    {
        byte[] framed = SchemaChangeLogEntryCodec.Encode(Entry(SchemaOp.DropTable, []));
        byte[] legacy = Serializator.Serialize(Entry(SchemaOp.DropTable, []));
        byte[] truncated = framed.AsSpan(0, 6).ToArray();

        // Warm up so the measurement below covers the reads and not the one-time JIT of this method.
        ReadHeaders(framed, legacy, truncated);

        long before = GC.GetAllocatedBytesForCurrentThread();
        ReadHeaders(framed, legacy, truncated);
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        Assert.AreEqual(0, allocated, "reading an entry's frame must not allocate");
    }

    private static void ReadHeaders(byte[] framed, byte[] legacy, byte[] truncated)
    {
        for (int i = 0; i < 1_000; i++)
        {
            SchemaChangeLogEntryCodec.TryReadHeader(framed, out _);
            SchemaChangeLogEntryCodec.TryReadHeader(legacy, out _);
            SchemaChangeLogEntryCodec.TryReadHeader(truncated, out _);
        }
    }

    [Test]
    public void Decode_RejectsBytesThatAreNeitherFramedNorJson()
    {
        CamusDBException? ex = Assert.Throws<CamusDBException>(() => SchemaChangeLogEntryCodec.Decode([0x42, 0x00, 0x00]));

        Assert.NotNull(ex);
        Assert.That(ex!.Message, Does.Contain("0x42"));
    }

    [Test]
    public void Decode_RejectsEmptyBytes()
    {
        Assert.Throws<CamusDBException>(() => SchemaChangeLogEntryCodec.Decode([]));
    }

    [Test]
    public void Decode_RejectsAFramedEntryWhoseBodyIsTruncated()
    {
        byte[] bytes = SchemaChangeLogEntryCodec.Encode(Entry(SchemaOp.CreateTable, EncodePayload(CreateTablePayload())));

        // Keep the header intact and cut the body in half: the frame still says "framed entry", so
        // the failure has to surface from the body parse rather than be mistaken for another format.
        byte[] truncated = bytes.AsSpan(0, bytes.Length / 2).ToArray();

        Assert.Throws<CamusDBException>(() => SchemaChangeLogEntryCodec.Decode(truncated));
    }

    [Test]
    public void Decode_RejectsAFramedEntryTruncatedInsideItsHeader()
    {
        byte[] bytes = SchemaChangeLogEntryCodec.Encode(Entry(SchemaOp.DropTable, []));

        Assert.Throws<CamusDBException>(() => SchemaChangeLogEntryCodec.Decode(bytes.AsSpan(0, 6).ToArray()));
    }

    [Test]
    public void Encode_RejectsADatabaseIdTooLongForTheFrame()
    {
        SchemaChangeLogEntry entry = Entry(SchemaOp.DropTable, []);
        entry.Database = new string('d', 256);

        Assert.Throws<CamusDBException>(() => SchemaChangeLogEntryCodec.Encode(entry));
    }

    [Test]
    public void Encode_CarriesADatabaseIdOfExactlyTheMaximumFrameLength()
    {
        SchemaChangeLogEntry entry = Entry(SchemaOp.DropTable, []);
        entry.Database = new string('d', 255);

        byte[] bytes = SchemaChangeLogEntryCodec.Encode(entry);

        Assert.True(SchemaChangeLogEntryCodec.TryReadHeader(bytes, out SchemaEntryHeader header));
        Assert.AreEqual(255, header.DatabaseId.Length);
        Assert.AreEqual(entry.Database, SchemaChangeLogEntryCodec.Decode(bytes).Database);
    }

    [Test]
    public void Fingerprint_SeparatesTwoDeltasThatClaimTheSameVersion()
    {
        // The pair the digest exists for: same database, same from/to versions, different change.
        byte[] first = SchemaChangeLogEntryCodec.Encode(
            Entry(SchemaOp.CreateTable, EncodePayload(new SchemaCreateTablePayload { TableName = "robots_a" })));
        byte[] second = SchemaChangeLogEntryCodec.Encode(
            Entry(SchemaOp.CreateTable, EncodePayload(new SchemaCreateTablePayload { TableName = "robots_b" })));

        Assert.AreEqual(SchemaChangeLogEntryCodec.Fingerprint(first), SchemaChangeLogEntryCodec.Fingerprint(first));
        Assert.AreNotEqual(SchemaChangeLogEntryCodec.Fingerprint(first), SchemaChangeLogEntryCodec.Fingerprint(second));
    }

    private static void AssertSameEntry(SchemaChangeLogEntry expected, SchemaChangeLogEntry actual)
    {
        Assert.AreEqual(expected.Ts, actual.Ts);
        Assert.AreEqual(expected.Database, actual.Database);
        Assert.AreEqual(expected.FromVersion, actual.FromVersion);
        Assert.AreEqual(expected.ToVersion, actual.ToVersion);
        Assert.AreEqual(expected.Op, actual.Op);
        Assert.AreEqual(expected.Payload, actual.Payload);
    }

    /// <summary>
    /// Re-decodes the payload out of the round-tripped entry and compares it to the object the test
    /// built, field by field, through the JSON the engine itself would write. Comparing the decoded
    /// object rather than the raw bytes is what makes this a test of the payload format instead of
    /// a second copy of the byte-equality assertion above.
    /// </summary>
    private static void AssertPayloadDecodes(SchemaChangeLogEntry entry, object expected)
    {
        object decoded = typeof(SchemaChangeLogEntry)
            .GetMethod(nameof(SchemaChangeLogEntry.GetPayload))!
            .MakeGenericMethod(expected.GetType())
            .Invoke(entry, null)!;

        Assert.AreEqual(
            System.Text.Json.JsonSerializer.Serialize(expected),
            System.Text.Json.JsonSerializer.Serialize(decoded)
        );
    }

    private static byte[] EncodePayload(object payload)
    {
        return (byte[])typeof(SchemaChangeLogEntryCodec)
            .GetMethod(nameof(SchemaChangeLogEntryCodec.EncodePayload), System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!
            .MakeGenericMethod(payload.GetType())
            .Invoke(null, [payload])!;
    }

    private static SchemaChangeLogEntry Entry(SchemaOp op, byte[] payload) => new()
    {
        Ts = new HLCTimestamp(1, 10, 2),
        Database = "db",
        FromVersion = 1,
        ToVersion = 2,
        Op = op,
        Payload = payload
    };

    private static SchemaCreateTablePayload CreateTablePayload() => new()
    {
        TableId = "A0",
        TableName = "robots",
        Columns = [ColumnPayload("id", ColumnType.Id), ColumnPayload("name", ColumnType.String)],
        Comment = "robot inventory",
        Settings = new Dictionary<string, string> { ["ttl_column"] = "created_at" },
        // An index the engine created for a constraint, and the constraint itself: both must survive the
        // frame, or a follower builds the table without its constraint or with an unowned index.
        Indexes =
        [
            new TableIndexSchema("000000000000000000000201", "~fk_robots_name_fkey", ["000000000000000000000101"],
                IndexType.Multi, SchemaElementState.Public, ownerConstraintId: "000000000000000000000301")
        ],
        ForeignKeys =
        [
            new ForeignKeySchema("000000000000000000000301", "robots_name_fkey", ["000000000000000000000101"], "B7",
                ["000000000000000000000401"], "000000000000000000000501", "000000000000000000000201",
                ForeignKeyAction.NoAction, ForeignKeyAction.Restrict, ForeignKeyMatch.Simple, SchemaElementState.WriteOnly)
        ]
    };

    private static SchemaAddForeignKeyPayload AddForeignKeyPayload() => new()
    {
        TableName = "robots",
        TableId = "A0",
        ClaimedIndexId = "000000000000000000000201",
        ForeignKey = new ForeignKeySchema("000000000000000000000301", "robots_name_fkey", ["000000000000000000000101"], "B7",
            ["000000000000000000000401"], "000000000000000000000501", "000000000000000000000201",
            ForeignKeyAction.NoAction, ForeignKeyAction.Restrict, ForeignKeyMatch.Simple, SchemaElementState.WriteOnly)
    };

    private static SchemaColumnPayload ColumnPayload(string name, ColumnType type) => new()
    {
        Id = "000000000000000000000101",
        Name = name,
        Type = type,
        NotNull = type == ColumnType.Id
    };

    private static SchemaAlterColumnPayload AlterColumnPayload() => new()
    {
        TableName = "robots",
        Column = ColumnPayload("name", ColumnType.String)
    };

    private static SchemaIndexPayload IndexPayload() => new()
    {
        TableName = "robots",
        IndexName = "name_idx"
    };

    private static SchemaRenamePayload RenamePayload(SchemaRenameKind kind) => new()
    {
        TableName = "robots",
        Kind = kind,
        ElementName = kind == SchemaRenameKind.Table ? null : "name",
        NewName = "machines"
    };

    private static SchemaViewPayload ViewPayload() => new()
    {
        ViewId = "A1",
        ViewName = "active_robots",
        Definition = new ViewDefinition { Sql = "SELECT * FROM robots" },
        Comment = "only the live ones"
    };
}
