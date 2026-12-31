/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries.Spill;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.Serializer;
using CamusDB.Core.Serializer.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Tests.Storage;

/// <summary>
/// Feeds damaged bytes to the decoders that read a stored length or a stored element count: the
/// <see cref="Serializator"/> readers, the INCLUDE tuple of a covering index entry and the spill row
/// codec. A SQL client cannot write such bytes, but a damaged disk or data directory can hold them.
///
/// Each decoder must refuse them with a classified error (<see cref="CamusDBErrorCodes.SystemSpaceCorrupt"/>
/// for stored data, <see cref="CamusDBErrorCodes.SpillStorageUnavailable"/> for a spill file), must
/// never return a value for them, and must check a count or a length before it allocates for it.
/// </summary>
[TestFixture]
public sealed class TestCorruptStoredValues
{
    /// <summary>
    /// A count that is valid for the runtime, so an unchecked decoder reserves 8 bytes for each element
    /// (256 MiB) before it finds that the data ends.
    /// </summary>
    private const int HugeCount = 0x0200_0000;

    /// <summary>Far above what a refusal needs (an exception and its message), far below <see cref="HugeCount"/>.</summary>
    private const long MaxRefusalBytes = 1 << 20;

    private string dataDir = null!;

    [SetUp]
    public void SetUp()
    {
        dataDir = Path.Combine(Path.GetTempPath(), "camusdb_corrupt_values_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDir);
    }

    [TearDown]
    public void TearDown() => Directory.Delete(dataDir, recursive: true);

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private static readonly ColumnValue SampleId = new(ColumnType.Id, "507f1f77bcf86cd799439011");

    private static readonly ColumnValue SampleUuid = ColumnValue.FromUuidString("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11");

    /// <summary>Scalars of each type that a column can store.</summary>
    private static IEnumerable<ColumnValue> Scalars()
    {
        yield return SampleId;
        yield return SampleUuid;
        yield return new ColumnValue(ColumnType.Integer64, -9_223_000_111L);
        yield return new ColumnValue(ColumnType.String, "héllo");
        yield return new ColumnValue(ColumnType.Float64, -3.5);
        yield return new ColumnValue(ColumnType.Float32, 1.25);
        yield return ColumnValue.FromBool(true);
        yield return new ColumnValue(ColumnType.Date, new DateTime(2026, 1, 2).Ticks);
        yield return new ColumnValue(ColumnType.DateTime, new DateTime(2026, 1, 2, 3, 4, 5).Ticks);
        yield return new ColumnValue(new byte[] { 1, 2, 3 });
        yield return ColumnValue.FromNumericString("12.50");
        yield return ColumnValue.FromJsonText("{\"a\": [1, null, \"x\"]}");
    }

    /// <summary>The scalars, and an array with a NULL element for each type that an array column can hold.</summary>
    private static IEnumerable<ColumnValue> StoredValues()
    {
        foreach (ColumnValue scalar in Scalars())
        {
            yield return scalar;

            if (CompiledRowCodec.IsStorableArrayElementType(scalar.Type))
                yield return ColumnValue.FromArray(scalar.Type, [scalar, ColumnValue.Null, scalar]);
        }
    }

    private static void AssertSame(ColumnValue expected, ColumnValue actual)
    {
        Assert.AreEqual(expected.Type, actual.Type);
        Assert.AreEqual(0, expected.CompareTo(actual), $"{expected} came back as {actual}");
    }

    /// <summary>
    /// Runs <paramref name="decode"/>, which must fail with <typeparamref name="TException"/>, and checks
    /// that the failure allocated only a small amount.
    /// </summary>
    private static TException AssertRefused<TException>(Action decode, string what) where TException : Exception
    {
        Exception? thrown = null;
        long before = GC.GetAllocatedBytesForCurrentThread();
        try
        {
            decode();
        }
        catch (Exception ex)
        {
            thrown = ex;
        }
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        Assert.IsNotNull(thrown, $"{what}: the damaged bytes decoded to a value");
        Assert.IsInstanceOf<TException>(thrown, $"{what}: {thrown}");
        Assert.Less(allocated, MaxRefusalBytes, $"{what}: the decoder allocated before it checked the stored size");
        return (TException)thrown!;
    }

    private static void AssertCorrupt(Action decode, string what) =>
        Assert.AreEqual(CamusDBErrorCodes.SystemSpaceCorrupt, AssertRefused<CamusDBException>(decode, what).Code, what);

    private static byte[] WithInt32(byte[] bytes, int offset, int value)
    {
        byte[] copy = (byte[])bytes.Clone();
        BinaryPrimitives.WriteInt32LittleEndian(copy.AsSpan(offset), value);
        return copy;
    }

    // ─── Serializator ─────────────────────────────────────────────────────────

    private delegate void Reader(ReadOnlySpan<byte> buffer, ref int pointer);

    private static readonly (string Name, int Size, Reader Read)[] FixedWidthReaders =
    [
        ("ReadType", 1, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadType(b, ref p)),
        ("ReadInt8", 1, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadInt8(b, ref p)),
        ("ReadBoolAhead", 1, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadBoolAhead(b, ref p)),
        ("ReadInt16", 2, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadInt16(b, ref p)),
        ("ReadInt32", 4, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadInt32(b, ref p)),
        ("ReadUInt32", 4, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadUInt32(b, ref p)),
        ("ReadFloat", 4, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadFloat(b, ref p)),
        ("ReadInt64", 8, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadInt64(b, ref p)),
        ("ReadDouble", 8, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadDouble(b, ref p)),
        ("ReadObjectId", 12, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadObjectId(b, ref p)),
        ("ReadUuid", 16, static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadUuid(b, ref p)),
    ];

    private static readonly (string Name, Reader Read)[] LengthPrefixedReaders =
    [
        ("ReadString", static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadString(b, ref p)),
        ("ReadBytesPayload", static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadBytesPayload(b, ref p)),
        ("SkipLengthPrefixedPayload", Serializator.SkipLengthPrefixedPayload),
    ];

    private static Action Run(Reader reader, byte[] buffer, int start = 0) => () =>
    {
        int pointer = start;
        reader(buffer, ref pointer);
    };

    [Test]
    public void FixedWidthReader_ReadsExactlyItsWidth_AndRefusesFewerBytes()
    {
        const int start = 3;

        foreach ((string name, int size, Reader read) in FixedWidthReaders)
        {
            int pointer = start;
            read(new byte[start + size], ref pointer);
            Assert.AreEqual(start + size, pointer, name);

            for (int available = 0; available < size; available++)
                AssertCorrupt(Run(read, new byte[start + available], start), $"{name} with {available} of {size} bytes");
        }
    }

    [Test]
    public void BytesPayload_RoundTrips([Values(0, 1, 7, 300)] int length)
    {
        byte[] value = Enumerable.Range(0, length).Select(i => (byte)i).ToArray();
        byte[] buffer = new byte[4 + length];
        int pointer = 0;
        Serializator.WriteBytesPayload(buffer, value, ref pointer);

        pointer = 0;
        CollectionAssert.AreEqual(value, Serializator.ReadBytesPayload(buffer, ref pointer));
        Assert.AreEqual(buffer.Length, pointer);
    }

    [Test]
    public void LengthPrefixedReader_RefusesALengthThatTheBufferCannotHold(
        [Values(-1, int.MinValue, 10, HugeCount, int.MaxValue - 1, int.MaxValue)] int storedLength)
    {
        byte[] buffer = WithInt32(new byte[4 + 8], 0, storedLength);

        foreach ((string name, Reader read) in LengthPrefixedReaders)
            AssertCorrupt(Run(read, buffer), $"{name} with the length {storedLength}");

        AssertCorrupt(() =>
        {
            int pointer = 4;
            Serializator.ReadByteArray(buffer, storedLength, ref pointer);
        }, $"ReadByteArray with the length {storedLength}");
    }

    [Test]
    public void LengthPrefixedReader_RefusesATruncatedLength([Values(0, 1, 2, 3)] int available)
    {
        foreach ((string name, Reader read) in LengthPrefixedReaders)
            AssertCorrupt(Run(read, new byte[available]), $"{name} with {available} of 4 length bytes");
    }

    [Test]
    public void ReadString_RefusesAnOddByteLength([Values(1, 3, 7)] int storedLength)
    {
        // The bytes are present, so only the UTF-16 rule can refuse them. A decode would put U+FFFD at the end.
        byte[] buffer = WithInt32(new byte[4 + 8], 0, storedLength);
        AssertCorrupt(Run(static (ReadOnlySpan<byte> b, ref int p) => Serializator.ReadString(b, ref p), buffer), $"length {storedLength}");
    }

    // ─── INCLUDE tuple ────────────────────────────────────────────────────────

    private static readonly int[] ProjectFirst = [0];

    private static readonly int[] SkipFirst = [-1];

    private static byte[] EncodeTuple(params ColumnValue[] values)
    {
        string[] columns = values.Select((_, i) => "c" + i).ToArray();
        return IndexIncludeValueCodec.EncodeTuple(columns, columns.Zip(values).ToDictionary(p => p.First, p => p.Second));
    }

    private static void AssertTupleCorrupt(ColumnType type, byte[] tuple, string what)
    {
        AssertCorrupt(() => IndexIncludeValueCodec.DecodeTuple([type], tuple), $"decode {what}");
        AssertCorrupt(() => IndexIncludeValueCodec.DecodeTupleInto([type], ProjectFirst, new ColumnValue[1], tuple), $"project {what}");
        AssertCorrupt(() => IndexIncludeValueCodec.DecodeTupleInto([type], SkipFirst, [], tuple), $"skip {what}");
    }

    [TestCaseSource(nameof(StoredValues))]
    public void IncludeTuple_RoundTrips_AndRefusesEveryTruncation(ColumnValue value)
    {
        byte[] tuple = EncodeTuple(value);
        AssertSame(value, IndexIncludeValueCodec.DecodeTuple([value.Type], tuple).Values[0]);

        // Zero bytes are not a truncation: an entry older than the INCLUDE column has no bytes for it.
        for (int length = 1; length < tuple.Length; length++)
            AssertTupleCorrupt(value.Type, tuple[..length], $"{value.Type} cut to {length} of {tuple.Length} bytes");
    }

    [Test]
    public void IncludeTuple_RefusesAnArrayCountThatTheTupleCannotHold(
        [Values(-1, int.MinValue, 4, HugeCount, int.MaxValue)] int storedCount)
    {
        // Three elements of one byte each, so a count of 4 is the first one past the end.
        ColumnValue array = ColumnValue.FromArray(ColumnType.Bool, [ColumnValue.FromBool(true), ColumnValue.Null, ColumnValue.FromBool(false)]);
        byte[] tuple = EncodeTuple(array);
        Assert.AreEqual(3, BinaryPrimitives.ReadInt32LittleEndian(tuple.AsSpan(1)), "the count follows the type marker");

        AssertTupleCorrupt(ColumnType.Array, WithInt32(tuple, 1, storedCount), $"array with the count {storedCount}");
    }

    [Test]
    public void IncludeTuple_RefusesAStringOfAnOddByteLength()
    {
        byte[] scalar = WithInt32(EncodeTuple(new ColumnValue(ColumnType.String, "abc")), 1, 5);
        AssertCorrupt(() => IndexIncludeValueCodec.DecodeTuple([ColumnType.String], scalar), "string column");

        // Marker, count, element type and element marker come before the length of the first element.
        byte[] array = WithInt32(EncodeTuple(ColumnValue.FromArray(ColumnType.String, [new ColumnValue(ColumnType.String, "abc")])), 7, 5);
        AssertCorrupt(() => IndexIncludeValueCodec.DecodeTuple([ColumnType.Array], array), "string element");
    }

    /// <summary>
    /// A skipped column that is cut short must be refused. If the skip moves past the end of the tuple,
    /// the next column looks like one that the entry never had, and a query reads NULL for it.
    /// </summary>
    [TestCaseSource(nameof(StoredValues))]
    public void IncludeTuple_ATruncatedSkippedColumn_DoesNotTurnTheNextColumnIntoNull(ColumnValue value)
    {
        ColumnType[] types = [value.Type, ColumnType.Integer64];
        int[] projectSecond = [-1, 0];
        int skippedLength = EncodeTuple(value).Length;
        byte[] tuple = EncodeTuple(value, new ColumnValue(ColumnType.Integer64, 7));

        ColumnValue[] output = new ColumnValue[1];
        IndexIncludeValueCodec.DecodeTupleInto(types, projectSecond, output, tuple);
        Assert.AreEqual(7, output[0].LongValue);

        for (int length = 1; length < skippedLength; length++)
        {
            byte[] cut = tuple[..length];
            AssertCorrupt(() => IndexIncludeValueCodec.DecodeTupleInto(types, projectSecond, new ColumnValue[1], cut),
                $"{value.Type} cut to {length} of {skippedLength} bytes");
        }
    }

    // ─── Spill codec ──────────────────────────────────────────────────────────

    /// <summary>The row id of a spill payload, before the column count or the first value.</summary>
    private const int SpillRowIdBytes = 12;

    /// <summary>Row id, column count, name length and the one-byte name "c", before the tag of the first value.</summary>
    private const int SpillFirstTag = SpillRowIdBytes + 4 + 4 + 1;

    private static readonly RowLayout SpillLayout = new(["c"]);

    private static byte[] NamedPayload(ColumnValue value) =>
        SpillRowCodec.Encode(new QueryResultRow(ObjectIdValue.Empty, new Dictionary<string, ColumnValue> { ["c"] = value }))[4..];

    private static byte[] ValueOnlyPayload(ColumnValue value)
    {
        using MemoryStream stream = new();
        SpillRowCodec.EncodeValueOnlyToStream(stream, new QueryRow(ObjectIdValue.Empty, SpillLayout, [value]));
        return stream.ToArray()[4..];
    }

    /// <summary>
    /// Checks the codec, which refuses with <see cref="InvalidDataException"/>, and the reader over a
    /// spill file, which turns that refusal into the classified error of a query.
    /// </summary>
    private async Task AssertSpillCorrupt(byte[] payload, RowLayout? layout, string what)
    {
        AssertRefused<InvalidDataException>(() =>
        {
            if (layout is null)
                SpillRowCodec.DecodePayload(payload);
            else
                SpillRowCodec.DecodeValueOnlyPayload(payload, layout);
        }, what);

        string path = Path.Combine(dataDir, Guid.NewGuid().ToString("N") + ".spill");
        await File.WriteAllBytesAsync(path, [.. BitConverter.GetBytes(payload.Length), .. payload]);

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(
            async () => await SpillRunReader.OpenAsync(path, CamusDBOptions.Default.SpillMaxFrameBytes, layout), what);
        Assert.AreEqual(CamusDBErrorCodes.SpillStorageUnavailable, refused!.Code, what);
    }

    [TestCaseSource(nameof(StoredValues))]
    public async Task SpillRow_RoundTrips_AndRefusesEveryTruncation(ColumnValue value)
    {
        byte[] named = NamedPayload(value);
        AssertSame(value, SpillRowCodec.DecodePayload(named).Row["c"]);
        for (int length = 0; length < named.Length; length++)
            await AssertSpillCorrupt(named[..length], null, $"named {value.Type} cut to {length} of {named.Length} bytes");

        byte[] valueOnly = ValueOnlyPayload(value);
        AssertSame(value, SpillRowCodec.DecodeValueOnlyPayload(valueOnly, SpillLayout).Values[0]);
        for (int length = 0; length < valueOnly.Length; length++)
            await AssertSpillCorrupt(valueOnly[..length], SpillLayout, $"value-only {value.Type} cut to {length} of {valueOnly.Length} bytes");
    }

    [Test]
    public async Task SpillRow_RefusesACountOrALengthThatTheRecordCannotHold(
        [Values(-1, int.MinValue, 100, HugeCount, int.MaxValue)] int stored)
    {
        await AssertSpillCorrupt(WithInt32(NamedPayload(ColumnValue.Null), SpillRowIdBytes, stored), null, $"column count {stored}");
        await AssertSpillCorrupt(WithInt32(NamedPayload(ColumnValue.Null), SpillRowIdBytes + 4, stored), null, $"name length {stored}");

        ColumnValue array = ColumnValue.FromArray(ColumnType.Bool, [ColumnValue.FromBool(true), ColumnValue.Null]);
        await AssertSpillCorrupt(WithInt32(NamedPayload(array), SpillFirstTag + 2, stored), null, $"array count {stored}");
        await AssertSpillCorrupt(WithInt32(ValueOnlyPayload(array), SpillRowIdBytes + 2, stored), SpillLayout, $"value-only array count {stored}");

        foreach (ColumnValue value in Scalars().Where(v => v.Type is ColumnType.Id or ColumnType.String or ColumnType.Bytes or ColumnType.Jsonb))
            await AssertSpillCorrupt(WithInt32(NamedPayload(value), SpillFirstTag + 1, stored), null, $"{value.Type} length {stored}");
    }

    [Test]
    public void SpillFrame_RefusesALengthThatTheBufferCannotHold([Values(-1, int.MinValue, 100, int.MaxValue)] int stored)
    {
        byte[] frame = WithInt32(SpillRowCodec.Encode(new QueryResultRow(ObjectIdValue.Empty, new Dictionary<string, ColumnValue>())), 0, stored);

        AssertRefused<InvalidDataException>(() =>
        {
            int offset = 0;
            SpillRowCodec.Decode(frame, ref offset);
        }, $"frame length {stored}");
    }
}
