
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models.Jsonb;
using System.Buffers.Binary;
using System.Globalization;
using System.Text.Json.Serialization;

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// Represents a value that can be stored or compared with a column's value.
///
/// Backing storage for new types:
///   Float32   — stored in FloatValue (double). The value is narrowed to float on use; precision
///               round-trips through float→double→float are exact because we only store float-range
///               values and double has strictly more mantissa bits.
///   Date      — stored in LongValue as UTC DateTime.Ticks truncated to midnight (whole days).
///   DateTime  — stored in LongValue as UTC DateTime.Ticks.
///   Bytes     — stored in BytesValue (byte[]).
///   Array     — stored in ArrayValues (IReadOnlyList<ColumnValue>) + ArrayElementType (ColumnType).
///               An empty array still carries its element type. Elements must all be ArrayElementType
///               or Null.
///   Uuid      — the 128-bit value split into two big-endian halves: the high 64 bits (RFC 4122
///               bytes 0..7) in UuidHigh and the low 64 bits (bytes 8..15) reusing LongValue. This
///               keeps a Uuid allocation-free (no byte[]/string) and makes ordering a plain unsigned
///               compare of (UuidHigh, LongValue), which equals big-endian byte order — the same
///               order as the canonical string. Never order Uuids with System.Guid.CompareTo /
///               SqlGuid; those use a mixed-endian field comparison that does not match this.
///   Numeric   — an Int128 equal to the value times 10⁹ (fixed scale 9), split like Uuid: the high
///               64 bits in UuidHigh and the low 64 bits in LongValue. Unlike Uuid the Int128 is
///               signed, so ordering is a signed compare of <see cref="NumericUnscaled"/>. The fixed
///               scale gives every value one bit pattern, so equality is bit equality. See
///               <see cref="NumericMath"/>.
///   Jsonb     — the jsonb cell in BytesValue: a format-version byte, then one canonical CBOR item
///               (<see cref="JsonbEncoder"/>). Operators read the bytes in place
///               (<see cref="JsonbDocument"/>); no tree is built. Equal bytes are equal documents, but
///               two documents can be equal with different bytes when only a number's scale differs
///               (1.0 and 1), so equality goes through <see cref="JsonbDocument.Compare"/>.
///   Interval  — the months in the high 32 bits of UuidHigh, the days in its low 32 bits, and the
///               microseconds in LongValue (<see cref="IntervalParts"/>). Order and equality use
///               <see cref="IntervalMath.ComparisonKey"/>, where a month is 30 days, so two values
///               with different parts can be equal ('1 month' and '30 days').
/// </summary>
public sealed class ColumnValue : IComparable<ColumnValue>
{
    public static readonly ColumnValue Null = new(ColumnType.Null, false);
    public static readonly ColumnValue True = new(ColumnType.Bool, true);
    public static readonly ColumnValue False = new(ColumnType.Bool, false);

    public static ColumnValue FromBool(bool value) => value ? True : False;

    public ColumnType Type { get; }

    public long LongValue { get; }

    /// <summary>
    /// High 64 bits (big-endian RFC 4122 bytes 0..7) of a <see cref="ColumnType.Uuid"/> value, or the
    /// high 64 bits of the Int128 of a <see cref="ColumnType.Numeric"/> value; the low 64 bits live in
    /// <see cref="LongValue"/>. Zero for all other types.
    /// </summary>
    public long UuidHigh { get; }

    public double FloatValue { get; }

    public bool BoolValue { get; }

    public string? StrValue { get; }

    public byte[]? BytesValue { get; }

    public IReadOnlyList<ColumnValue>? ArrayValues { get; }

    public ColumnType ArrayElementType { get; }

    /// <summary>
    /// ISO-8601 string representation for Date ("yyyy-MM-dd") and DateTime ("o" round-trip format).
    /// Null for all other types. Included in JSON responses; ignored during deserialization. This is
    /// also the SQL text form of the two types (<c>CAST(d AS string)</c>), so it uses the invariant
    /// culture: under a culture with another calendar, "yyyy" would print a different year.
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? IsoValue => Type switch
    {
        ColumnType.Date     => new DateTime(LongValue, DateTimeKind.Utc).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
        ColumnType.DateTime => new DateTime(LongValue, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture),
        _ => null,
    };

    /// <summary>
    /// Canonical lowercase hyphenated string form of a <see cref="ColumnType.Uuid"/> value
    /// (e.g. <c>"550e8400-e29b-41d4-a716-446655440000"</c>); null for all other types. Written into
    /// JSON responses for readability; ignored during deserialization (the raw halves round-trip).
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? UuidValue => Type == ColumnType.Uuid ? ToGuid().ToString("D") : null;

    /// <summary>
    /// Canonical text of a <see cref="ColumnType.Numeric"/> value (e.g. <c>"1.1"</c>, never an
    /// exponent, no trailing fractional zeros); null for all other types. Written into JSON responses;
    /// ignored during deserialization (the raw halves round-trip).
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? NumericValue => Type == ColumnType.Numeric ? NumericMath.Format(NumericUnscaled) : null;

    /// <summary>
    /// The Int128 of a <see cref="ColumnType.Numeric"/> value: the value times 10⁹. Meaningless for
    /// all other types.
    /// </summary>
    /// <summary>
    /// The PostgreSQL text of a <see cref="ColumnType.Jsonb"/> value (<c>{"a": 1}</c>); null for all
    /// other types. Written into JSON responses; ignored during deserialization (the cell bytes
    /// round-trip).
    /// </summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? JsonValue => Type == ColumnType.Jsonb ? JsonbText.ToText(JsonbDocument.Item(BytesValue)) : null;

    /// <summary>
    /// The months, days and microseconds of a <see cref="ColumnType.Interval"/> value. Meaningless for
    /// all other types.
    /// </summary>
    [JsonIgnore]
    public IntervalParts IntervalParts => new((int)(UuidHigh >> 32), (int)UuidHigh, LongValue);

    [JsonIgnore]
    public Int128 NumericUnscaled => ((Int128)UuidHigh << 64) | (Int128)(ulong)LongValue;

    // -------------------------------------------------------------------------
    // JsonConstructor — must round-trip all backing fields for schema DefaultValue
    // -------------------------------------------------------------------------

    [JsonConstructor]
    public ColumnValue(
        ColumnType type,
        string? strValue,
        long longValue,
        double floatValue,
        bool boolValue,
        byte[]? bytesValue,
        IReadOnlyList<ColumnValue>? arrayValues,
        ColumnType arrayElementType,
        long uuidHigh = 0)
    {
        Type = type;

        if (type is ColumnType.String or ColumnType.Id)
        {
            if (strValue is null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Only type ColumnType.String to string value (null)");
            StrValue = strValue;
        }

        if (type == ColumnType.Uuid)
        {
            // Prefer a supplied string form (ergonomic HTTP parameters); otherwise the raw big-endian
            // halves round-trip a persisted schema default value.
            if (!string.IsNullOrEmpty(strValue))
            {
                (UuidHigh, LongValue) = ParseUuid(strValue);
            }
            else
            {
                UuidHigh = uuidHigh;
                LongValue = longValue;
            }
        }

        if (type == ColumnType.Numeric)
        {
            // A supplied string form (ergonomic HTTP parameters) is parsed, and an empty one is
            // refused like any other text that is not a number; only an absent string falls back to
            // the raw halves, which round-trip a persisted schema default value. This constructor
            // is reachable from HTTP request bodies, so the halves are range-checked too: a client
            // must not be able to store a value the type cannot hold.
            Int128 unscaled = strValue is not null
                ? ParseNumeric(strValue)
                : EnsureNumericInRange(((Int128)uuidHigh << 64) | (Int128)(ulong)longValue);

            UuidHigh = (long)(unscaled >> 64);
            LongValue = (long)(ulong)(unscaled & ulong.MaxValue);
        }

        if (type == ColumnType.Integer64)
            LongValue = longValue;

        if (type is ColumnType.Float64 or ColumnType.Float32)
            FloatValue = floatValue;

        if (type == ColumnType.Bool)
            BoolValue = boolValue;

        if (type is ColumnType.Date or ColumnType.DateTime)
            LongValue = longValue;

        if (type == ColumnType.Bytes)
            BytesValue = bytesValue;

        if (type == ColumnType.Jsonb)
        {
            // Text (an HTTP parameter) is parsed. Otherwise the cell bytes round-trip a persisted
            // schema default value, or come from a client that sent the binary form. This
            // constructor is reachable from HTTP request bodies, so the bytes get the full canonical
            // check: the readers trust sorted keys and the nesting limit, and a cell that breaks
            // them reads back wrong or can overflow the stack.
            BytesValue = strValue is not null
                ? JsonbEncoder.FromText(strValue)
                : JsonbValidator.ValidateCell(bytesValue, CamusDBErrorCodes.InvalidJsonText);
        }

        if (type == ColumnType.Array)
        {
            ArrayValues = arrayValues ?? [];
            ArrayElementType = arrayElementType;
        }

        if (type == ColumnType.Interval)
        {
            // Text (an HTTP parameter) is parsed; otherwise the packed halves round-trip.
            IntervalParts parts = strValue is not null
                ? IntervalMath.Parse(strValue)
                : new IntervalParts((int)(uuidHigh >> 32), (int)uuidHigh, longValue);

            UuidHigh = PackIntervalHigh(parts);
            LongValue = parts.Micros;
        }
    }

    private ColumnValue(IntervalParts interval)
    {
        Type = ColumnType.Interval;
        UuidHigh = PackIntervalHigh(interval);
        LongValue = interval.Micros;
    }

    /// <summary>Builds a <see cref="ColumnType.Interval"/> value.</summary>
    public static ColumnValue FromInterval(IntervalParts interval) => new(interval);

    /// <summary>
    /// Builds a <see cref="ColumnType.Interval"/> value from its packed halves: <see cref="UuidHigh"/>
    /// (months in the high 32 bits, days in the low 32 bits) and <see cref="LongValue"/> (microseconds).
    /// The codecs that copy the two 64-bit fields use it.
    /// </summary>
    public static ColumnValue FromIntervalHalves(long high, long low) =>
        new(new IntervalParts((int)(high >> 32), (int)high, low));

    private static long PackIntervalHigh(IntervalParts interval) =>
        ((long)interval.Months << 32) | (uint)interval.Days;

    // -------------------------------------------------------------------------
    // Typed constructors
    // -------------------------------------------------------------------------

    public ColumnValue(ColumnType type, bool value)
    {
        if (type != ColumnType.Bool && type != ColumnType.Null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Only type ColumnType.Bool to bool value");

        Type = type;
        BoolValue = value;
    }

    public ColumnValue(ColumnType type, long value)
    {
        if (type != ColumnType.Integer64 && type != ColumnType.Null &&
            type != ColumnType.Date && type != ColumnType.DateTime)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Only type ColumnType.Integer64/Date/DateTime to long value");

        Type = type;
        LongValue = value;
    }

    public ColumnValue(ColumnType type, double value)
    {
        if (type != ColumnType.Float64 && type != ColumnType.Float32 && type != ColumnType.Null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Only type ColumnType.Float64/Float32 to double value");

        Type = type;
        FloatValue = value;
    }

    public ColumnValue(ColumnType type, string? value)
    {
        if (type != ColumnType.String && type != ColumnType.Id && type != ColumnType.Null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Only type ColumnType.String to string value");

        if (type != ColumnType.Null && value is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Only type ColumnType.String to string value (null)");

        Type = type;
        StrValue = value;
    }

    /// <summary>Constructor for Bytes values.</summary>
    public ColumnValue(byte[] value)
    {
        Type = ColumnType.Bytes;
        BytesValue = value;
    }

    private ColumnValue(byte[] jsonbCell, ColumnType type)
    {
        Type = type;
        BytesValue = jsonbCell;
    }

    /// <summary>
    /// A <see cref="ColumnType.Jsonb"/> value over cell bytes that a jsonb encoder wrote: a stored
    /// cell, a slice wrapped by <see cref="JsonbEncoder.ToCell(ReadOnlySpan{byte})"/>, or a builder
    /// result. The bytes are not copied and must not change afterwards. Only the format version is
    /// checked, so this is for trusted bytes only. Bytes from a client or a peer go through
    /// <see cref="JsonbValidator.ValidateCell"/> first.
    /// </summary>
    public static ColumnValue FromJsonbCell(byte[] cell) => new(CheckJsonbCell(cell), ColumnType.Jsonb);

    /// <summary>
    /// Parses JSON text into a <see cref="ColumnType.Jsonb"/> value. Throws
    /// <see cref="CamusDBErrorCodes.InvalidJsonText"/> for text that is not a document the type can
    /// store and <see cref="CamusDBErrorCodes.JsonNestingTooDeep"/> past the nesting limit.
    /// </summary>
    public static ColumnValue FromJsonText(string text) => new(JsonbEncoder.FromText(text), ColumnType.Jsonb);

    private static byte[] CheckJsonbCell(byte[]? cell)
    {
        // Item() throws JsonbValueCorrupt for an empty cell or an unknown format version.
        JsonbDocument.Item(cell);
        return cell!;
    }

    /// <summary>
    /// Constructor for the two 128-bit types from their 64-bit halves: a Uuid (big-endian halves) or a
    /// Numeric (high and low halves of the signed Int128). A Numeric outside the type's range throws
    /// <see cref="CamusDBErrorCodes.NumericValueOutOfRange"/>, so no construction path can produce a
    /// value that breaks the range invariant <see cref="NumericMath"/> relies on.
    /// </summary>
    public ColumnValue(ColumnType type, long uuidHigh, long uuidLow)
    {
        if (type != ColumnType.Uuid && type != ColumnType.Numeric && type != ColumnType.Null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Only type ColumnType.Uuid or ColumnType.Numeric to 128-bit halves");

        if (type == ColumnType.Numeric)
            EnsureNumericInRange(((Int128)uuidHigh << 64) | (Int128)(ulong)uuidLow);

        Type = type;
        UuidHigh = uuidHigh;
        LongValue = uuidLow;
    }

    /// <summary>
    /// Builds a <see cref="ColumnType.Numeric"/> value from its Int128 (the value times 10⁹). Throws
    /// <see cref="CamusDBErrorCodes.NumericValueOutOfRange"/> for a value outside the type's range.
    /// </summary>
    public static ColumnValue FromNumeric(Int128 unscaled) =>
        new(ColumnType.Numeric, (long)(unscaled >> 64), (long)(ulong)(unscaled & ulong.MaxValue));

    /// <summary>
    /// Builds a <see cref="ColumnType.Numeric"/> value from decimal text. More than nine fractional
    /// digits round half away from zero. Throws <c>InvalidInput</c> for text that is not a number and
    /// <c>NumericValueOutOfRange</c> for a number outside the range.
    /// </summary>
    public static ColumnValue FromNumericString(string value) => FromNumeric(ParseNumeric(value));

    private static Int128 EnsureNumericInRange(Int128 unscaled) =>
        NumericMath.IsInRange(unscaled)
            ? unscaled
            : throw new CamusDBException(CamusDBErrorCodes.NumericValueOutOfRange,
                "NUMERIC value out of range: the range is ±99999999999999999999999999999.999999999");

    private static Int128 ParseNumeric(string value) => NumericMath.TryParse(value, out Int128 unscaled) switch
    {
        NumericConversionStatus.Ok => unscaled,
        NumericConversionStatus.Overflow => throw new CamusDBException(
            CamusDBErrorCodes.NumericValueOutOfRange, $"NUMERIC value out of range: {value}"),
        _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Invalid NUMERIC value: {value}"),
    };

    /// <summary>Builds a <see cref="ColumnType.Uuid"/> value from a <see cref="System.Guid"/>.</summary>
    public static ColumnValue FromUuid(Guid value)
    {
        (long high, long low) = GuidToHalves(value);
        return new ColumnValue(ColumnType.Uuid, high, low);
    }

    /// <summary>
    /// Builds a <see cref="ColumnType.Uuid"/> value from its canonical hyphenated or 32-hex string
    /// form (case-insensitive). Throws <c>InvalidInput</c> for anything else.
    /// </summary>
    public static ColumnValue FromUuidString(string value)
    {
        (long high, long low) = ParseUuid(value);
        return new ColumnValue(ColumnType.Uuid, high, low);
    }

    /// <summary>Reconstructs the <see cref="System.Guid"/> from the stored big-endian halves.</summary>
    public Guid ToGuid()
    {
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteUInt64BigEndian(bytes[..8], (ulong)UuidHigh);
        BinaryPrimitives.WriteUInt64BigEndian(bytes[8..], (ulong)LongValue);
        return new Guid(bytes, bigEndian: true);
    }

    private static (long High, long Low) ParseUuid(string value)
    {
        if (!Guid.TryParse(value, out Guid parsed))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Invalid UUID value: {value}");

        return GuidToHalves(parsed);
    }

    private static (long High, long Low) GuidToHalves(Guid value)
    {
        Span<byte> bytes = stackalloc byte[16];
        value.TryWriteBytes(bytes, bigEndian: true, out _);
        long high = (long)BinaryPrimitives.ReadUInt64BigEndian(bytes[..8]);
        long low = (long)BinaryPrimitives.ReadUInt64BigEndian(bytes[8..]);
        return (high, low);
    }

    /// <summary>Factory for Array values. All elements must match elementType or be Null.</summary>
    public static ColumnValue FromArray(ColumnType elementType, IReadOnlyList<ColumnValue> elements)
    {
        // An array of documents is a document (a jsonb array), not an array column.
        if (elementType == ColumnType.Jsonb)
            throw new CamusDBException(CamusDBErrorCodes.FeatureNotSupported,
                "arrays of jsonb are not supported; use a jsonb array instead");

        // An interval is an expression value only; an array of them would need its own codecs.
        if (elementType == ColumnType.Interval)
            throw new CamusDBException(CamusDBErrorCodes.FeatureNotSupported, "arrays of interval are not supported");

        RequireElementType(elementType, elements);

        return new ColumnValue(ColumnType.Array, null, 0, 0, false, null, elements, elementType);
    }

    /// <summary>
    /// Refuses an array with an element that is not NULL and does not have the type
    /// <paramref name="elementType"/>. The JSON constructor does not make this check, because it also reads
    /// the column defaults of the stored schema, where an exception would keep the table from opening. A
    /// caller that reads the JSON of a client must call this method.
    /// </summary>
    internal static void RequireElementType(ColumnType elementType, IReadOnlyList<ColumnValue> elements)
    {
        for (int i = 0; i < elements.Count; i++)
        {
            ColumnValue el = elements[i];
            if (el.Type != ColumnType.Null && el.Type != elementType)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Array element at index {i} has type {el.Type} but array element type is {elementType}");
        }
    }

    // -------------------------------------------------------------------------
    // CompareTo
    // -------------------------------------------------------------------------

    public int CompareTo(ColumnValue? other)
    {
        if (other is null)
            throw new ArgumentException("Object is not a ColumnValue");

        // NULL == NULL must compare equal: returning non-zero for the symmetric case makes the
        // comparator inconsistent (a < b AND b < a), which List.Sort can detect and throw on
        // when a sorted column contains multiple NULLs.
        if (Type == ColumnType.Null && other.Type == ColumnType.Null)
            return 0;

        if (other.Type == ColumnType.Null)
            return 1;

        if (Type == ColumnType.Null)
            return -1;

        if (Type != other.Type)
            throw new ArgumentException($"Comparing incompatible ColumnValue: {Type} and {other.Type}");

        switch (Type)
        {
            // Same consistency requirement for the null-string sub-case.
            case ColumnType.String or ColumnType.Id when StrValue is null && other.StrValue is null:
                return 0;

            case ColumnType.String or ColumnType.Id when StrValue is null:
                return -1;

            case ColumnType.String or ColumnType.Id when other.StrValue is null:
                return 1;

            case ColumnType.String or ColumnType.Id:
                return string.Compare(StrValue!, other.StrValue, StringComparison.Ordinal);

            case ColumnType.Integer64:
                return LongValue.CompareTo(other.LongValue);

            // NaN = NaN and sorts above +infinity, and -0 = 0 (the PostgreSQL order, see FloatMath).
            case ColumnType.Float64:
                return FloatMath.Compare(FloatValue, other.FloatValue);

            case ColumnType.Bool:
                return BoolValue.CompareTo(other.BoolValue);

            case ColumnType.Float32:
                // Compare as float (single precision) to be consistent with stored precision.
                return FloatMath.Compare((float)FloatValue, (float)other.FloatValue);

            case ColumnType.Date:
            case ColumnType.DateTime:
                return LongValue.CompareTo(other.LongValue);

            case ColumnType.Bytes:
            {
                ReadOnlySpan<byte> a = BytesValue ?? [];
                ReadOnlySpan<byte> b = other.BytesValue ?? [];
                return a.SequenceCompareTo(b);
            }

            case ColumnType.Jsonb:
                return JsonbDocument.Compare(JsonbDocument.Item(BytesValue), JsonbDocument.Item(other.BytesValue));

            case ColumnType.Uuid:
            {
                // Unsigned compare of the big-endian halves == big-endian byte order == canonical
                // string order. Signed comparison would mis-order values with the high bit set.
                int high = ((ulong)UuidHigh).CompareTo((ulong)other.UuidHigh);
                return high != 0 ? high : ((ulong)LongValue).CompareTo((ulong)other.LongValue);
            }

            case ColumnType.Numeric:
                return NumericUnscaled.CompareTo(other.NumericUnscaled);

            case ColumnType.Interval:
                return IntervalMath.Compare(IntervalParts, other.IntervalParts);

            case ColumnType.Array:
            {
                IReadOnlyList<ColumnValue> a = ArrayValues ?? [];
                IReadOnlyList<ColumnValue> b = other.ArrayValues ?? [];
                int minLen = Math.Min(a.Count, b.Count);
                for (int i = 0; i < minLen; i++)
                {
                    // Both Null at the same position are equal (CompareTo's top-level
                    // null guard returns 1 when other is Null, which would be wrong here).
                    if (a[i].Type == ColumnType.Null && b[i].Type == ColumnType.Null)
                        continue;
                    int c = a[i].CompareTo(b[i]);
                    if (c != 0) return c;
                }
                return a.Count.CompareTo(b.Count);
            }

            default:
                throw new Exception("Unknown value: " + Type);
        }
    }

    // -------------------------------------------------------------------------
    // ToString — diagnostics only; never dumps raw bytes
    // -------------------------------------------------------------------------

    public override string ToString()
    {
        return Type switch
        {
            ColumnType.Integer64 => $"ColumnValue({Type}:{LongValue})",
            ColumnType.Float64   => $"ColumnValue({Type}:{FloatValue})",
            ColumnType.Float32   => $"ColumnValue({Type}:{(float)FloatValue})",
            ColumnType.Bool      => $"ColumnValue({Type}:{BoolValue})",
            ColumnType.String    => $"ColumnValue({Type}:{StrValue})",
            ColumnType.Id        => $"ColumnValue({Type}:{StrValue})",
            ColumnType.Date      => $"ColumnValue({Type}:{new DateTime(LongValue, DateTimeKind.Utc):yyyy-MM-dd})",
            ColumnType.DateTime  => $"ColumnValue({Type}:{new DateTime(LongValue, DateTimeKind.Utc):o})",
            ColumnType.Bytes     => $"ColumnValue({Type}:len={BytesValue?.Length ?? 0})",
            ColumnType.Uuid      => $"ColumnValue({Type}:{ToGuid():D})",
            ColumnType.Numeric   => $"ColumnValue({Type}:{NumericValue})",
            ColumnType.Jsonb     => $"ColumnValue({Type}:len={BytesValue?.Length ?? 0})",
            ColumnType.Interval  => $"ColumnValue({Type}:{IntervalMath.FormatIso(IntervalParts)})",
            ColumnType.Array     => $"ColumnValue({Type}<{ArrayElementType}>:count={ArrayValues?.Count ?? 0})",
            _                    => $"ColumnValue({Type}:{StrValue})",
        };
    }
}
