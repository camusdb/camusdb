
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Tests.Storage;

/// <summary>
/// The last type check before a row is encoded. The codec writes a cell with the type of its column, so a
/// value of another type that passes this check is stored as wrong bytes with a success result. For an array
/// the check must read the elements, because every array has the same cell type.
/// </summary>
[TestFixture]
public sealed class TestRowSlotAdapter
{
    private static readonly ColumnValue One = new(ColumnType.Integer64, 1L);

    private static readonly ColumnValue Half = new(ColumnType.Float64, 0.5);

    private static TableColumnSchema ArrayOf(ColumnType elementType) =>
        new("af", "af", ColumnType.Array, notNull: false, defaultValue: null, arrayElementType: elementType);

    /// <summary>An array with no check of its elements, as the JSON constructor builds it.</summary>
    private static ColumnValue Array(ColumnType declared, params ColumnValue[] elements) =>
        new(ColumnType.Array, null, 0, 0, false, null, elements, declared);

    private static ColumnValue RoundTrip(TableColumnSchema column, ColumnValue value)
    {
        CompiledRowCodec codec = CompiledRowCodec.Build(1, [column]);
        byte[] row = codec.Encode(RowSlotAdapter.FromRow([column], new Dictionary<string, ColumnValue> { [column.Name] = value }));
        return codec.DecodeToSlots(row)[0].ToColumnValue();
    }

    private static IEnumerable<TestCaseData> WrongArrays()
    {
        yield return new TestCaseData(Array(ColumnType.Integer64, One)).SetName("{m}(another declared type)");
        yield return new TestCaseData(Array(ColumnType.Float64, One)).SetName("{m}(the declared type of the column, another element)");
        yield return new TestCaseData(Array(ColumnType.Null, One)).SetName("{m}(no declared type)");
        yield return new TestCaseData(Array(ColumnType.Float64, Half, ColumnValue.Null, One)).SetName("{m}(only the last element)");
    }

    [TestCaseSource(nameof(WrongArrays))]
    public void AnElementOfAnotherTypeIsRefused(ColumnValue value)
    {
        CamusDBException refused = Assert.Throws<CamusDBException>(() => RoundTrip(ArrayOf(ColumnType.Float64), value))!;

        Assert.AreEqual(
            (CamusDBErrorCodes.UnknownType, "Type ARRAY<Integer64> cannot be assigned to af (ARRAY<Float64>)"),
            (refused.Code, refused.Message));
    }

    [Test]
    public void AnArrayWithTheElementsOfTheColumnIsStored()
    {
        ColumnValue stored = RoundTrip(ArrayOf(ColumnType.Float64), Array(ColumnType.Float64, Half, ColumnValue.Null));

        Assert.AreEqual(ColumnType.Float64, stored.ArrayElementType);
        Assert.AreEqual((2, 0.5, ColumnType.Null), (stored.ArrayValues!.Count, stored.ArrayValues[0].FloatValue, stored.ArrayValues[1].Type));
    }

    [TestCase(ColumnType.Float64)]
    [TestCase(ColumnType.String)]
    [TestCase(ColumnType.Null)]
    public void AnEmptyArrayAndAnArrayOfNullsFitEachArrayColumn(ColumnType declared)
    {
        Assert.IsEmpty(RoundTrip(ArrayOf(ColumnType.Float64), Array(declared)).ArrayValues!);

        ColumnValue nulls = RoundTrip(ArrayOf(ColumnType.Float64), Array(declared, ColumnValue.Null));
        Assert.AreEqual((1, ColumnType.Null, ColumnType.Float64), (nulls.ArrayValues!.Count, nulls.ArrayValues[0].Type, nulls.ArrayElementType));
    }

    [Test]
    public void AScalarForAnArrayColumn_AndAnArrayForAScalarColumn_AreRefused()
    {
        TableColumnSchema scalar = new("f", "f", ColumnType.Float64, notNull: false, defaultValue: null);

        Assert.AreEqual(CamusDBErrorCodes.UnknownType, Assert.Throws<CamusDBException>(() => RoundTrip(ArrayOf(ColumnType.Float64), Half))!.Code);
        Assert.AreEqual(CamusDBErrorCodes.UnknownType, Assert.Throws<CamusDBException>(() => RoundTrip(scalar, Array(ColumnType.Float64, Half)))!.Code);
    }
}
