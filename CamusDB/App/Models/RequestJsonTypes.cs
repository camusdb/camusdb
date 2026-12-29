
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json.Serialization.Metadata;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.App.Models;

/// <summary>
/// The JSON types of a request body, with one check that the default types do not make: each element of an
/// array value must have the element type that the array declares. An array that declares <c>float64</c> and
/// holds integers is refused with <see cref="CamusDB.Core.CamusDBErrorCodes.InvalidInput"/>, for a typed row,
/// for a SQL parameter and for a column default. gRPC gets the same check from
/// <see cref="ColumnValue.FromArray"/>.
///
/// <para>The check is here and not in the constructor of <see cref="ColumnValue"/>, because the stored
/// schema reads its column defaults through that constructor. An exception there would keep a table from
/// opening.</para>
///
/// <para>An array that declares no element type (<see cref="ColumnType.Null"/>, or an absent field) is
/// accepted: a client that does not know the type sends it, and the write converts each element to the type
/// of the column.</para>
/// </summary>
internal static class RequestJsonTypes
{
    /// <summary>
    /// One instance for all controllers. Each request builds its own serializer options, and those options
    /// share their cached metadata only when they hold the same resolver instance.
    /// </summary>
    public static IJsonTypeInfoResolver Resolver { get; } = new DefaultJsonTypeInfoResolver { Modifiers = { AddArrayCheck } };

    private static void AddArrayCheck(JsonTypeInfo typeInfo)
    {
        if (typeInfo.Type == typeof(ColumnValue))
            typeInfo.OnDeserialized = static value => CheckArray((ColumnValue)value);
    }

    private static void CheckArray(ColumnValue value)
    {
        if (value.Type != ColumnType.Array)
            return;

        // The reader gives a JSON null element as a null reference. It is the NULL element.
        if (value.ArrayValues is List<ColumnValue> parsed)
        {
            for (int i = 0; i < parsed.Count; i++)
                parsed[i] ??= ColumnValue.Null;
        }

        if (value.ArrayElementType != ColumnType.Null)
            ColumnValue.RequireElementType(value.ArrayElementType, value.ArrayValues ?? []);
    }
}
