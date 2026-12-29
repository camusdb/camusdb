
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
/// The JSON types of a request body, with two rules for values that the default types do not have.
///
/// <para><b>A JSON <c>null</c> is the NULL value</b>, the same as <c>{"type": 0}</c>. The default reader gives
/// a null reference, and the engine reads the type of each value without a check. The rule is here for a SQL
/// parameter, a positional parameter and an element of an array. <see cref="ColumnValueMapConverter"/> has it
/// for a typed row, and <see cref="QueryRequestFilter"/> for a filter. The column default of a create-table
/// request does not have the rule: <c>"defaultValue": null</c> means that the column has no default, and a
/// default of NULL is written <c>{"type": 0}</c>.</para>
///
/// <para><b>Each element of an array must have the element type that the array declares.</b> An array that
/// declares <c>float64</c> and holds integers is refused with
/// <see cref="CamusDB.Core.CamusDBErrorCodes.InvalidInput"/>, for a typed row, for a SQL parameter and for a
/// column default. gRPC gets the same check from <see cref="ColumnValue.FromArray"/>. The check is here and
/// not in the constructor of <see cref="ColumnValue"/>, because the stored schema reads its column defaults
/// through that constructor. An exception there would keep a table from opening. An array that declares no
/// element type (<see cref="ColumnType.Null"/>, or an absent field) is accepted: a client that does not know
/// the type sends it, and the write converts each element to the type of the column.</para>
/// </summary>
internal static class RequestJsonTypes
{
    /// <summary>
    /// One instance for all controllers. Each request builds its own serializer options, and those options
    /// share their cached metadata only when they hold the same resolver instance.
    /// </summary>
    public static IJsonTypeInfoResolver Resolver { get; } = new DefaultJsonTypeInfoResolver { Modifiers = { AddValueRules } };

    /// <summary>
    /// The nulls of a collection are replaced after the collection is read. A converter for
    /// <see cref="ColumnValue"/> would read each value twice, and every parameter of a statement would pay for
    /// it.
    /// </summary>
    private static void AddValueRules(JsonTypeInfo typeInfo)
    {
        if (typeInfo.Type == typeof(ColumnValue))
            typeInfo.OnDeserialized = static value => CheckArray((ColumnValue)value);
        else if (typeInfo.Type == typeof(Dictionary<string, ColumnValue>))
            typeInfo.OnDeserialized = static values => ReplaceNulls((Dictionary<string, ColumnValue>)values);
        else if (typeInfo.Type == typeof(List<ColumnValue>) || typeInfo.Type == typeof(IReadOnlyList<ColumnValue>))
            typeInfo.OnDeserialized = static values => ReplaceNulls((List<ColumnValue>)values);
    }

    private static void ReplaceNulls(Dictionary<string, ColumnValue> values)
    {
        List<string>? nullKeys = null;

        foreach (KeyValuePair<string, ColumnValue> entry in values)
        {
            if (entry.Value is null)
                (nullKeys ??= []).Add(entry.Key);
        }

        if (nullKeys is null)
            return;

        foreach (string key in nullKeys)
            values[key] = ColumnValue.Null;
    }

    private static void ReplaceNulls(List<ColumnValue> values)
    {
        for (int i = 0; i < values.Count; i++)
            values[i] ??= ColumnValue.Null;
    }

    private static void CheckArray(ColumnValue value)
    {
        if (value.Type == ColumnType.Array && value.ArrayElementType != ColumnType.Null)
            ColumnValue.RequireElementType(value.ArrayElementType, value.ArrayValues ?? []);
    }
}
