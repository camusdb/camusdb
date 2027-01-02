
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;

namespace CamusDB.Core.Cache;

/// <summary>
/// Separates the rows of a cache entry from the rows that a statement returns.
///
/// <para>A <see cref="ColumnValue"/> of type bytes, jsonb or array holds an array that its owner can change: the
/// caller that passed it as a parameter, or a consumer of the result. An entry that shared it would then return a value
/// that no table holds, and no validation compares the values of an entry with the store. The entry therefore keeps
/// copies, which are made before the consumer gets the row, and each hit gets copies of its own.</para>
///
/// <para>A row of a scan or a join decodes its cells when they are read, and it is made for one reader. It also keeps
/// the stored bytes of the whole row, or the two rows it joins. An entry is read by many statements at the same time,
/// so it keeps the values alone (<see cref="QueryRow.HoldsValuesOnly"/>).</para>
/// </summary>
internal static class CachedRows
{
    /// <summary>
    /// Returns a row with the values of <paramref name="row"/> that shares no array with it and that many threads can
    /// read. A row that is such a row already is returned as it is.
    /// </summary>
    internal static QueryResultRow Detach(QueryResultRow row)
    {
        switch (row.Row)
        {
            case QueryRow { HoldsValuesOnly: true } cells when !Array.Exists(cells.Values, HoldsArray):
            case Dictionary<string, ColumnValue> named when !named.Values.Any(HoldsArray):
                return row;

            case QueryRow cells:
                ColumnValue[] values = new ColumnValue[cells.Layout.Count];

                for (int i = 0; i < values.Length; i++)
                    values[i] = Detach(cells.GetColumnValue(i));

                return new QueryResultRow(row.RowId, new QueryRow(cells.RowId, cells.Layout, values));

            default:
                Dictionary<string, ColumnValue> copy = new(
                    row.Row.Count, (row.Row as Dictionary<string, ColumnValue>)?.Comparer ?? StringComparer.OrdinalIgnoreCase);

                foreach ((string name, ColumnValue value) in row.Row)
                    copy.Add(name, Detach(value));

                return new QueryResultRow(row.RowId, copy);
        }
    }

    private static bool HoldsArray(ColumnValue value) => value.Type is ColumnType.Bytes or ColumnType.Jsonb or ColumnType.Array;

    private static ColumnValue Detach(ColumnValue value)
    {
        switch (value.Type)
        {
            case ColumnType.Bytes when value.BytesValue is { } bytes:
                return new ColumnValue([.. bytes]);

            case ColumnType.Jsonb when value.BytesValue is { } cell:
                return ColumnValue.FromJsonbCell([.. cell]);

            case ColumnType.Array when value.ArrayValues is { } elements:
                ColumnValue[] copies = new ColumnValue[elements.Count];

                for (int i = 0; i < copies.Length; i++)
                    copies[i] = Detach(elements[i]);

                // This constructor does not check the elements, so every value that a live read returns is accepted.
                return new ColumnValue(ColumnType.Array, null, 0, 0, false, null, copies, value.ArrayElementType);

            default:
                return value;
        }
    }
}
