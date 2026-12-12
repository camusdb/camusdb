/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Statistics.Models;

namespace CamusDB.Core.Statistics;

/// <summary>
/// The keys of the per-column statistics maps (min/max, histograms, NDV, NULL shares, key-tuple NDV).
/// A column is keyed by <see cref="Prefix"/> plus its immutable column id, never by its name.
///
/// <para>A name key breaks on a rename: the statistics stay under the old name, the column under its
/// new name has none, and a column added later under the old name takes statistics that describe a
/// different column. The id key follows the column through each rename. The prefix keeps an id key
/// apart from a name key of a blob written before this rule (<see cref="TableStatistics.ColumnKeyForm"/>):
/// an identifier holds no <c>#</c>.</para>
///
/// <para>Callers outside <see cref="StatisticsManager"/> keep the column names. The manager translates a
/// name to its key with the layout of the table descriptor the caller passes, and translates keys back to
/// names for <c>SHOW STATISTICS</c>. A name that no column of the layout has gets no key, and its value is
/// not stored.</para>
/// </summary>
internal static class StatisticsColumnKeys
{
    /// <summary>The first character of a column-id key.</summary>
    internal const string Prefix = "#";

    /// <summary>
    /// The key of the column named <paramref name="name"/> (case-insensitive) in <paramref name="columns"/>,
    /// or null when no column of the layout has that name. A linear walk: a table has few columns, and the
    /// key itself is cached on the column, so the insert path allocates nothing here.
    /// </summary>
    internal static string? KeyOf(List<TableColumnSchema>? columns, string name)
    {
        if (columns is null)
            return null;

        for (int i = 0; i < columns.Count; i++)
        {
            TableColumnSchema column = columns[i];
            if (string.Equals(column.Name, name, StringComparison.OrdinalIgnoreCase) && column.Id is { Length: > 0 })
                return column.StatisticsKey;
        }

        return null;
    }

    /// <summary>The current name of the column that <paramref name="key"/> keys, or null when no column of the layout has it.</summary>
    internal static string? NameOf(List<TableColumnSchema>? columns, string key)
    {
        if (columns is null || !key.StartsWith(Prefix, StringComparison.Ordinal))
            return null;

        ReadOnlySpan<char> id = key.AsSpan(Prefix.Length);
        for (int i = 0; i < columns.Count; i++)
        {
            if (id.Equals(columns[i].Id, StringComparison.Ordinal))
                return columns[i].Name;
        }

        return null;
    }

    /// <summary>
    /// The key-tuple signature of <paramref name="names"/> in key order: the column keys joined by
    /// <c>,</c>. Neither a column-id key nor an identifier holds a comma.
    /// </summary>
    /// <remarks>Null when a name has no column in the layout.</remarks>
    internal static string? KeyTupleSignature(List<TableColumnSchema>? columns, IReadOnlyList<string> names)
    {
        if (names.Count == 1)
            return KeyOf(columns, names[0]);

        string[] keys = new string[names.Count];
        for (int i = 0; i < names.Count; i++)
        {
            if (KeyOf(columns, names[i]) is not { } key)
                return null;

            keys[i] = key;
        }

        return StatisticsManager.KeyTupleSignature(keys);
    }

    /// <summary>
    /// A copy of <paramref name="byName"/> with each column name replaced by its key. A name with no column in
    /// the layout, such as one a concurrent rename retired while ANALYZE scanned, is left out.
    /// </summary>
    internal static Dictionary<string, T> ToKeys<T>(List<TableColumnSchema>? columns, Dictionary<string, T> byName)
    {
        Dictionary<string, T> byKey = new(byName.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, T> kv in byName)
        {
            if (KeyOf(columns, kv.Key) is { } key)
                byKey[key] = kv.Value;
        }

        return byKey;
    }

    /// <summary>A copy of <paramref name="byName"/> with each key-tuple signature of names replaced by its signature of keys.</summary>
    internal static Dictionary<string, long> SignaturesToKeys(List<TableColumnSchema>? columns, Dictionary<string, long> byName)
    {
        Dictionary<string, long> byKey = new(byName.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, long> kv in byName)
        {
            if (KeyTupleSignature(columns, kv.Key.Split(',')) is { } signature)
                byKey[signature] = kv.Value;
        }

        return byKey;
    }

    /// <summary>
    /// A copy of <paramref name="byKey"/> keyed by the current column names, for display. A key whose column
    /// no longer exists is left out.
    /// </summary>
    internal static Dictionary<string, T> ToNames<T>(List<TableColumnSchema>? columns, IReadOnlyDictionary<string, T> byKey)
    {
        Dictionary<string, T> byName = new(byKey.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, T> kv in byKey)
        {
            if (NameOf(columns, kv.Key) is { } name)
                byName[name] = kv.Value;
        }

        return byName;
    }

    /// <summary>A copy of <paramref name="byKey"/> with each signature of keys replaced by its signature of current names.</summary>
    internal static Dictionary<string, long> SignaturesToNames(List<TableColumnSchema>? columns, IReadOnlyDictionary<string, long> byKey)
    {
        Dictionary<string, long> byName = new(byKey.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, long> kv in byKey)
        {
            string[] parts = kv.Key.Split(',');
            bool complete = true;

            for (int i = 0; i < parts.Length && complete; i++)
            {
                string? name = NameOf(columns, parts[i]);
                complete = name is not null;
                parts[i] = name ?? "";
            }

            if (complete)
                byName[string.Join(",", parts)] = kv.Value;
        }

        return byName;
    }

    /// <summary>
    /// Brings a blob written with name keys to column-id keys, with the layout of the live table. A name
    /// that no column has any more is left out: its statistics describe a column this table cannot name.
    /// A blob already in the id form is returned as it is.
    /// </summary>
    internal static TableStatistics Normalize(TableStatistics blob, List<TableColumnSchema>? columns)
    {
        if (blob.ColumnKeyForm == TableStatistics.ColumnIdKeys)
            return blob;

        blob.ColumnStats = FromNames(columns, blob.ColumnStats);
        blob.Histograms = FromNames(columns, blob.Histograms);
        blob.ColumnNdv = FromNames(columns, blob.ColumnNdv);
        blob.ColumnNullFraction = FromNames(columns, blob.ColumnNullFraction);

        if (blob.KeyNdv is { Count: > 0 } keyNdv)
        {
            Dictionary<string, long> byKey = new(keyNdv.Count, StringComparer.Ordinal);
            foreach (KeyValuePair<string, long> kv in keyNdv)
            {
                string[] parts = kv.Key.Split(',');
                bool complete = true;

                for (int i = 0; i < parts.Length && complete; i++)
                {
                    string? key = KeyOfStored(columns, parts[i]);
                    complete = key is not null;
                    parts[i] = key ?? "";
                }

                if (complete)
                    byKey[string.Join(",", parts)] = kv.Value;
            }

            blob.KeyNdv = byKey;
        }

        blob.ColumnKeyForm = TableStatistics.ColumnIdKeys;
        return blob;
    }

    private static Dictionary<string, T>? FromNames<T>(List<TableColumnSchema>? columns, Dictionary<string, T>? byName)
    {
        if (byName is null)
            return null;

        Dictionary<string, T> byKey = new(byName.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, T> kv in byName)
        {
            if (KeyOfStored(columns, kv.Key) is { } key)
                byKey[key] = kv.Value;
        }

        return byKey;
    }

    /// <summary>
    /// The key of a stored key of a blob without the id marker. Most such keys are names. A node that
    /// predates id keys can also write back the id keys it read, without the marker, so an id key of a
    /// live column stays as it is.
    /// </summary>
    private static string? KeyOfStored(List<TableColumnSchema>? columns, string stored) =>
        stored.StartsWith(Prefix, StringComparison.Ordinal)
            ? NameOf(columns, stored) is null ? null : stored
            : KeyOf(columns, stored);
}
