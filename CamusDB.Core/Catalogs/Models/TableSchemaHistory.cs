
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Catalogs.Models;

/// <summary>
/// Represents a version of the table schema in the version history.
///
/// <para><b>The positions and types are the record; the names are labels.</b> A row written under
/// this version is decoded by position, and the decoder keys each cell by the name its column has
/// here. A rename changes the name of a column, not its id, so every layout must carry the current
/// name of each column for its rows to decode under that name. The persisted layouts are append-only
/// and keep the name a column had when the version was recorded; see
/// <see cref="TakeCurrentNames"/> for how a loaded layout is brought up to date.</para>
///
/// <para><b>A published column list is never changed.</b> Statements iterate <see cref="Columns"/>
/// without the schema lock, and the list of the layout before a change is the list that
/// <see cref="TableSchema.Columns"/> returned until that change. A new name goes into a new list
/// (<see cref="TakeName"/>, <see cref="TakeCurrentNames"/>), so a statement keeps the list it read,
/// with the names it read.</para>
///
/// <para><b>A running statement uses the names it bound.</b> A statement that bound this version reads
/// rows of other layouts after a rename too, and it must find each value under the name of its own
/// text. <see cref="PublishedColumns"/> keeps the names of the time when this version was the current
/// one, and the decoder of a statement that passes its schema version takes the names from there.</para>
/// </summary>
public sealed class TableSchemaHistory
{
    public int Version { get; set; }

    /// <summary>The columns of this layout, in stored order. Replaced as a whole, never edited.</summary>
    public List<TableColumnSchema>? Columns
    {
        get => Volatile.Read(ref columns);
        set
        {
            publishedColumns = value;
            Volatile.Write(ref columns, value);
        }
    }

    private List<TableColumnSchema>? columns;

    /// <summary>
    /// The columns of this layout with the names they had while this version was the current one. A
    /// rename gives <see cref="Columns"/> new names and leaves this list. Not persisted: a layout read
    /// back from storage starts with its recorded names. A statement needs this list only for the
    /// version that it bound, and <see cref="TableSchema.PublishLayout"/> keeps that layout in memory
    /// when a newer one replaces it.
    /// </summary>
    internal List<TableColumnSchema>? PublishedColumns => publishedColumns;

    private List<TableColumnSchema>? publishedColumns;

    /// <summary>A copy for a schema object of its own, with both sets of names.</summary>
    internal TableSchemaHistory Clone() => new()
    {
        Version = Version,
        publishedColumns = publishedColumns is null ? null : [.. publishedColumns],
        columns = Columns is { } current ? [.. current] : null
    };

    /// <summary>
    /// Gives the column with id <paramref name="columnId"/> the name <paramref name="name"/> in a new
    /// list. A layout without that column, or in which it already has that name, is left as it is.
    ///
    /// <para>A rename calls this for each past layout. A lazy load can relabel the same layout at the
    /// same time (<see cref="TableSchema.GetSchemaHistoryAsync"/>), so the new list is published by
    /// compare-and-swap and built again from the newer list when the swap fails.</para>
    /// </summary>
    internal void TakeName(string columnId, string name)
    {
        while (true)
        {
            List<TableColumnSchema>? seen = Volatile.Read(ref columns);

            if (seen is null)
                return;

            int index = -1;

            for (int i = 0; i < seen.Count; i++)
            {
                if (string.Equals(seen[i].Id, columnId, StringComparison.Ordinal))
                {
                    index = i;
                    break;
                }
            }

            if (index < 0 || string.Equals(seen[index].Name, name, StringComparison.Ordinal))
                return;

            List<TableColumnSchema> renamed = [.. seen];
            renamed[index] = seen[index].WithName(name);

            if (ReferenceEquals(Interlocked.CompareExchange(ref columns, renamed, seen), seen))
                return;
        }
    }

    /// <summary>
    /// Gives each column the name the column with the same id has in <paramref name="current"/>, in a
    /// new list. A column that <paramref name="current"/> no longer has keeps its recorded name, and a
    /// layout whose names are already current is left as it is. Publishes by compare-and-swap, for the
    /// same reason as <see cref="TakeName"/>.
    ///
    /// <para>Called on every layout read back from storage. Without it a rename is lost on the first
    /// reopen: the rename relabels only the layouts held in memory, so after a reopen the rows written
    /// before the rename decode under the old name, and a read by the new name finds no such
    /// column.</para>
    /// </summary>
    internal void TakeCurrentNames(List<TableColumnSchema>? current)
    {
        if (current is null)
            return;

        while (true)
        {
            List<TableColumnSchema>? seen = Volatile.Read(ref columns);

            if (seen is null)
                return;

            List<TableColumnSchema>? renamed = null;

            for (int i = 0; i < seen.Count; i++)
            {
                TableColumnSchema column = seen[i];

                for (int j = 0; j < current.Count; j++)
                {
                    TableColumnSchema candidate = current[j];

                    if (!string.Equals(candidate.Id, column.Id, StringComparison.Ordinal))
                        continue;

                    if (!string.Equals(candidate.Name, column.Name, StringComparison.Ordinal))
                    {
                        renamed ??= [.. seen];
                        renamed[i] = column.WithName(candidate.Name);
                    }

                    break;
                }
            }

            if (renamed is null)
                return;

            if (ReferenceEquals(Interlocked.CompareExchange(ref columns, renamed, seen), seen))
                return;
        }
    }
}
