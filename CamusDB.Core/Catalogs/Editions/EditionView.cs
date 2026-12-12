/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using Nito.AsyncEx;

using CamusDB.Core.Catalogs.Apply;

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>
/// The catalog of the previous edition of a database while a migration is live, built from the shared schema
/// and the migration data of <see cref="SchemaEditions"/>. A statement bound to the previous edition reads this
/// <see cref="Schema"/> in place of the shared one (<see cref="EditionScope"/>), so each lookup by name finds
/// what the previous edition calls that name, with no change at the lookup sites.
///
/// <para><b>What the view holds.</b> A relation that the migration renamed or dropped is under its previous
/// name, as a copy that carries that name. A table whose columns the migration renamed is a copy whose
/// columns carry their previous names. The copies keep the id, the storage id, the layout version and the
/// indexes of the original, so a row that one edition writes is a row that the other reads. The CHECK
/// constraints of a copy read the previous column names. A relation that the migration created has no name
/// in the strict view. The implicit view, for a request that names no edition, also holds each name of the
/// new edition that the previous edition does not use for a relation of any kind: a lookup finds the
/// previous edition first and the new edition on a miss.</para>
///
/// <para>A table that the migration created and that has no name in the view is still in the view, under a
/// hidden name (<see cref="EditionNames.IntroducedName"/>). No statement can name it. The foreign key graph
/// of the view and the foreign key checker find it by id, so a delete through the previous edition of a row
/// that such a table references is refused as in the new edition.</para>
///
/// <para><b>Caches.</b> The view has its own map of table descriptors and its own bound-query cache, so no
/// descriptor or binding built for one edition answers a statement of the other. The view is immutable once
/// built and is valid for one shared schema version: <see cref="DatabaseDescriptor"/> builds a new one after
/// each applied delta, and the caches start empty with it.</para>
///
/// <para>A column of a copied table answers to its previous name only. A new column name on a miss inside a
/// relation that kept its name is not supported: the copy has one name for each column.</para>
/// </summary>
internal sealed class EditionView
{
    internal EditionView(Schema schema, long builtAtVersion, SchemaEditions builtFrom, bool isImplicit)
    {
        Schema = schema;
        BuiltAtVersion = builtAtVersion;
        BuiltFrom = builtFrom;
        IsImplicit = isImplicit;
    }

    /// <summary>The catalog of the edition, as a statement bound to it sees it.</summary>
    internal Schema Schema { get; }

    /// <summary>The shared schema version the view was built from.</summary>
    internal long BuiltAtVersion { get; }

    /// <summary>The edition records the view was built from.</summary>
    internal SchemaEditions BuiltFrom { get; }

    /// <summary>True for the view of a request that names no edition: the new edition answers a miss.</summary>
    internal bool IsImplicit { get; }

    /// <summary>The table descriptors that statements bound to this view opened.</summary>
    internal ConcurrentDictionary<string, AsyncLazy<TableDescriptor>> TableDescriptors { get; } = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>The bound SELECT statements of this view; see <see cref="CommandsExecutor.Models.Queries.BoundQueryCache"/>.</summary>
    internal CommandsExecutor.Models.Queries.BoundQueryCache BoundQueries { get; } = new();

    /// <summary>A short tag that keeps the plans of this view apart from the plans of the shared schema.</summary>
    internal string CacheTag => IsImplicit ? "@i" : "@p";

    /// <summary>
    /// Builds the view of the previous edition from <paramref name="shared"/>. The caller holds no lock: the
    /// shared maps can change while the build reads them, and the caller then sees a newer version and builds
    /// again.
    /// </summary>
    internal static EditionView Build(Schema shared, SchemaEditions editions, bool isImplicit)
    {
        long version = shared.SchemaVersion;
        EditionMigration migration = editions.Migration ?? throw new InvalidOperationException("an edition view needs a live migration");

        Dictionary<string, string> previousRelationNames = new(StringComparer.Ordinal);
        foreach (EditionRenamedRelation renamed in migration.RenamedRelations)
            previousRelationNames[renamed.Id] = renamed.PreviousName;

        Dictionary<string, List<EditionRenamedColumn>> previousColumns = new(StringComparer.Ordinal);
        foreach (EditionRenamedColumn column in migration.RenamedColumns)
        {
            if (!previousColumns.TryGetValue(column.TableId, out List<EditionRenamedColumn>? list))
                previousColumns[column.TableId] = list = [];
            list.Add(column);
        }

        HashSet<string> introduced = new(migration.IntroducedIds, StringComparer.Ordinal);

        Schema view = SchemaReplicator.CloneSchema(shared, (_, table) =>
            table.Id is { } id && (previousRelationNames.ContainsKey(id) || previousColumns.ContainsKey(id)));

        List<KeyValuePair<string, TableSchema>> tableFallback = RebuildTables(view, previousRelationNames, previousColumns, introduced, isImplicit);
        List<KeyValuePair<string, ViewSchema>> viewFallback = Rebuild(
            view.Views, view => view.Id, (view, name) => view.Name = name, SchemaReplicator.CloneView, previousRelationNames, introduced);
        List<KeyValuePair<string, SequenceSchema>> sequenceFallback = Rebuild(
            view.Sequences, sequence => sequence.Id, (sequence, name) => sequence.Name = name, sequence => sequence.Clone(), previousRelationNames, introduced);

        // Tables, views and sequences share one namespace. A new-edition name that the previous edition uses
        // for a relation of any kind stays with the previous edition, so one name never finds a table in one
        // map and a view in another.
        if (isImplicit)
        {
            AddFallback(view, view.Views, viewFallback);
            AddFallback(view, view.Sequences, sequenceFallback);

            foreach ((string name, TableSchema table) in tableFallback)
            {
                if (!IsUsed(view, name))
                    view.Tables[name] = table;
            }
        }

        KeepIntroducedTablesById(view, tableFallback, introduced);

        view.RebuildRelationNameIndex();

        return new EditionView(view, version, editions, isImplicit);
    }

    /// <summary>
    /// Gives each table of the view its previous name and previous column names, and removes the tables
    /// that the migration created. Gives back the entries a lookup of the implicit view finds on a miss:
    /// each created table and, for a renamed table, an object under the new name. The caller adds them.
    /// </summary>
    private static List<KeyValuePair<string, TableSchema>> RebuildTables(
        Schema view,
        Dictionary<string, string> previousNames,
        Dictionary<string, List<EditionRenamedColumn>> previousColumns,
        HashSet<string> introduced,
        bool isImplicit)
    {
        List<KeyValuePair<string, TableSchema>> current = [.. view.Tables];
        view.Tables.Clear();

        List<KeyValuePair<string, TableSchema>> fallback = [];

        foreach ((string name, TableSchema table) in current)
        {
            string id = table.Id ?? "";

            if (introduced.Contains(id))
            {
                fallback.Add(new(name, table));
                continue;
            }

            bool renamed = previousNames.TryGetValue(id, out string? previous);

            // Taken before the copy gets the previous names.
            if (renamed && isImplicit && !EditionNames.IsHidden(name))
                fallback.Add(new(name, SharedTableOf(table, name)));

            if (previousColumns.TryGetValue(id, out List<EditionRenamedColumn>? columns))
                GivePreviousColumnNames(table, columns);

            if (renamed)
            {
                table.Name = previous;
                view.Tables[previous!] = table;
                continue;
            }

            view.Tables[name] = table;
        }

        return fallback;
    }

    /// <summary>True when the view holds a table, a view or a sequence under <paramref name="name"/>.</summary>
    private static bool IsUsed(Schema view, string name) =>
        view.Tables.ContainsKey(name) || view.Views.ContainsKey(name) || view.Sequences.ContainsKey(name);

    private static void AddFallback<T>(Schema view, Dictionary<string, T> map, List<KeyValuePair<string, T>> fallback)
    {
        foreach ((string name, T value) in fallback)
        {
            if (!IsUsed(view, name))
                map[name] = value;
        }
    }

    /// <summary>
    /// Puts each table that the migration created, and that the view does not hold under its own name,
    /// into the view under a hidden name (<see cref="EditionNames.IntroducedName"/>). No statement can name
    /// it, but a lookup by id finds it. A write through the previous edition needs that: a foreign key of a
    /// created table that references a table of both editions must hold when the previous edition deletes
    /// or changes a referenced row, and the foreign key graph and the checker find the child table by id.
    /// </summary>
    private static void KeepIntroducedTablesById(
        Schema view,
        List<KeyValuePair<string, TableSchema>> tableFallback,
        HashSet<string> introduced)
    {
        foreach ((string name, TableSchema table) in tableFallback)
        {
            if (table.Id is not { } id || !introduced.Contains(id))
                continue;

            if (view.Tables.TryGetValue(name, out TableSchema? held) && ReferenceEquals(held, table))
                continue;

            TableSchema hidden = SchemaReplicator.CloneTable(table);
            hidden.Name = EditionNames.IntroducedName(id);
            view.Tables[hidden.Name] = hidden;
        }
    }

    /// <summary>
    /// The object that the implicit view keeps under the new name of a renamed table. The copy in the view
    /// carries the previous name, so the new name needs an object that carries the new name and the new
    /// column names. The copy is taken before the view changes it.
    /// </summary>
    private static TableSchema SharedTableOf(TableSchema copy, string newName)
    {
        TableSchema shared = SchemaReplicator.CloneTable(copy);
        shared.Name = newName;
        return shared;
    }

    private static void GivePreviousColumnNames(TableSchema table, List<EditionRenamedColumn> renamed)
    {
        if (table.Columns is null)
            return;

        List<TableColumnSchema> columns = [.. table.Columns];
        for (int i = 0; i < columns.Count; i++)
        {
            foreach (EditionRenamedColumn column in renamed)
            {
                if (string.Equals(columns[i].Id, column.ColumnId, StringComparison.Ordinal))
                    columns[i] = columns[i].WithName(column.PreviousName);
            }
        }

        // A CHECK reads its columns by name, and the evaluator reads a name the row does not have as NULL,
        // which passes. The copy's constraints must read the names of the view, or a write through the
        // previous edition skips them. The current names come from the columns before the change.
        Dictionary<string, string> previousByCurrent = new(StringComparer.OrdinalIgnoreCase);
        foreach (TableColumnSchema column in table.Columns)
        {
            foreach (EditionRenamedColumn rename in renamed)
            {
                if (string.Equals(column.Id, rename.ColumnId, StringComparison.Ordinal))
                    previousByCurrent[column.Name] = rename.PreviousName;
            }
        }

        if (CheckConstraintColumnRules.WithColumnsRenamed(table.CheckConstraints, previousByCurrent) is { } checks)
            table.CheckConstraints = checks;

        table.Columns = columns;

        // A past layout carries the names of its columns, and the decoder of a row that was written in that
        // layout reads them. The copy's layouts must use the names of the view.
        if (table.SchemaHistory is { } history)
        {
            foreach (TableSchemaHistory layout in history)
                layout.TakeCurrentNames(columns);
        }
    }

    /// <summary>
    /// Gives each view or sequence of the map its previous name and removes the ones the migration
    /// created. The map holds copies (<see cref="SchemaReplicator.CloneSchema"/>), so a rename here does not
    /// reach the shared schema. Gives back the entries a lookup of the implicit view finds on a miss; the caller adds them.
    /// </summary>
    private static List<KeyValuePair<string, T>> Rebuild<T>(
        Dictionary<string, T> map,
        Func<T, string?> idOf,
        Action<T, string> rename,
        Func<T, T> copy,
        Dictionary<string, string> previousNames,
        HashSet<string> introduced)
    {
        List<KeyValuePair<string, T>> current = [.. map];
        map.Clear();

        List<KeyValuePair<string, T>> fallback = [];

        foreach ((string name, T value) in current)
        {
            string id = idOf(value) ?? "";

            if (introduced.Contains(id))
            {
                fallback.Add(new(name, value));
                continue;
            }

            if (previousNames.TryGetValue(id, out string? previous))
            {
                // The entry under the new name is a copy that keeps the new name: the object under the
                // previous name carries the previous one.
                if (!EditionNames.IsHidden(name))
                    fallback.Add(new(name, copy(value)));

                rename(value, previous);
                map[previous] = value;
                continue;
            }

            map[name] = value;
        }

        return fallback;
    }
}
