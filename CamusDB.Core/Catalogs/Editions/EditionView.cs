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
/// previous edition first and the new edition on a miss. The new name of a renamed table finds the table of
/// the new edition, with the new column names; a request with no edition still writes through it as the
/// previous edition (<see cref="TableSchema.WritesAsPreviousEdition"/>).</para>
///
/// <para>The implicit view therefore holds a changed relation two times under one id, once for each edition. A
/// lookup by id finds the object of the previous edition, and a reference in the body of a view of the new edition
/// finds the object of the new edition (<see cref="Schema.MarkNewEdition"/>).</para>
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
/// <para>A column that the migration added to a table of both editions is in the copy under a hidden name
/// (<see cref="EditionNames.IntroducedColumnName"/>). A hidden column is not readable
/// (<c>SchemaElementStateRules.IsReadable</c>), so a request of the previous edition cannot name it and
/// <c>SELECT *</c> leaves it out, but it is writable: a write through the previous edition gives it its default
/// and an update keeps its value. A column that the migration dropped has a hidden name in the shared schema
/// and its previous name in the copy, as for a rename.</para>
///
/// <para>An index that the migration renamed has its previous name in the copy. <c>ALTER COLUMN … TYPE</c> gives the
/// index that it replaces a hidden name and gives its name to a copy over the new column, so in the copy the original
/// index has its name back and the copy has its hidden build name.</para>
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
    /// Builds the view of the previous edition from <paramref name="shared"/>. The caller holds the schema lock
    /// (<see cref="DatabaseDescriptor.EditionViewAsync"/>), because the build walks the shared maps.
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

        Dictionary<string, HashSet<string>> hiddenColumns = new(StringComparer.Ordinal);
        foreach (EditionIntroducedColumn column in migration.IntroducedColumns)
        {
            if (!hiddenColumns.TryGetValue(column.TableId, out HashSet<string>? ids))
                hiddenColumns[column.TableId] = ids = new(StringComparer.Ordinal);
            ids.Add(column.ColumnId);
        }

        Dictionary<string, Dictionary<string, string>> previousIndexes = new(StringComparer.Ordinal);
        foreach (EditionRenamedIndex index in migration.RenamedIndexes)
        {
            if (!previousIndexes.TryGetValue(index.TableId, out Dictionary<string, string>? names))
                previousIndexes[index.TableId] = names = new(StringComparer.Ordinal);
            names[index.IndexId] = index.PreviousName;
        }

        HashSet<string> introduced = new(migration.IntroducedIds, StringComparer.Ordinal);

        Schema view = SchemaReplicator.CloneSchema(shared, (_, table) =>
            table.Id is { } id && (previousRelationNames.ContainsKey(id) || previousColumns.ContainsKey(id) || hiddenColumns.ContainsKey(id)
                || previousIndexes.ContainsKey(id)));

        RebuildTables(view, previousRelationNames, previousColumns, hiddenColumns, previousIndexes, introduced);
        Rebuild(view.Views, view => view.Id, (view, name) => view.Name = name, previousRelationNames, introduced);
        Rebuild(view.Sequences, sequence => sequence.Id, (sequence, name) => sequence.Name = name, previousRelationNames, introduced);

        if (isImplicit)
            AddNewEdition(view, shared, introduced, isChanged: id =>
                previousRelationNames.ContainsKey(id) || previousColumns.ContainsKey(id) || hiddenColumns.ContainsKey(id) || previousIndexes.ContainsKey(id));

        KeepIntroducedTablesById(view, shared, introduced);

        view.RebuildRelationNameIndex();

        return new EditionView(view, version, editions, isImplicit);
    }

    /// <summary>
    /// Gives each table of the view its previous name and previous column names, and removes the tables
    /// that the migration created.
    /// </summary>
    private static void RebuildTables(
        Schema view,
        Dictionary<string, string> previousNames,
        Dictionary<string, List<EditionRenamedColumn>> previousColumns,
        Dictionary<string, HashSet<string>> hiddenColumns,
        Dictionary<string, Dictionary<string, string>> previousIndexes,
        HashSet<string> introduced)
    {
        List<KeyValuePair<string, TableSchema>> current = [.. view.Tables];
        view.Tables.Clear();

        foreach ((string name, TableSchema table) in current)
        {
            string id = table.Id ?? "";

            if (introduced.Contains(id))
                continue;

            previousColumns.TryGetValue(id, out List<EditionRenamedColumn>? columns);
            hiddenColumns.TryGetValue(id, out HashSet<string>? hidden);

            if (columns is not null || hidden is not null)
                GivePreviousColumnNames(table, columns ?? [], hidden);

            if (previousIndexes.TryGetValue(id, out Dictionary<string, string>? indexNames))
                table.ReplaceIndexes(
                    index => index.Id is { } indexId && indexNames.ContainsKey(indexId),
                    index => index.WithName(indexNames[index.Id!]));

            if (previousNames.TryGetValue(id, out string? previous))
            {
                table.Name = previous;
                view.Tables[previous] = table;
                continue;
            }

            view.Tables[name] = table;
        }
    }

    /// <summary>True when the view holds a table, a view or a sequence under <paramref name="name"/>.</summary>
    private static bool IsUsed(Schema view, string name) =>
        view.Tables.ContainsKey(name) || view.Views.ContainsKey(name) || view.Sequences.ContainsKey(name);

    /// <summary>
    /// Adds the new edition to the catalog of a request with no edition, after the previous edition is complete in it.
    ///
    /// <para><b>By name.</b> Tables, views and sequences share one namespace. A name of the new edition that the
    /// previous edition does not use for a relation of any kind finds the object of the new edition. A name that both
    /// use stays with the previous edition, so one name never finds a table in one map and a view in another.</para>
    ///
    /// <para><b>By id.</b> The body of a view holds the ids of the relations and columns that it reads. The body of a
    /// view that the block created or renamed was written for the new edition, so each id in it must find the object
    /// of the new edition. The view can read a changed table that kept its name, and it can read the new edition
    /// through a view that both editions have. Such an object has no name of its own here, so it gets a hidden one
    /// (<see cref="EditionNames.NewEditionName"/>). The body of every other view finds the previous edition
    /// (<see cref="Schema.MarkNewEdition"/>).</para>
    ///
    /// <para>A table that the migration did not change is one object for both editions. Each view gets an object of
    /// the new edition, because a view that the block did not change can read, at any depth, a table that it did.</para>
    /// </summary>
    private static void AddNewEdition(Schema view, Schema shared, HashSet<string> introduced, Func<string, bool> isChanged)
    {
        Dictionary<string, string> namesById = new(StringComparer.Ordinal);
        HashSet<string> names = new(StringComparer.OrdinalIgnoreCase);

        foreach ((string name, ViewSchema source) in shared.Views)
        {
            if (source.Id is not { } id || EditionNames.IsHidden(name))
                continue;

            ViewSchema own = SchemaReplicator.CloneView(source);
            own.Name = IsUsed(view, name) ? EditionNames.NewEditionName(EditionRelationKind.View, id) : name;
            view.Views[own.Name] = own;
            namesById[id] = own.Name;
            names.Add(own.Name);
        }

        foreach ((string name, SequenceSchema source) in shared.Sequences)
        {
            if (source.Id is null || EditionNames.IsHidden(name) || IsUsed(view, name))
                continue;

            view.Sequences[name] = source.Clone();
            names.Add(name);
        }

        foreach ((string name, TableSchema source) in shared.Tables)
        {
            if (source.Id is not { } id || EditionNames.IsHidden(name))
                continue;

            string ownName = name;

            if (introduced.Contains(id))
            {
                // Under its own name it is the live object: both editions write it in the same way. Otherwise
                // KeepIntroducedTablesById puts it under this hidden name.
                if (IsUsed(view, name))
                    ownName = EditionNames.IntroducedName(id);
                else
                    view.Tables[name] = source;
            }
            else if (isChanged(id))
            {
                if (IsUsed(view, name))
                    ownName = EditionNames.NewEditionName(EditionRelationKind.Table, id);

                view.Tables[ownName] = SharedTableOf(source, ownName);
            }
            else
                continue;

            namesById[id] = ownName;
            names.Add(ownName);
        }

        view.MarkNewEdition(namesById, names);
    }

    /// <summary>
    /// Puts each table that the migration created, and that the view does not hold under its own name,
    /// into the view under a hidden name (<see cref="EditionNames.IntroducedName"/>). No statement can name
    /// it, but a lookup by id finds it. A write through the previous edition needs that: a foreign key of a
    /// created table that references a table of both editions must hold when the previous edition deletes
    /// or changes a referenced row, and the foreign key graph and the checker find the child table by id.
    /// </summary>
    private static void KeepIntroducedTablesById(Schema view, Schema shared, HashSet<string> introduced)
    {
        foreach ((string name, TableSchema table) in shared.Tables)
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
    /// The object of the new edition that the implicit view keeps for a table that the migration changed, under
    /// <paramref name="newName"/>. The copy of the previous edition carries the previous names, so the new edition
    /// needs an object of its own, with the new column names.
    ///
    /// <para>A request with no edition writes as the previous edition, through this name too, so the object is
    /// marked <see cref="TableSchema.WritesAsPreviousEdition"/>: a write computes each column that only the new
    /// edition has from its <c>USING</c> expression, and refuses a value for it (<c>ComputedColumns</c>).</para>
    /// </summary>
    private static TableSchema SharedTableOf(TableSchema source, string newName)
    {
        TableSchema own = SchemaReplicator.CloneTable(source);
        own.Name = newName;
        own.WritesAsPreviousEdition = true;
        return own;
    }

    /// <summary>
    /// Gives the copied <paramref name="table"/> the column names of the previous edition: each renamed or
    /// dropped column its previous name, and each column in <paramref name="hidden"/> (added by the migration)
    /// a hidden name. The CHECK constraints follow the renames. A CHECK names an added column only when the column is
    /// the new column of a type change: the CHECK then reads the old column, under its previous name, in this edition.
    /// A block adds any other column to a table of both editions only with no CHECK, and ADD CHECK on such a table is
    /// refused.
    /// </summary>
    private static void GivePreviousColumnNames(TableSchema table, List<EditionRenamedColumn> renamed, HashSet<string>? hidden)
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

            if (hidden is not null && hidden.Contains(columns[i].Id))
                columns[i] = columns[i].WithName(EditionNames.IntroducedColumnName(columns[i].Id));
        }

        // A CHECK reads its columns by name, and the evaluator reads a name the row does not have as NULL,
        // which passes. The copy's constraints must read the names of the view, or a write through the
        // previous edition skips them. The current names come from the columns before the change. A condition
        // over a column with a hidden name holds the id token of the column (CheckConstraintColumnRules).
        Dictionary<string, string> previousByCurrent = new(StringComparer.OrdinalIgnoreCase);
        foreach (TableColumnSchema column in table.Columns)
        {
            foreach (EditionRenamedColumn rename in renamed)
            {
                if (string.Equals(column.Id, rename.ColumnId, StringComparison.Ordinal))
                {
                    previousByCurrent[column.Name] = rename.PreviousName;
                    previousByCurrent[StoredColumnRef.Format(column.Id)] = rename.PreviousName;
                }
            }
        }

        // The new column of a type change takes the name of its old column, and the block can rename it again. A
        // CHECK reads it by its current name; in this edition the CHECK reads the old column.
        foreach (TableColumnSchema column in table.Columns)
        {
            if (hidden?.Contains(column.Id) != true || column.UsingExpression?.ReplacesColumnId is not { } replacedId)
                continue;

            string? previousName = renamed.Find(r => string.Equals(r.ColumnId, replacedId, StringComparison.Ordinal))?.PreviousName
                ?? table.Columns.Find(c => string.Equals(c.Id, replacedId, StringComparison.Ordinal))?.Name;

            if (previousName is not null && !EditionNames.IsHidden(previousName) && !EditionNames.IsHidden(column.Name))
                previousByCurrent[column.Name] = previousName;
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
    /// reach the shared schema.
    /// </summary>
    private static void Rebuild<T>(
        Dictionary<string, T> map,
        Func<T, string?> idOf,
        Action<T, string> rename,
        Dictionary<string, string> previousNames,
        HashSet<string> introduced)
    {
        List<KeyValuePair<string, T>> current = [.. map];
        map.Clear();

        foreach ((string name, T value) in current)
        {
            string id = idOf(value) ?? "";

            if (introduced.Contains(id))
                continue;

            if (previousNames.TryGetValue(id, out string? previous))
            {
                rename(value, previous);
                map[previous] = value;
                continue;
            }

            map[name] = value;
        }
    }
}
