/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander.Time;

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>
/// The editions of one database: every <see cref="EditionRecord"/> and the lookups of the live migration.
/// Held by <c>Schema.Editions</c>, which is null for a database that never ran a migration; that database
/// has only the implicit baseline edition (<see cref="Baseline"/>).
///
/// <para><b>Immutable.</b> An edition delta builds a new object and stores it with one reference write,
/// under the schema lock. A reader without the lock reads the reference once and sees one consistent set of
/// records. A clone of the schema shares the object.</para>
///
/// <para><b>No cost without a migration.</b> Name resolution checks <see cref="Migration"/> for null, and
/// does nothing else when no migration is live.</para>
/// </summary>
public sealed class SchemaEditions
{
    private readonly Dictionary<string, EditionRenamedRelation>? renamedById;

    private readonly Dictionary<string, Dictionary<string, string>>? renamedColumnsByTable;

    private readonly HashSet<string>? introduced;

    internal SchemaEditions(IReadOnlyList<EditionRecord> records)
    {
        List<EditionRecord> sorted = [.. records];
        sorted.Sort(static (a, b) => a.Number.CompareTo(b.Number));
        Records = sorted;

        foreach (EditionRecord record in sorted)
        {
            if (record.State == EditionState.Current)
                Current = record;

            if (record.Migration is not null && record.IsMigrating)
                Migrating = record;
        }

        // During a completion no record is Current: the previous edition is Retired and the new one is
        // Completing, and requests with no edition already use the new one.
        Current ??= Migrating is { State: EditionState.Completing } ? Migrating : sorted[^1];

        if (Migrating?.Migration is { } migration)
        {
            Migration = migration;
            Previous = Find(Migrating.ParentNumber ?? 0);

            introduced = new HashSet<string>(migration.IntroducedIds, StringComparer.Ordinal);
            renamedById = new Dictionary<string, EditionRenamedRelation>(migration.RenamedRelations.Count, StringComparer.Ordinal);
            foreach (EditionRenamedRelation renamed in migration.RenamedRelations)
                renamedById[renamed.Id] = renamed;

            renamedColumnsByTable = new Dictionary<string, Dictionary<string, string>>(StringComparer.Ordinal);
            foreach (EditionRenamedColumn column in migration.RenamedColumns)
            {
                if (!renamedColumnsByTable.TryGetValue(column.TableId, out Dictionary<string, string>? columns))
                    renamedColumnsByTable[column.TableId] = columns = new(StringComparer.Ordinal);

                columns[column.ColumnId] = column.PreviousName;
            }
        }
    }

    /// <summary>The records of a database that never ran a migration: the baseline edition only.</summary>
    internal static SchemaEditions Baseline { get; } = new([BaselineRecord()]);

    private EditionBinding? noMigrationBinding;

    /// <summary>
    /// The binding of a transaction whose first statement names no edition while no migration is live: the
    /// current edition. One object for each instance, so the first statement of a transaction allocates
    /// nothing. The instance is immutable, so a race that builds two equal objects is harmless.
    /// </summary>
    internal EditionBinding NoMigrationBinding => noMigrationBinding ??= new EditionBinding(null, Current.Number);

    /// <summary>The record of the implicit edition every database starts with. The same on every node.</summary>
    internal static EditionRecord BaselineRecord() => new()
    {
        Number = 0,
        Name = EditionNames.BaselineName,
        State = EditionState.Current,
        CreatedAt = HLCTimestamp.Zero,
        StateChangedAt = HLCTimestamp.Zero,
    };

    /// <summary>Every edition of the database, by number.</summary>
    public IReadOnlyList<EditionRecord> Records { get; }

    /// <summary>
    /// The edition in state <see cref="EditionState.Current"/>. During a completion no edition is in that
    /// state; this is then the edition that completes, so requests with no edition use it.
    /// </summary>
    public EditionRecord Current { get; }

    /// <summary>The edition whose migration is live, or null.</summary>
    public EditionRecord? Migrating { get; }

    /// <summary>The edition that the live migration started from, or null when no migration is live.</summary>
    public EditionRecord? Previous { get; }

    /// <summary>The data of the live migration, or null. See <see cref="EditionMigration"/>.</summary>
    public EditionMigration? Migration { get; }

    /// <summary>The next edition number.</summary>
    internal long NextNumber => Records[^1].Number + 1;

    internal EditionRecord? Find(long number)
    {
        foreach (EditionRecord record in Records)
        {
            if (record.Number == number)
                return record;
        }

        return null;
    }

    internal EditionRecord? Find(string name)
    {
        foreach (EditionRecord record in Records)
        {
            if (EditionNames.Comparer.Equals(record.Name, name))
                return record;
        }

        return null;
    }

    /// <summary>True when the live migration created the relation <paramref name="id"/>.</summary>
    internal bool IsIntroduced(string? id) => id is not null && introduced is not null && introduced.Contains(id);

    /// <summary>The name in the previous edition of a relation that the live migration renamed or dropped, or null.</summary>
    internal EditionRenamedRelation? RenamedRelation(string? id) =>
        id is not null && renamedById is not null && renamedById.TryGetValue(id, out EditionRenamedRelation? renamed) ? renamed : null;

    /// <summary>The previous names of the columns of table <paramref name="tableId"/> that the live migration renamed, keyed by column id, or null.</summary>
    internal IReadOnlyDictionary<string, string>? RenamedColumns(string? tableId) =>
        tableId is not null && renamedColumnsByTable is not null && renamedColumnsByTable.TryGetValue(tableId, out Dictionary<string, string>? columns) ? columns : null;

    /// <summary>True when the live migration renamed, dropped or created the relation <paramref name="id"/>, or renamed one of its columns.</summary>
    internal bool Touches(string? id) =>
        id is not null && (IsIntroduced(id) || RenamedRelation(id) is not null || renamedColumnsByTable?.ContainsKey(id) == true);

    /// <summary>A copy with <paramref name="record"/> in place of the record of the same number, or added.</summary>
    internal SchemaEditions With(EditionRecord record)
    {
        List<EditionRecord> records = new(Records.Count + 1);
        bool replaced = false;

        foreach (EditionRecord existing in Records)
        {
            if (existing.Number == record.Number)
            {
                records.Add(record);
                replaced = true;
            }
            else
            {
                records.Add(existing);
            }
        }

        if (!replaced)
            records.Add(record);

        return new SchemaEditions(records);
    }
}
