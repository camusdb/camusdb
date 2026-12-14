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

    private readonly Dictionary<string, HashSet<string>>? introducedColumnsByTable;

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

            introducedColumnsByTable = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
            foreach (EditionIntroducedColumn column in migration.IntroducedColumns)
            {
                if (!introducedColumnsByTable.TryGetValue(column.TableId, out HashSet<string>? columns))
                    introducedColumnsByTable[column.TableId] = columns = new(StringComparer.Ordinal);

                columns.Add(column.ColumnId);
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

    /// <summary>
    /// Every edition of the database, by number, the forgotten ones included (<see cref="EditionRecord.Forgotten"/>):
    /// they keep their names reserved and their numbers taken.
    /// </summary>
    public IReadOnlyList<EditionRecord> Records { get; }

    /// <summary>The editions that <c>SHOW EDITIONS</c> lists: <see cref="Records"/> without the forgotten ones.</summary>
    internal IEnumerable<EditionRecord> Listed
    {
        get
        {
            foreach (EditionRecord record in Records)
            {
                if (!record.Forgotten)
                    yield return record;
            }
        }
    }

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

    // The records by name, built at the first lookup of a name that is not one of the live records. A database
    // keeps its retired records, and a client that keeps its selector looks one up on each request.
    private Dictionary<string, EditionRecord>? byName;

    /// <summary>
    /// The record with <paramref name="number"/>, or null. The live records are checked first; the others by a
    /// binary search of <see cref="Records"/>, which is sorted by number.
    /// </summary>
    internal EditionRecord? Find(long number)
    {
        if (Current.Number == number)
            return Current;

        if (Migrating?.Number == number)
            return Migrating;

        if (Previous?.Number == number)
            return Previous;

        int low = 0;
        int high = Records.Count - 1;

        while (low <= high)
        {
            int middle = low + ((high - low) >> 1);
            long found = Records[middle].Number;

            if (found == number)
                return Records[middle];

            if (found < number)
                low = middle + 1;
            else
                high = middle - 1;
        }

        return null;
    }

    /// <summary>
    /// The record named <paramref name="name"/>, or null. The live records are checked first; the others through a
    /// map by name, built once for this immutable object. Two threads can build the map at the same time; the maps
    /// are equal, so either one is kept.
    /// </summary>
    internal EditionRecord? Find(string name)
    {
        if (EditionNames.Comparer.Equals(Current.Name, name))
            return Current;

        if (Migrating is { } migrating && EditionNames.Comparer.Equals(migrating.Name, name))
            return migrating;

        if (Previous is { } previous && EditionNames.Comparer.Equals(previous.Name, name))
            return previous;

        Dictionary<string, EditionRecord>? map = Volatile.Read(ref byName);
        if (map is null)
        {
            map = new Dictionary<string, EditionRecord>(Records.Count, EditionNames.Comparer);
            foreach (EditionRecord record in Records)
                map.TryAdd(record.Name, record);

            Volatile.Write(ref byName, map);
        }

        return map.TryGetValue(name, out EditionRecord? named) ? named : null;
    }

    /// <summary>True when the live migration created the relation <paramref name="id"/>.</summary>
    internal bool IsIntroduced(string? id) => id is not null && introduced is not null && introduced.Contains(id);

    /// <summary>The name in the previous edition of a relation that the live migration renamed or dropped, or null.</summary>
    internal EditionRenamedRelation? RenamedRelation(string? id) =>
        id is not null && renamedById is not null && renamedById.TryGetValue(id, out EditionRenamedRelation? renamed) ? renamed : null;

    /// <summary>The previous names of the columns of table <paramref name="tableId"/> that the live migration renamed, keyed by column id, or null.</summary>
    internal IReadOnlyDictionary<string, string>? RenamedColumns(string? tableId) =>
        tableId is not null && renamedColumnsByTable is not null && renamedColumnsByTable.TryGetValue(tableId, out Dictionary<string, string>? columns) ? columns : null;

    /// <summary>The ids of the columns that the live migration added to table <paramref name="tableId"/>, a table of both editions, or null.</summary>
    internal IReadOnlySet<string>? IntroducedColumns(string? tableId) =>
        tableId is not null && introducedColumnsByTable is not null && introducedColumnsByTable.TryGetValue(tableId, out HashSet<string>? columns) ? columns : null;

    /// <summary>
    /// True when the live migration renamed, dropped or created the relation <paramref name="id"/>, or renamed,
    /// dropped or added one of its columns.
    /// </summary>
    internal bool Touches(string? id) =>
        id is not null && (IsIntroduced(id) || RenamedRelation(id) is not null
            || renamedColumnsByTable?.ContainsKey(id) == true || introducedColumnsByTable?.ContainsKey(id) == true);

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
