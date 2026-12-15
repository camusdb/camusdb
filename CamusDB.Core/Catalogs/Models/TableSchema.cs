
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Catalogs.Models;

using System.Text.Json.Serialization;
using CamusDB.Core.Transactions;
using Kommander.Time;

/// <summary>
/// Represents the current version of the table schema.
/// </summary>
public sealed class TableSchema : IWriteShapeSource
{
    /// <summary>
    /// Unique identifier of the table. It remains immutable throughout the life of the table.
    /// </summary>
    public string? Id { get; set; }

    /// <summary>
    /// Column-layout version, used for row MVCC decoding. Incremented only on column
    /// adds, drops, and state transitions — operations that change how stored bytes are
    /// interpreted. Index DDL deliberately does NOT bump this: indexes are not part of
    /// the row encoding, so changing them requires no re-decoding of existing rows.
    /// Index changes ride the table blob (via <c>PersistSchemaTableAsync</c> /
    /// <c>TableSchema.Indexes</c>) but stay invisible to other cluster nodes until routed
    /// through <c>SchemaChangeLogEntry</c>.
    ///
    /// <para>A reader that needs the version and <see cref="Columns"/> of the same layout calls
    /// <see cref="ReadLayout"/>: two reads of the two properties can straddle a schema change.</para>
    /// </summary>
    public int Version
    {
        get => layout.Version;
        set => layout = new(value, layout.Columns, layout.NamesVersion);
    }

    /// <summary>
    /// The layout version and its columns. They are published as one reference, so a statement that
    /// runs without the schema lock reads a version together with the columns of that version.
    /// </summary>
    private volatile TableLayout layout = TableLayout.Empty;

    /// <summary>
    /// The current layout, as one object that never changes. A statement takes it when it binds the table
    /// and reads the column names and types of the table from it until its last row: after a schema change,
    /// <see cref="Columns"/> returns the columns of another layout.
    /// </summary>
    [JsonIgnore]
    internal TableLayout Layout => layout;

    /// <summary>
    /// Returns <see cref="Version"/> and the <see cref="Columns"/> of that version, read together. A row
    /// is encoded by the codec of one version from values laid out by one column list, and the two must
    /// belong to the same layout: a pair mixed from two layouts encodes the wrong number of cells.
    /// </summary>
    internal (int Version, List<TableColumnSchema>? Columns) ReadLayout()
    {
        TableLayout current = layout;
        return (current.Version, current.Columns);
    }

    /// <summary>
    /// Publishes a layout version and its columns in one step. Every schema change that moves both
    /// calls this: setting the two properties one after the other shows readers the new version with
    /// the old columns in between. Called under the schema lock.
    ///
    /// <para>The layout that it replaces stays in <see cref="SchemaHistory"/>
    /// (<see cref="KeepCurrentLayout"/>).</para>
    /// </summary>
    /// <param name="renamed">True when a column has another name in this layout than in the one before.</param>
    internal void PublishLayout(int version, List<TableColumnSchema>? columns, bool renamed = false)
    {
        KeepCurrentLayout();
        layout = new(version, columns, renamed ? version : layout.NamesVersion);
    }

    /// <summary>
    /// Adds the current layout to <see cref="SchemaHistory"/> when the list does not have it, which is so for a
    /// table loaded from storage. A running statement that bound this layout asks for it by version until its
    /// last row and needs the names of now (<see cref="TableSchemaHistory.PublishedColumns"/>). The stored
    /// record of the layout can have later names: a checkpoint that covers more than one version writes all of
    /// them with the names of its own time.
    ///
    /// <para>Called under the schema lock, before the layout is replaced. A rename calls it before it gives the
    /// past layouts the new name, so the kept layout takes the new name with the others.</para>
    /// </summary>
    internal void KeepCurrentLayout()
    {
        TableLayout current = layout;

        if (current.Columns is null || SchemaHistory?.Exists(history => history.Version == current.Version) == true)
            return;

        AppendSchemaHistory(new() { Version = current.Version, Columns = current.Columns });
    }

    /// <summary>
    /// The name of the table. It can be changed.
    /// </summary>
    public string? Name { get; set; }

    /// <summary>
    /// The key-space this relation's rows and index entries actually live under, when that is not
    /// <see cref="Id"/>. Null — the case for every ordinary table — means the two are the same.
    ///
    /// <para>They come apart when a relation's <em>contents</em> are replaced while its
    /// <em>identity</em> must survive: a materialized-view refresh builds its new contents in a fresh
    /// key-space and then adopts it, and a <c>TRUNCATE</c> adopts a fresh empty one.
    /// <see cref="Id"/> has to stay put across that,
    /// because it is the relation's <b>identity</b> — privilege grants, the views that depend on it,
    /// the result cache and the statistics are all keyed by it, and changing it would silently revoke
    /// every grant on the materialized view and orphan everything else, as though a refresh had
    /// dropped and recreated the object. It did not: the object is continuous, only its contents were
    /// replaced.</para>
    ///
    /// <para>So: use <see cref="Id"/> to talk <em>about</em> the relation, and
    /// <see cref="EffectiveStorageId"/> to read or write its rows.</para>
    /// </summary>
    public string? StorageId { get; set; }

    /// <summary>
    /// True on the object that the implicit edition view keeps under the new name of a table that a live migration
    /// renamed (<see cref="Editions.EditionView"/>). That object has the names of the new edition, and a request with
    /// no edition writes through it as the previous edition: the write computes each column with an <c>UP</c>
    /// expression and refuses a value for it (<c>ComputedColumns</c>). False on every other object. Never persisted,
    /// and a clone does not copy it.
    /// </summary>
    [JsonIgnore]
    internal bool WritesAsPreviousEdition { get; set; }

    /// <summary>The key-space to read and write this relation's rows and index entries under.</summary>
    [JsonIgnore]
    public string EffectiveStorageId => string.IsNullOrEmpty(StorageId) ? Id ?? "" : StorageId;

    /// <summary>
    /// Advances every time this relation's contents are replaced wholesale — a materialized-view
    /// refresh, or a <c>TRUNCATE</c>. Zero on a relation whose contents were never replaced.
    ///
    /// <para>Identity cannot double as a contents version. <see cref="Id"/> deliberately survives a
    /// refresh so grants and dependencies survive with it, and <see cref="Version"/> describes the row
    /// <em>encoding</em>, which a contents swap does not change — so after a swap every field a cache
    /// or a plan would key on looks exactly as it did before, while the rows underneath are entirely
    /// different ones in a different key-space. This is the field that differs, and it is what lets
    /// anything holding a result computed from the old contents notice.</para>
    /// </summary>
    public long ContentsGeneration { get; set; }

    /// <summary>
    /// The HLC timestamp at which the current <see cref="StorageId"/> generation became valid, or
    /// null on a relation whose contents were never replaced.
    ///
    /// <para>It is minted only after the exclusive fence over the whole old row key-space is held,
    /// so no write into the previous generation can commit after it. That makes it a true
    /// linearization cut for the contents, which is what lets a time-travel read decide honestly
    /// whether it can be answered: a snapshot at or after the cut reads the current generation, and
    /// a snapshot before it names rows that live in a key-space the live schema can no longer
    /// locate. The latter is rejected rather than answered with zero rows.</para>
    /// </summary>
    public HLCTimestamp? ContentsValidFrom { get; set; }

    /// <summary>
    /// Advances on <b>every</b> replicated change to this relation's metadata — columns, indexes,
    /// constraints, settings, comment, name, contents.
    ///
    /// <para>It exists so an operation that reads a relation's definition, works for a while, and then
    /// writes a definition derived from what it read can tell whether anything moved underneath it.
    /// A materialized-view refresh is exactly that shape: it copies the column and index layout when
    /// it starts staging, rebuilds for as long as that takes, and then publishes. Without a generation
    /// to compare, an index created during the rebuild is silently erased by the publish — the copy it
    /// writes back predates the index.</para>
    ///
    /// <para>Bumped in one place (the schema-delta dispatcher) rather than in each apply arm, because
    /// the value of this field is that it cannot be forgotten: an arm that failed to bump it would
    /// reintroduce precisely the lost-update it exists to prevent.</para>
    /// </summary>
    public long MetadataGeneration { get; set; }

    private long writeShapeChangedAt;

    /// <summary>
    /// The write-shape epoch of the last change that added a write obligation to this table on this
    /// node: an index that started to take entries, a foreign key that became enforced on either
    /// side, a CHECK or NOT NULL constraint. A transaction that wrote the table under an earlier
    /// epoch is refused at commit (<see cref="KvTransaction.TryEnterCommit"/>).
    ///
    /// <para><b>Node-local and in memory only.</b> It orders this node's statements against this
    /// node's applies, so it is neither persisted nor replicated, and it restarts at zero on load.
    /// That is safe: no transaction of this process can hold a pin from before the load.</para>
    ///
    /// <para>Stamped only by <see cref="WriteShapeClock"/>, which also defines the order of the
    /// stamp and the published epoch. <c>long.MaxValue</c> marks an instance that the node replaced
    /// with a reloaded one; a pin on it can never be valid again.</para>
    /// </summary>
    [JsonIgnore]
    public long WriteShapeChangedAt => Volatile.Read(ref writeShapeChangedAt);

    /// <summary>Name shown by a commit that the write-shape fence refused.</summary>
    string? IWriteShapeSource.WriteShapeName => Name;

    /// <summary>Sets <see cref="WriteShapeChangedAt"/>. Only <see cref="WriteShapeClock"/> calls it.</summary>
    internal void StampWriteShapeChange(long epoch) => Volatile.Write(ref writeShapeChangedAt, epoch);

    /// <summary>
    /// The list of columns that make up the table.
    ///
    /// <para>Statements iterate this list without the schema lock, and a layout in
    /// <see cref="SchemaHistory"/> can hold the same list. A schema change never edits a published list:
    /// it publishes a new one, with <see cref="PublishLayout"/> when the version moves too.</para>
    /// </summary>
    public List<TableColumnSchema>? Columns
    {
        get => layout.Columns;
        set => layout = new(layout.Version, value, layout.NamesVersion);
    }

    /// <summary>
    /// Index definitions replicated alongside this table schema. Each entry carries an
    /// immutable <c>Id</c> and <c>ColumnIds</c>; column names are resolved at table-open
    /// time. Null for tables that have not yet been migrated from the legacy
    /// <c>SystemSchema.Indexes</c> storage; <c>LoadMetaAsync</c> populates this in-memory
    /// on load and persists it on the next DDL write.
    ///
    /// <para>Statements, descriptor builds and checkpoint writes read this list without the schema
    /// lock, and other table schemas may share it. A schema change never edits a published list: it
    /// publishes a new one through <see cref="ChangeIndexes"/> or one of the helpers built on it. A
    /// reader that took the list keeps a list that no longer changes.</para>
    ///
    /// <para>The list holds each index name one time, with letter case ignored, because every lookup of
    /// an index by name ignores letter case. The schema changes keep that rule. A list that an earlier
    /// version stored can break it: CREATE TABLE accepted two inline keys whose names differ only in
    /// letter case. The table descriptor kept only the later definition, so writes maintained only that
    /// one, and the earlier one has no entries for the rows of the table. The setter, which every
    /// checkpoint load, every checkpoint write and every replay of a CREATE TABLE delta goes through,
    /// removes the earlier definition. Each node reads the same stored list, so each node removes the
    /// same definition, and the next checkpoint write of the table stores the list without it.
    /// <see cref="TakeRemovedIndexNameCollisions"/> returns what was removed, for a warning.</para>
    /// </summary>
    public List<TableIndexSchema>? Indexes
    {
        get => Volatile.Read(ref indexes);
        set
        {
            List<TableIndexSchema>? kept = WithoutIndexNameCollisions(value, out List<TableIndexSchema>? removed);

            if (removed is not null)
                Volatile.Write(ref removedIndexNameCollisions, removed);

            Volatile.Write(ref indexes, kept);
        }
    }

    private List<TableIndexSchema>? indexes;

    private List<TableIndexSchema>? removedIndexNameCollisions;

    /// <summary>
    /// The index definitions that the <see cref="Indexes"/> setter removed because a later definition in
    /// the same list has the same name with letter case ignored, or null. Clears the record, so the caller
    /// that logs it logs it one time. Not stored.
    /// </summary>
    internal List<TableIndexSchema>? TakeRemovedIndexNameCollisions() =>
        Interlocked.Exchange(ref removedIndexNameCollisions, null);

    /// <summary>
    /// <paramref name="list"/> without each definition whose name, with letter case ignored, occurs again
    /// later in the list. Returns <paramref name="list"/> itself, with no allocation, when no name occurs
    /// twice. The quadratic scan has no allocation, and an index list is short.
    /// </summary>
    private static List<TableIndexSchema>? WithoutIndexNameCollisions(List<TableIndexSchema>? list, out List<TableIndexSchema>? removed)
    {
        removed = null;

        if (list is null || list.Count < 2)
            return list;

        List<TableIndexSchema>? kept = null;

        for (int i = 0; i < list.Count; i++)
        {
            bool hiddenByLater = false;

            for (int j = i + 1; j < list.Count; j++)
            {
                if (string.Equals(list[i].Name, list[j].Name, StringComparison.OrdinalIgnoreCase))
                {
                    hiddenByLater = true;
                    break;
                }
            }

            if (!hiddenByLater)
            {
                kept?.Add(list[i]);
                continue;
            }

            if (kept is null)
            {
                kept = new List<TableIndexSchema>(list.Count - 1);
                for (int k = 0; k < i; k++)
                    kept.Add(list[k]);
            }

            (removed ??= []).Add(list[i]);
        }

        return kept ?? list;
    }

    /// <summary>
    /// Publishes the index list that <paramref name="change"/> builds from the current one.
    /// <paramref name="change"/> must return a new list, or the list it was given to leave the
    /// list as it is. It must not edit the list it was given.
    ///
    /// <para>The schema apply calls this under the schema lock, and the index build of a table
    /// created in the same transaction calls it under the system-schema semaphore. Publishing by
    /// compare-and-swap keeps a change from either path when they meet: the one that loses calls
    /// <paramref name="change"/> again on the newer list, so <paramref name="change"/> must have no
    /// side effects.</para>
    /// </summary>
    internal void ChangeIndexes(Func<List<TableIndexSchema>?, List<TableIndexSchema>?> change)
    {
        while (true)
        {
            List<TableIndexSchema>? seen = Volatile.Read(ref indexes);
            List<TableIndexSchema>? next = change(seen);

            if (ReferenceEquals(next, seen))
                return;

            if (ReferenceEquals(Interlocked.CompareExchange(ref indexes, next, seen), seen))
                return;
        }
    }

    /// <summary>
    /// Publishes a copy of the index list with <paramref name="index"/> at its end, after it drops
    /// the entries <paramref name="replaces"/> matches.
    /// </summary>
    internal void AddIndex(TableIndexSchema index, Predicate<TableIndexSchema>? replaces = null)
    {
        ChangeIndexes(seen =>
        {
            List<TableIndexSchema> next = new((seen?.Count ?? 0) + 1);

            if (seen is not null)
            {
                foreach (TableIndexSchema existing in seen)
                {
                    if (replaces is null || !replaces(existing))
                        next.Add(existing);
                }
            }

            next.Add(index);
            return next;
        });
    }

    /// <summary>
    /// Publishes a copy of the index list without the entries <paramref name="match"/> matches.
    /// Leaves the list as it is when no entry matches.
    /// </summary>
    internal void RemoveIndexes(Predicate<TableIndexSchema> match)
    {
        ChangeIndexes(seen =>
        {
            if (seen is null || !seen.Exists(match))
                return seen;

            List<TableIndexSchema> next = new(seen.Count);
            foreach (TableIndexSchema existing in seen)
            {
                if (!match(existing))
                    next.Add(existing);
            }

            return next;
        });
    }

    /// <summary>
    /// Publishes a copy of the index list in which every entry <paramref name="match"/> matches is
    /// replaced by what <paramref name="replace"/> returns for it. Leaves the list as it is when no
    /// entry matches. Returns whether an entry matched.
    /// </summary>
    internal bool ReplaceIndexes(Predicate<TableIndexSchema> match, Func<TableIndexSchema, TableIndexSchema> replace)
    {
        bool matched = false;

        ChangeIndexes(seen =>
        {
            matched = false;

            if (seen is null)
                return seen;

            List<TableIndexSchema>? next = null;

            for (int i = 0; i < seen.Count; i++)
            {
                if (!match(seen[i]))
                    continue;

                next ??= [.. seen];
                next[i] = replace(seen[i]);
                matched = true;
            }

            return next ?? seen;
        });

        return matched;
    }

    /// <summary>
    /// CHECK constraints defined on this table (both column-level — desugared to table-level
    /// at create time — and explicit table-level constraints). Null for tables that have no
    /// check constraints. Does not bump <c>Version</c> when constraints change (checks do not
    /// affect row encoding), matching the precedent set by <c>Indexes</c>.
    /// </summary>
    public List<CheckConstraintSchema>? CheckConstraints { get; set; }

    /// <summary>
    /// Foreign keys that this table owns — the constraints in which it is the referencing (child)
    /// table. Null for a table with none. The referenced (parent) table records nothing, so a
    /// constraint change touches only this table; the reverse direction is answered in memory by
    /// <see cref="ForeignKeyGraph"/>. Like <c>Indexes</c> and <c>CheckConstraints</c> it rides the table
    /// blob and does <b>not</b> bump <c>Version</c>: a constraint does not affect row encoding.
    /// </summary>
    public List<ForeignKeySchema>? ForeignKeys { get; set; }

    /// <summary>
    /// Row triggers on this table (<c>CREATE TRIGGER</c>), in creation order, which is also the firing
    /// order. Null for a table with none, so a DML statement on such a table pays one null check. Like
    /// the constraint lists it rides the table blob and does <b>not</b> bump <c>Version</c>: a trigger
    /// does not affect row encoding. The list is replaced, never edited in place, so a statement that
    /// read it keeps a consistent list. See <see cref="TriggerDefinition"/>.
    /// </summary>
    public List<TriggerDefinition>? Triggers { get; set; }

    /// <summary>
    /// Table storage parameters (<c>ALTER TABLE t SET (key = value)</c>). A free-form string→string bag
    /// so new settings need no schema-model change. Like <c>Indexes</c> / <c>CheckConstraints</c> it
    /// rides the table blob and does <b>not</b> bump <c>Version</c> — settings do not affect row
    /// encoding. Null for tables that have never set one (all defaults). Currently the only recognized
    /// key is <c>sql_stats_automatic_collection_enabled</c>.
    /// </summary>
    public Dictionary<string, string>? Settings { get; set; }

    /// <summary>
    /// Whether the automatic-analyze scheduler may collect statistics for this table
    /// (<c>sql_stats_automatic_collection_enabled</c>). Default <c>true</c> (absent ⇒ enabled). Gates
    /// only the background scheduler; a manual <c>ANALYZE TABLE</c> always runs regardless.
    /// </summary>
    [JsonIgnore]
    public bool AutoStatsCollectionEnabled =>
        Settings is null ||
        !Settings.TryGetValue(SqlStatsAutomaticCollectionEnabledKey, out string? value) ||
        !string.Equals(value, "false", StringComparison.OrdinalIgnoreCase);

    /// <summary>The one recognized storage-parameter key: per-table auto-analyze opt-out.</summary>
    public const string SqlStatsAutomaticCollectionEnabledKey = "sql_stats_automatic_collection_enabled";

    /// <summary>
    /// Free-text description attached to the table via <c>COMMENT ON TABLE</c> or an inline
    /// <c>) COMMENT '…'</c> on <c>CREATE TABLE</c>. Null means no comment; an empty string is a
    /// comment that is present but empty (<c>IS ''</c>), and the two are deliberately
    /// distinguishable — <c>SHOW CREATE TABLE</c> omits the clause entirely for null. Like
    /// <c>Indexes</c> / <c>CheckConstraints</c> / <c>Settings</c> it rides the table blob and does
    /// <b>not</b> bump <c>Version</c>: comments do not affect row encoding.
    /// </summary>
    public string? Comment { get; set; }

    /// <summary>
    /// Whether this relation is an ordinary table or a materialized view. Absent/<c>Table</c> for
    /// every relation created before this field existed. Like <c>Indexes</c> / <c>CheckConstraints</c>
    /// / <c>Settings</c> / <c>Comment</c> it rides the table blob and does <b>not</b> bump
    /// <see cref="Version"/>: what a relation is called does not change how its rows are encoded.
    /// </summary>
    public RelationKind Kind { get; set; }

    /// <summary>
    /// The query that populates this relation, for a materialized view; null for an ordinary table.
    /// Does not bump <see cref="Version"/>, for the same reason as <see cref="Kind"/>.
    /// </summary>
    public ViewDefinition? ViewDefinition { get; set; }

    /// <summary>
    /// Whether a materialized view holds data. False for one created <c>WITH NO DATA</c> and never
    /// refreshed. Always true (and meaningless) for an ordinary table.
    ///
    /// <para>Reading an unpopulated materialized view is an <i>error</i>, not an empty result. An
    /// empty result would make a forgotten <c>REFRESH</c> indistinguishable from a correct empty
    /// answer, which is precisely the failure PostgreSQL added its own error for.</para>
    /// </summary>
    public bool IsPopulated { get; set; }

    /// <summary>
    /// HLC of the snapshot the last successful <c>REFRESH</c> read its source at — not the wall time
    /// the refresh finished. This is the timestamp the contents are consistent as of, so it is the
    /// only value that answers "how stale is this materialized view", and it is reported by
    /// <c>SHOW MATERIALIZED VIEWS</c>. Null when never refreshed.
    /// </summary>
    public HLCTimestamp? RefreshedAt { get; set; }

    /// <summary>Convenience predicate for the many call sites that only care whether DML and
    /// <c>REFRESH</c> apply.</summary>
    [JsonIgnore]
    public bool IsMaterializedView => Kind == RelationKind.MaterializedView;

    /// <summary>
    /// The column layouts this table has had, the current one included, as far as they are held in
    /// memory. Null on a table loaded from storage until a layout is fetched through
    /// <see cref="SchemaHistoryLoader"/>.
    ///
    /// <para>Statements iterate this list without the schema lock, so a list that a shared table
    /// schema holds is never changed in place. A layout is added with
    /// <see cref="AppendSchemaHistory"/>, which publishes a new list.</para>
    /// </summary>
    public List<TableSchemaHistory>? SchemaHistory
    {
        get => Volatile.Read(ref schemaHistory);
        set => Volatile.Write(ref schemaHistory, value);
    }

    private List<TableSchemaHistory>? schemaHistory;

    /// <summary>
    /// Adds a layout to <see cref="SchemaHistory"/> by publishing a copy of the list with the layout
    /// at its end. A statement that iterates the list it read keeps a list that no longer changes.
    ///
    /// <para>A schema change calls this under the schema lock while a lazy load in
    /// <see cref="GetSchemaHistoryAsync"/> may publish under its own semaphore. Both publish by
    /// compare-and-swap and build again from the newer list when they lose, so neither drops the
    /// layout the other added.</para>
    /// </summary>
    internal void AppendSchemaHistory(TableSchemaHistory layout)
    {
        while (true)
        {
            List<TableSchemaHistory>? seen = Volatile.Read(ref schemaHistory);

            List<TableSchemaHistory> next = new((seen?.Count ?? 0) + 1);
            if (seen is not null)
                next.AddRange(seen);
            next.Add(layout);

            if (ReferenceEquals(Interlocked.CompareExchange(ref schemaHistory, next, seen), seen))
                return;
        }
    }

    /// <summary>
    /// Fetches one past layout from storage by version. Null on a table whose every layout is in
    /// <see cref="SchemaHistory"/>.
    /// </summary>
    [JsonIgnore]
    public Func<HLCTimestamp, int, ValueTask<TableSchemaHistory?>>? SchemaHistoryLoader { get; set; }

    /// <summary>
    /// Memoized wrapper for the current-version case of <see cref="GetSchemaHistory"/> /
    /// <see cref="GetSchemaHistoryAsync"/>: both used to allocate a fresh <see cref="TableSchemaHistory"/>
    /// per call, and mutation decode paths call them once (or twice) per row. The cache is validated by
    /// value (<see cref="Version"/>) and by list identity (<see cref="Columns"/>) on every read, so a DDL
    /// that bumps the version or swaps the column list naturally invalidates it. The wrapper shares the
    /// live <see cref="Columns"/> list exactly as the per-call allocation did — no ownership change.
    /// A benign race may build two identical instances; the field write is an atomic reference store.
    /// </summary>
    private TableSchemaHistory? currentVersionHistory;

    /// <summary>
    /// Serializes lazy schema-history loads so concurrent decoders (parallel scan workers)
    /// requesting the same missing version perform one KV read. A schema change does not take this
    /// semaphore: it adds its layout through <see cref="AppendSchemaHistory"/>, and the load publishes
    /// by compare-and-swap for that reason.
    /// </summary>
    private readonly SemaphoreSlim historyLoadSemaphore = new(1, 1);

    private TableSchemaHistory GetCurrentVersionHistory(TableLayout current)
    {
        TableSchemaHistory? cached = currentVersionHistory;
        if (cached is not null && cached.Version == current.Version && ReferenceEquals(cached.Columns, current.Columns))
            return cached;

        cached = new() { Version = current.Version, Columns = current.Columns };
        currentVersionHistory = cached;
        return cached;
    }

    public TableSchemaHistory GetSchemaHistory(int version)
    {
        // One read of the pair: a version taken with the columns of another layout would be handed out,
        // and cached by callers, as the layout of that version.
        TableLayout current = layout;
        if (version == current.Version && current.Columns is not null)
            return GetCurrentVersionHistory(current);

        // One read of the list reference: a published list is never changed in place.
        List<TableSchemaHistory>? snapshot = SchemaHistory;
        if (snapshot is not null)
        {
            foreach (TableSchemaHistory history in snapshot)
            {
                if (history.Version == version)
                    return history;
            }
        }

        if (SchemaHistoryLoader is not null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Schema history for table '{Name}' version {version} requires asynchronous loading"
            );

        throw new CamusDBException(
            CamusDBErrorCodes.SystemSpaceCorrupt,
            $"Missing schema history for table '{Name}' version {version}"
        );
    }

    /// <summary>How long a read waits for a layout that another node already writes rows with.</summary>
    private const int NewerLayoutWaitMs = 2_000;

    /// <summary>
    /// Returns the layout <paramref name="version"/>: the current one, a past one in memory, or a past one read from
    /// storage.
    ///
    /// <para><b>A row can be ahead of this node.</b> A node writes rows with a new layout as soon as it applied the
    /// schema change. Another node can read such a row some milliseconds before it applies the same change, and the
    /// history key of the layout is written only after the change. So a version above the current one is not a missing
    /// record: the read asks again until the layout arrives in memory or in storage, for up to
    /// <see cref="NewerLayoutWaitMs"/>. After that it fails with the retryable
    /// <see cref="CamusDBErrorCodes.TransactionMustRetry"/>. <see cref="CamusDBErrorCodes.SchemaCatchingUp"/> would
    /// be wrong, because the executor runs a statement again inside its transaction for that code, and this read can
    /// be in the middle of a write.</para>
    ///
    /// <para>A version that is not above the current one and has no record is a damaged catalog.</para>
    /// </summary>
    public async ValueTask<TableSchemaHistory> GetSchemaHistoryAsync(HLCTimestamp txId, int version)
    {
        // The common case, checked here because a write asks for the layout of each row.
        TableLayout current = layout;
        if (version == current.Version && current.Columns is not null)
            return GetCurrentVersionHistory(current);

        if (await FindSchemaHistoryAsync(txId, version).ConfigureAwait(false) is { } found)
            return found;

        // The view of an edition is a copy that no later change moves, so for it only storage can give the layout.
        if (version > layout.Version && SchemaHistoryLoader is not null)
        {
            long deadline = Environment.TickCount64 + NewerLayoutWaitMs;
            int delayMs = 5;

            while (Environment.TickCount64 < deadline)
            {
                await Task.Delay(delayMs).ConfigureAwait(false);
                delayMs = Math.Min(delayMs * 2, 100);

                if (await FindSchemaHistoryAsync(txId, version).ConfigureAwait(false) is { } arrived)
                    return arrived;
            }

            throw new CamusDBException(
                CamusDBErrorCodes.TransactionMustRetry,
                $"A row of table '{Name}' was written with schema version {version}, which this node has not applied yet " +
                $"(it has version {layout.Version}); retry the transaction from BEGIN");
        }

        throw new CamusDBException(
            CamusDBErrorCodes.SystemSpaceCorrupt,
            $"Missing schema history for table '{Name}' version {version}"
        );
    }

    /// <summary>One attempt of <see cref="GetSchemaHistoryAsync"/>; null when neither memory nor storage has the layout.</summary>
    private async ValueTask<TableSchemaHistory?> FindSchemaHistoryAsync(HLCTimestamp txId, int version)
    {
        TableLayout current = layout;
        if (version == current.Version && current.Columns is not null)
            return GetCurrentVersionHistory(current);

        // Read a local snapshot of the list reference: a published list is never changed in place,
        // so iterating a snapshot is safe while a load or a schema change publishes another list.
        List<TableSchemaHistory>? snapshot = SchemaHistory;
        if (snapshot is not null)
        {
            foreach (TableSchemaHistory history in snapshot)
            {
                if (history.Version == version)
                    return history;
            }
        }

        // Parallel scan decoders can request the same missing version at once; serialize the
        // load so the KV read happens once and the list update is a single atomic swap.
        await historyLoadSemaphore.WaitAsync().ConfigureAwait(false);
        try
        {
            snapshot = SchemaHistory;
            if (snapshot is not null)
            {
                foreach (TableSchemaHistory history in snapshot)
                {
                    if (history.Version == version)
                        return history;
                }
            }

            TableSchemaHistory? loaded = SchemaHistoryLoader is not null
                ? await SchemaHistoryLoader(txId, version).ConfigureAwait(false)
                : null;

            if (loaded is not null)
            {
                // The stored layout keeps the names its columns had when the version was recorded;
                // the decoder needs the names they have now (see TableSchemaHistory.TakeCurrentNames).
                List<TableColumnSchema>? labeledWith = Columns;
                loaded.TakeCurrentNames(labeledWith);

                // Readers outside the semaphore may be iterating the current list, so publish a new
                // sorted list. A schema change can publish its own layout while this one loads; the
                // swap then fails and the list is built again from the newer one.
                while (true)
                {
                    List<TableSchemaHistory> next = snapshot is null ? new(1) : new(snapshot);
                    next.Add(loaded);
                    next.Sort(static (a, b) => a.Version.CompareTo(b.Version));

                    if (ReferenceEquals(Interlocked.CompareExchange(ref schemaHistory, next, snapshot), snapshot))
                        break;

                    snapshot = Volatile.Read(ref schemaHistory);

                    // A list set whole by a contents swap may already hold this version.
                    if (snapshot is not null && snapshot.Exists(history => history.Version == version))
                        break;
                }

                // A rename relabels the layouts in the list under the schema lock, not under this
                // semaphore, so a rename that ran while this layout was loading can miss it. Every DDL
                // publishes a new Columns list, so a changed reference shows that the names may have
                // moved; relabeling is idempotent. A rename publishes its columns, then appends its
                // layout to the list by compare-and-swap, then relabels the list again. So either this
                // check sees the new columns or the rename sees this layout.
                while (!ReferenceEquals(labeledWith, Columns))
                {
                    labeledWith = Columns;
                    loaded.TakeCurrentNames(labeledWith);
                }

                return loaded;
            }
        }
        finally
        {
            historyLoadSemaphore.Release();
        }

        return null;
    }
}
