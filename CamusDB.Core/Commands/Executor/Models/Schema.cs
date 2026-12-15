
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics.CodeAnalysis;
using CamusDB.Core.Catalogs.Models;

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// In-memory schema of a single database: the monotonic version counter and the live table
/// set. This is the local materialization of the replicated state machine — it is advanced
/// by <c>SchemaDeltaApplier.ApplySchemaDelta</c> as committed <see cref="Catalogs.Models.SchemaChangeLogEntry"/>
/// deltas are applied. See the architecture documentation.
/// </summary>
public sealed class Schema : IDisposable
{
    public Schema()
    {
        ProcedureCatalog = new CamusDB.Core.Extensions.Inline.InlineProcedureCatalog(FunctionCatalog);
    }

    /// <summary>Monotonic per-database schema version. Bumped by each applied delta.</summary>
    public long SchemaVersion { get; set; }

    /// <summary>
    /// The change set of an explicit transaction that the schema log announced and did not yet publish
    /// or abort, or null. Written only by the schema apply, under <see cref="Semaphore"/>, and by the
    /// schema load. While it is set, the apply refuses every other schema change of the database. See
    /// <see cref="Catalogs.Models.PendingSchemaChangeSet"/>.
    /// </summary>
    public Catalogs.Models.PendingSchemaChangeSet? PendingChangeSet
    {
        get => Volatile.Read(ref pendingChangeSet);
        set => Volatile.Write(ref pendingChangeSet, value);
    }

    private Catalogs.Models.PendingSchemaChangeSet? pendingChangeSet;

    /// <summary>
    /// The committed deltas this node applied as refusals (see
    /// <see cref="Catalogs.Apply.SchemaDeltaRefusedException"/>), keyed by the version each consumed.
    /// In memory only and bounded: the one reader is the proposer of the refused entry, right after its
    /// own apply ran, and a replay after a restart records the same refusals again.
    /// </summary>
    private readonly SortedList<long, SchemaDeltaRefusal> refusals = new();

    /// <summary>How many refusals are remembered. Old ones are only ever asked about by a re-delivery.</summary>
    private const int MaxRememberedRefusals = 256;

    /// <summary>Records that <paramref name="entry"/> was applied as a refusal.</summary>
    internal void RecordRefusal(SchemaChangeLogEntry entry, string code, string message)
    {
        lock (refusals)
        {
            refusals[entry.ToVersion] = new SchemaDeltaRefusal(entry.Op, entry.Payload, code, message);

            while (refusals.Count > MaxRememberedRefusals)
                refusals.RemoveAt(0);
        }
    }

    /// <summary>
    /// The refusal recorded for <paramref name="entry"/>, or null when it was not refused. Matched on
    /// the op and the payload as well as the version, so a different delta that claims the same version
    /// — two nodes proposing against one base — is not mistaken for the refused one.
    /// </summary>
    internal SchemaDeltaRefusal? FindRefusal(SchemaChangeLogEntry entry)
    {
        lock (refusals)
        {
            return refusals.TryGetValue(entry.ToVersion, out SchemaDeltaRefusal? refusal)
                && refusal.Op == entry.Op
                && refusal.Payload.AsSpan().SequenceEqual(entry.Payload)
                    ? refusal
                    : null;
        }
    }

    /// <summary>
    /// Live tables keyed by name. Renaming swaps the key; the table's immutable Id is unchanged.
    /// The comparer is <see cref="StringComparer.OrdinalIgnoreCase"/> so table names match
    /// case-insensitively regardless of the case the user wrote in SQL, while the stored
    /// <see cref="TableSchema.Name"/> preserves the original case the table was created with.
    /// </summary>
    public Dictionary<string, TableSchema> Tables
    {
        get => tables;
        set
        {
            tables = value;
            // Replaced wholesale — a load or a reload — so nothing kept the reverse edges current.
            ResetViewDependencyIndex();
        }
    }

    private Dictionary<string, TableSchema> tables = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Live non-materialized views keyed by name, with the same case-insensitive comparer and the
    /// same rename-swaps-the-key rule as <see cref="Tables"/>.
    ///
    /// <para>Materialized views are deliberately <b>not</b> here — they are real relations and live
    /// in <see cref="Tables"/> with <c>Kind == RelationKind.MaterializedView</c>. Consequently this
    /// map alone never answers "does this name exist"; use
    /// <see cref="RequireRelationNameAvailable"/> or <see cref="TryResolveRelation"/>, which consult
    /// both.</para>
    /// </summary>
    public Dictionary<string, ViewSchema> Views
    {
        get => views;
        set
        {
            views = value;
            ResetViewDependencyIndex();
        }
    }

    private Dictionary<string, ViewSchema> views = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Live sequences keyed by name, with the same case-insensitive comparer and the same
    /// rename-swaps-the-key rule as <see cref="Tables"/>.
    ///
    /// <para>Sequences share the relation namespace with tables and views, as they do in PostgreSQL,
    /// so <see cref="RequireRelationNameAvailable"/> consults this map too. They are <b>not</b>
    /// relations for any other purpose: nothing selects from a sequence, and
    /// <see cref="TryResolveRelation"/> deliberately does not return one.</para>
    /// </summary>
    public Dictionary<string, SequenceSchema> Sequences { get; set; } = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// The C# extensions installed in this database (<c>CREATE EXTENSION</c>), with the per-node
    /// resolution of their members. Owned by this schema instance and never replaced; its content is
    /// published as immutable snapshots. See <see cref="CamusDB.Core.Extensions.InstalledExtensionCatalog"/>.
    /// </summary>
    internal CamusDB.Core.Extensions.InstalledExtensionCatalog ExtensionCatalog { get; } = new();

    /// <summary>The installed extensions keyed by name (case-insensitive). An immutable snapshot.</summary>
    public IReadOnlyDictionary<string, ExtensionDefinition> Extensions => ExtensionCatalog.Installed;

    /// <summary>
    /// The inline SQL functions of this database (<c>CREATE FUNCTION ... LANGUAGE csharp</c>), with the
    /// per-node bindings that run them. Owned by this schema instance and never replaced; its content is
    /// published as immutable snapshots. See <see cref="CamusDB.Core.Extensions.Inline.InlineFunctionCatalog"/>.
    /// </summary>
    internal CamusDB.Core.Extensions.Inline.InlineFunctionCatalog FunctionCatalog { get; } = new();

    /// <summary>The inline functions keyed by name (case-insensitive). An immutable snapshot.</summary>
    public IReadOnlyDictionary<string, InlineFunctionDefinition> Functions => FunctionCatalog.Functions;

    /// <summary>
    /// The inline procedures of this database (<c>CREATE PROCEDURE ... LANGUAGE csharp</c>), with the
    /// per-node bindings that run them. Owned by this schema instance and never replaced; its content is
    /// published as immutable snapshots. Apart from <see cref="FunctionCatalog"/>, so no function lookup can
    /// reach a procedure. See <see cref="CamusDB.Core.Extensions.Inline.InlineProcedureCatalog"/>.
    /// </summary>
    internal CamusDB.Core.Extensions.Inline.InlineProcedureCatalog ProcedureCatalog { get; }

    /// <summary>The inline procedures keyed by name (case-insensitive). An immutable snapshot.</summary>
    public IReadOnlyDictionary<string, InlineProcedureDefinition> Procedures => ProcedureCatalog.Procedures;

    /// <summary>
    /// The schema editions of this database, or null for a database that never ran a migration (its only
    /// edition is the implicit baseline). An immutable object: an edition delta replaces it under the schema
    /// lock, and a clone of the schema shares it. See <see cref="CamusDB.Core.Catalogs.Editions.SchemaEditions"/>.
    ///
    /// <para>The maps of this schema (<see cref="Tables"/>, <see cref="Views"/>, <see cref="Sequences"/>)
    /// always describe the newest edition. While a migration is live, the previous edition is these maps plus
    /// the data of <c>Editions.Migration</c>.</para>
    /// </summary>
    public CamusDB.Core.Catalogs.Editions.SchemaEditions? Editions
    {
        get => Volatile.Read(ref editions);
        set
        {
            if (value?.Migration is not null)
                CamusDB.Core.Catalogs.Editions.EditionScope.NoteMigration();

            Volatile.Write(ref editions, value);
        }
    }

    private CamusDB.Core.Catalogs.Editions.SchemaEditions? editions;

    /// <summary>
    /// One value that changes whenever the set of functions a statement of this database can call
    /// changes: the installed extensions or the inline functions. The result cache, the bound-query
    /// cache and the plan cache key on it, so none serves work that an older function set computed.
    ///
    /// <para>0 while the database has no extension and no inline function, so the caches key exactly as
    /// they did before either existed. Otherwise it is the schema version of the last change to either
    /// set, which only grows. The version of a change that emptied one set counts too: the value must
    /// move when the last extension is dropped while a function stays, and the other way round. Going
    /// back to 0 when both are empty is safe, because a result computed then used neither.</para>
    /// </summary>
    internal long CallableStamp =>
        ExtensionCatalog.Stamp == 0 && FunctionCatalog.Stamp == 0
            ? 0
            : Math.Max(ExtensionCatalog.LastPublished, FunctionCatalog.LastPublished);


    // Published as one finished dictionary that is never mutated after publication, for the same
    // reason relationNamesById is: the map it indexes is mutated in place by an applying delta,
    // and enumerating one while it is being written throws.
    private volatile Dictionary<string, SequenceSchema>? sequencesById;

    /// <summary>
    /// Finds a sequence by its immutable id. Used where a name would be the wrong key: a column
    /// default records the id, and a rename must not break it.
    /// </summary>
    /// <remarks>
    /// <para>Answered from a published index rather than by walking <see cref="Sequences"/>. The
    /// walk is on the insert path — every statement with a sequence-backed default resolves every
    /// such default by id before it can reserve — so it made each identity table's inserts slower
    /// in proportion to how many <em>unrelated</em> sequences the database held.</para>
    ///
    /// <para>Walking the live map was also a read of a dictionary that a concurrent schema delta
    /// may be mutating in place. The index removes both problems at once, which is why it is a
    /// published snapshot and not a lock.</para>
    /// </remarks>
    public SequenceSchema? FindSequenceById(string sequenceId)
    {
        Dictionary<string, SequenceSchema>? index = sequencesById;

        if (index is null)
        {
            index = BuildSequenceIdIndexDefensively();
            sequencesById = index;
        }

        return index.TryGetValue(sequenceId, out SequenceSchema? sequence) ? sequence : null;
    }

    /// <summary>
    /// Re-indexes sequence ids. Must be called while holding <see cref="Semaphore"/>, with
    /// <see cref="Sequences"/> in its final post-mutation state — the same contract
    /// <see cref="RebuildRelationNameIndex"/> has, and it is rebuilt from the same places.
    /// </summary>
    public void RebuildSequenceIdIndex()
    {
        Dictionary<string, SequenceSchema> index = new(Sequences.Count, StringComparer.Ordinal);

        foreach ((string name, SequenceSchema sequence) in Sequences)
        {
            // See newEditionNames: the sequence under its previous name answers for the id.
            if (sequence.Id is { Length: > 0 } id && (!index.ContainsKey(id) || !IsOfTheNewEdition(name)))
                index[id] = sequence;
        }

        sequencesById = index;
    }

    private Dictionary<string, SequenceSchema> BuildSequenceIdIndexDefensively()
    {
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                RebuildSequenceIdIndex();
                return sequencesById!;
            }
            catch (InvalidOperationException) when (attempt < 2)
            {
                // A delta mutated the map mid-walk. Retrying is enough: the writer holds the lock
                // for the length of one apply, not for anything unbounded.
            }
        }
    }

    /// <summary>
    /// Serializes schema validation and apply so deltas are applied one at a time.
    /// Acquire via <see cref="AcquireLockAsync"/> and release via <see cref="ReleaseLock"/>
    /// so the hold is recorded for the schema-lock assertions.
    /// </summary>
    public SemaphoreSlim Semaphore { get; } = new(1, 1);

    // Tracks how many callers currently hold Schema.Semaphore, across every flow in the process.
    // Zero means nobody holds it. Interlocked for thread safety across the async continuations
    // that may resume on different threads.
    private int _lockDepth;

    // The lock hold of the current async flow, if it has one. The value is a mutable holder rather
    // than a flag: an AsyncLocal assignment made inside an async method is undone when that method
    // returns, so the holder is published synchronously by AcquireLockAsync, in the caller's own
    // context, and only its Held field changes afterwards. Flows forked while the lock is held see
    // the same holder, and so see the release too.
    private readonly AsyncLocal<LockHold?> _currentHold = new();

    private sealed class LockHold
    {
        public volatile bool Held;
    }

    /// <summary>
    /// Number of callers currently holding <see cref="Semaphore"/>, in <b>any</b> flow. Diagnostic
    /// only: on a node that runs DDL concurrently it is routinely non-zero while another operation
    /// applies its delta, so it says nothing about the caller. Invariant checks must use
    /// <see cref="IsHeldByCurrentFlow"/>.
    /// </summary>
    public int LockDepth => Volatile.Read(ref _lockDepth);

    /// <summary>
    /// True while the current async flow — the method that acquired the lock, its callees, and
    /// anything it forked meanwhile — holds <see cref="Semaphore"/>. This is what the
    /// "no replicated write under the schema lock" assertions check: the deadlock they guard
    /// against is a holder waiting on a write that needs its own lock. A different operation
    /// holding the lock for the length of an in-memory apply is normal and harmless.
    /// </summary>
    public bool IsHeldByCurrentFlow => _currentHold.Value is { Held: true };

    /// <summary>
    /// Acquires <see cref="Semaphore"/> and records the hold for the current flow.
    /// Always pair with <see cref="ReleaseLock"/> in a finally block of the same method.
    /// </summary>
    /// <remarks>
    /// Deliberately not an async method: the flow's holder must be published in the caller's
    /// execution context, which an async method would restore on return.
    /// </remarks>
    public Task AcquireLockAsync()
    {
        LockHold hold = new();
        _currentHold.Value = hold;
        return AcquireLockCoreAsync(hold);
    }

    private async Task AcquireLockCoreAsync(LockHold hold)
    {
        await Semaphore.WaitAsync().ConfigureAwait(false);
        Interlocked.Increment(ref _lockDepth);
        hold.Held = true;
    }

    /// <summary>
    /// Clears the flow's hold and the depth counter, then releases <see cref="Semaphore"/>.
    /// Cleared before release so neither reports a hold after the lock is relinquished from this
    /// holder's perspective.
    /// </summary>
    public void ReleaseLock()
    {
        if (_currentHold.Value is { } hold)
        {
            hold.Held = false;
            _currentHold.Value = null;
        }

        Interlocked.Decrement(ref _lockDepth);
        Semaphore.Release();
    }

    /// <summary>
    /// Replaces the inline functions and the inline procedures as one step for a reader that needs both: a
    /// <c>CALL</c> (see <see cref="CamusDB.Core.Extensions.Inline.InlineProcedureCatalog.TryCapture"/>) sees
    /// the two maps before the change or the two maps after it. A map that did not change is not published
    /// again. Every change that can replace both maps at once must use this method.
    /// </summary>
    internal void PublishInlineCode(
        IReadOnlyDictionary<string, InlineFunctionDefinition> functions, long version, IReadOnlyDictionary<string, InlineProcedureDefinition> procedures)
    {
        lock (FunctionCatalog.Gate)
        {
            if (!ReferenceEquals(Functions, functions))
                FunctionCatalog.Publish(functions, version);

            if (!ReferenceEquals(Procedures, procedures))
                ProcedureCatalog.Publish(procedures);
        }
    }

    /// <summary>
    /// Installs the maps of <paramref name="published"/> (tables, views, sequences, extensions, functions, procedures)
    /// into this schema, as the publish of a transaction's change set: the change set applies to a copy, and the copy replaces the
    /// live maps here, each with one reference store. Called under <see cref="Semaphore"/>.
    ///
    /// <para>The lookup indexes are rebuilt from the installed maps, and the pending change set is cleared
    /// last: a statement that waits for the change set (<c>TableOpener</c>) resumes only after every
    /// index, the foreign-key graph included, describes the published catalog. A reader that does not
    /// wait can read two maps of different generations for the few instructions between their stores, such
    /// as the new table map beside the old view map; every other state between two deltas of the change set is
    /// never visible. A <c>CALL</c> sees the functions and the procedures of one generation
    /// (<see cref="PublishInlineCode"/>).</para>
    /// </summary>
    internal void InstallPublishedCatalog(Schema published)
    {
        // Extensions and functions are stores of their own, so they go first: a column default or a view
        // body of the change set can call a function that the change set created. Published only when the
        // change set changed them, because a publish moves the stamp that the caches key on.
        if (!ReferenceEquals(Extensions, published.Extensions))
            ExtensionCatalog.Publish(published.Extensions, published.ExtensionCatalog.LastPublished);

        PublishInlineCode(published.Functions, published.FunctionCatalog.LastPublished, published.Procedures);

        tables = published.tables;
        views = published.views;
        Sequences = published.Sequences;
        Volatile.Write(ref viewDependencies, published.ViewDependencies);
        Editions = published.Editions;

        RebuildRelationNameIndex();
        RebuildSequenceIdIndex();
        RebuildForeignKeyGraph();

        PendingChangeSet = null;
    }

    /// <summary>
    /// What a relation name currently resolves to, if anything. Tables, materialized views and
    /// views share one namespace, so a single lookup that consults only one map is always a latent
    /// bug — this is the one place that knows all three live together.
    /// </summary>
    public bool TryResolveRelation(string name, out TableSchema? table, out ViewSchema? view)
    {
        if (Tables.TryGetValue(name, out TableSchema? foundTable))
        {
            table = foundTable;
            view = null;
            return true;
        }

        if (Views.TryGetValue(name, out ViewSchema? foundView))
        {
            table = null;
            view = foundView;
            return true;
        }

        table = null;
        view = null;
        return false;
    }

    /// <summary>
    /// Throws if <paramref name="name"/> is already taken by a table, a materialized view, or a
    /// view. Tables, materialized views and views share one namespace — PostgreSQL's <c>pg_class</c>
    /// rule — so <b>every</b> relation-creating DDL path must call this; checking only the map you
    /// are about to insert into lets a view shadow a table (or the reverse), after which name
    /// resolution silently prefers whichever map is consulted first.
    /// </summary>
    /// <remarks>
    /// This is a check-then-act: the act — inserting into <see cref="Tables"/> or
    /// <see cref="Views"/> — happens in the schema delta that follows. The caller must therefore
    /// hold <see cref="Semaphore"/> across both, or two concurrent creations of the same name both
    /// pass the check and the second silently overwrites the first.
    /// </remarks>
    public void RequireRelationNameAvailable(string name) => RequireRelationNameAvailable(name, renamed: null);

    /// <summary>
    /// The check of <see cref="RequireRelationNameAvailable(string)"/> for a rename of
    /// <paramref name="renamed"/> (a <see cref="TableSchema"/>, <see cref="ViewSchema"/> or
    /// <see cref="SequenceSchema"/>). The names are case-insensitive, so a new name that differs from
    /// the current one only in letter case finds the object itself, which does not count as taken.
    /// </summary>
    public void RequireRelationNameAvailable(string name, object? renamed)
    {
        // A name carrying the reserved prefix would shadow the reference a stored view body uses to
        // name a relation, so a body could be made to read something other than what it was bound to.
        if (StoredRelationRef.IsReservedRelationName(name))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Relation name '{name}' starts with '{StoredRelationRef.Prefix}', which is reserved: " +
                "stored view definitions use it to refer to a relation by its immutable id");

        if (Tables.TryGetValue(name, out TableSchema? existingTable) && !ReferenceEquals(existingTable, renamed))
            throw new CamusDBException(
                existingTable.IsMaterializedView ? CamusDBErrorCodes.ViewAlreadyExists : CamusDBErrorCodes.TableAlreadyExists,
                $"Relation '{name}' already exists");

        if (Views.TryGetValue(name, out ViewSchema? existingView) && !ReferenceEquals(existingView, renamed))
            throw new CamusDBException(
                CamusDBErrorCodes.ViewAlreadyExists,
                $"Relation '{name}' already exists");

        // Sequences share the namespace too, so a table cannot be created over a sequence's name
        // and a sequence cannot be created over a table's. Letting them collide would make
        // `nextval('x')` and `SELECT … FROM x` name different objects that answer to one word.
        if (Sequences.TryGetValue(name, out SequenceSchema? existingSequence) && !ReferenceEquals(existingSequence, renamed))
            throw new CamusDBException(
                CamusDBErrorCodes.SequenceAlreadyExists,
                $"Relation '{name}' already exists");
    }

    // Published as one immutable index and replaced, never edited, for the same reason as
    // relationNamesById. Null until first needed after a load; see ViewDependencies.
    private ViewDependencyIndex? viewDependencies;

    /// <summary>
    /// The reverse edges of every stored view and materialized-view definition. See
    /// <see cref="ViewDependencyIndex"/>.
    /// </summary>
    /// <remarks>
    /// Built from the forward lists the first time it is needed after the maps were loaded or replaced,
    /// and from then on changed by each apply that changes a definition
    /// (<see cref="ReplaceViewDependencyEdges"/>), so a question about dependents costs what its answer
    /// contains instead of a walk of every definition.
    /// </remarks>
    public ViewDependencyIndex ViewDependencies
    {
        get
        {
            ViewDependencyIndex? index = Volatile.Read(ref viewDependencies);
            if (index is not null)
                return index;

            // Published only if no writer got there first: a writer's index is never older than one
            // built here, and a writer applies its change to whichever it finds.
            ViewDependencyIndex built = BuildViewDependencyIndexDefensively();
            return Interlocked.CompareExchange(ref viewDependencies, built, null) ?? built;
        }
    }

    /// <summary>
    /// Moves the reverse edges of the definition <paramref name="dependentId"/> from
    /// <paramref name="before"/> to <paramref name="after"/>. Called by an apply arm, under the schema
    /// lock, after it changed the maps — so an index built here from the maps already holds the change,
    /// and applying it again is a no-op.
    /// </summary>
    internal void ReplaceViewDependencyEdges(string? dependentId, ViewDefinition? before, ViewDefinition? after)
    {
        if (string.IsNullOrEmpty(dependentId))
            return;

        Volatile.Write(ref viewDependencies, ViewDependencies.Replace(dependentId, before, after));
    }

    /// <summary>
    /// Gives this schema the reverse dependency index of <paramref name="source"/>, building it there
    /// first if needed. Used by a clone that holds the same definitions as its source: the index is
    /// immutable and replaced on change, so a dry-run apply on the clone replaces the clone's reference
    /// and leaves the source's alone. Sharing it saves a walk of every definition under the schema lock
    /// on each dry-run.
    /// </summary>
    internal void ShareViewDependencyIndexFrom(Schema source)
        => Volatile.Write(ref viewDependencies, source.ViewDependencies);

    /// <summary>
    /// Drops the index so it is rebuilt from the forward lists on next use. Called whenever the maps are
    /// replaced wholesale — a load, a reload — where nothing applied a delta to keep it current.
    /// </summary>
    public void ResetViewDependencyIndex() => Volatile.Write(ref viewDependencies, null);

    /// <summary>Every stored definition, keyed by the id of the view or materialized view it belongs to.</summary>
    internal IEnumerable<(string Id, ViewDefinition Definition)> StoredDefinitions()
    {
        foreach (ViewSchema view in Views.Values)
        {
            if (view.Id is { Length: > 0 } id && view.Definition is { } definition)
                yield return (id, definition);
        }

        foreach (TableSchema relation in Tables.Values)
        {
            if (relation.IsMaterializedView && relation.Id is { Length: > 0 } id && relation.ViewDefinition is { } definition)
                yield return (id, definition);
        }
    }

    private ViewDependencyIndex BuildViewDependencyIndexDefensively()
    {
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                return ViewDependencyIndex.Build(StoredDefinitions());
            }
            catch (InvalidOperationException) when (attempt < 2)
            {
                // A delta mutated a map mid-walk; the writer holds the lock for one apply only.
            }
        }
    }

    // Published as one finished dictionary that is never mutated after publication, so a reader
    // holding no lock always sees a complete index rather than one being filled in.
    private volatile Dictionary<string, string>? relationNamesById;

    /// <summary>
    /// The name a relation id currently answers to. This is the reverse of every other lookup here,
    /// and it exists because a stored view body names its relations by immutable id — see
    /// <see cref="Catalogs.Models.StoredRelationRef"/>.
    /// </summary>
    /// <remarks>
    /// Reads a published snapshot and never walks <see cref="Tables"/> or <see cref="Views"/>
    /// itself. That is the point: those dictionaries are mutated in place by an applying delta, and
    /// enumerating one while it is being written throws, so only the writer — which holds
    /// <see cref="Semaphore"/> — may walk them. See <see cref="RebuildRelationNameIndex"/>.
    /// </remarks>
    public bool TryGetRelationNameById(string relationId, [MaybeNullWhen(false)] out string name)
    {
        Dictionary<string, string>? index = relationNamesById;

        if (index is null)
        {
            // Only reachable before the first build — a database is indexed as its schema is loaded,
            // and every delta re-indexes. Guarded because this is the one path that could walk the
            // live maps without the lock.
            index = BuildRelationNameIndexDefensively();
            relationNamesById = index;
        }

        return index.TryGetValue(relationId, out name!);
    }

    // The names that belong to the new edition, in the catalog of a request with no edition while a migration is
    // active (Catalogs.Editions.EditionView); null in every other catalog. That catalog holds a relation that the
    // migration changed two times under one id: the object of the previous edition, and an object of the new
    // edition under a name of this set. Everything that finds a relation by id must say which of the two it wants.
    // The previous edition answers, unless the reference belongs to an object of the new edition.
    private IReadOnlySet<string>? newEditionNames;

    // For each id that has an object of the new edition, the name of that object. Null as newEditionNames is.
    private Dictionary<string, string>? newEditionNamesById;

    // The foreign key graph of each table object of the new edition, by table id; see ForeignKeysOf.
    private System.Collections.Concurrent.ConcurrentDictionary<string, ForeignKeyGraph>? newEditionForeignKeys;

    /// <summary>
    /// Marks the entries of this catalog that belong to the new edition: <paramref name="namesById"/> gives, for a
    /// relation id, the name of the object that the new edition has under that id. Called once, by the build of the
    /// catalog of a request with no edition, after the maps are complete and before the indexes are built.
    /// </summary>
    internal void MarkNewEdition(Dictionary<string, string> namesById, IReadOnlySet<string> names)
    {
        newEditionNamesById = namesById;
        newEditionNames = names;
        newEditionForeignKeys = new(StringComparer.Ordinal);
    }

    /// <summary>
    /// True when <paramref name="name"/> is a name of the new edition in the catalog of a request with no edition. A
    /// stored body under such a name reads the new edition. False in every other catalog.
    /// </summary>
    internal bool IsOfTheNewEdition(string name) => newEditionNames is not null && newEditionNames.Contains(name);

    /// <summary>
    /// <see cref="TryGetRelationNameById(string, out string)"/> for a reference in the stored body of the view
    /// <paramref name="readerName"/>. The body of a view of the new edition was written for the relations and the
    /// columns of the new edition, so its references resolve to the objects of that edition.
    /// </summary>
    internal bool TryGetRelationNameById(string relationId, string readerName, [MaybeNullWhen(false)] out string name)
    {
        if (newEditionNamesById is { } ofTheNewEdition && IsOfTheNewEdition(readerName) && ofTheNewEdition.TryGetValue(relationId, out name))
            return true;

        return TryGetRelationNameById(relationId, out name);
    }

    /// <summary>
    /// Re-indexes relation ids to names. Must be called while holding <see cref="Semaphore"/>, with
    /// the schema's dictionaries in their final post-mutation state.
    /// </summary>
    /// <remarks>
    /// Called after a delta's mutations and <b>before</b> <see cref="SchemaVersion"/> advances, and
    /// again whenever the maps are replaced wholesale by a schema load. Ordering it before the
    /// version bump keeps a lock-free reader's worst case to the staleness it already lives with on
    /// a <see cref="Tables"/> lookup — the pre-delta name — rather than a torn or missing index.
    /// </remarks>
    public void RebuildRelationNameIndex()
    {
        Dictionary<string, string> names = new(Tables.Count + Views.Count, StringComparer.Ordinal);

        // Tables and materialized views alike: a materialized view is a relation and a body may read
        // one. Views second, and neither can overwrite the other — ids come from one sequence, so a
        // collision would mean the sequence handed the same id out twice.
        foreach (TableSchema table in Tables.Values)
        {
            if (table.Id is { Length: > 0 } id && table.Name is { Length: > 0 } tableName
                && (!names.ContainsKey(id) || !IsOfTheNewEdition(tableName)))
                names[id] = tableName;
        }

        foreach (ViewSchema view in Views.Values)
        {
            if (view.Id is { Length: > 0 } id && view.Name is { Length: > 0 } viewName
                && (!names.ContainsKey(id) || !IsOfTheNewEdition(viewName)))
                names[id] = viewName;
        }

        relationNamesById = names;
    }

    private Dictionary<string, string> BuildRelationNameIndexDefensively()
    {
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                RebuildRelationNameIndex();
                return relationNamesById!;
            }
            catch (InvalidOperationException) when (attempt < 2)
            {
                // A delta mutated a map mid-walk. Retrying is enough: the writer holds the lock for
                // the length of one apply, not for anything unbounded.
            }
        }
    }

    // Published as one finished, immutable graph, for the same reason as relationNamesById: an applying
    // delta mutates Tables in place, so only the writer may walk it.
    private volatile ForeignKeyGraph? foreignKeys;

    /// <summary>
    /// Every foreign key of the database, indexed by the table that owns it and by the table it
    /// references. DML reads this on every statement, so it is a published snapshot rather than a walk
    /// of <see cref="Tables"/>: the walk would race an applying delta, and it would cost the parent side
    /// of every DELETE a pass over every table. See <see cref="ForeignKeyGraph"/>.
    /// </summary>
    public ForeignKeyGraph ForeignKeys
    {
        get
        {
            ForeignKeyGraph? graph = foreignKeys;

            if (graph is null)
            {
                // Only reachable before the first build; a loaded database is indexed with its schema.
                graph = BuildForeignKeyGraphDefensively();
                foreignKeys = graph;
            }

            return graph;
        }
    }

    /// <summary>
    /// The foreign key graph for a statement that writes <paramref name="table"/>. It is <see cref="ForeignKeys"/>,
    /// except for an object of the new edition in the catalog of a request with no edition
    /// (<see cref="TableSchema.WritesAsPreviousEdition"/>). A plan holds the column names that the checker reads from
    /// a written row. The rows of such a statement carry the names of the new edition, and a plan with the previous
    /// names would find no value in them and check nothing. The graph that this returns has the new names on the side
    /// of <paramref name="table"/> and the previous names on the side of the other table, which the checker opens by id.
    /// </summary>
    internal ForeignKeyGraph ForeignKeysOf(TableSchema table)
    {
        ForeignKeyGraph graph = ForeignKeys;

        if (graph.IsEmpty || !table.WritesAsPreviousEdition || newEditionForeignKeys is not { } ofTheNewEdition || table.Id is not { } id)
            return graph;

        // Built once for each table object: this catalog does not change after its build.
        return ofTheNewEdition.TryGetValue(id, out ForeignKeyGraph? own)
            ? own
            : ofTheNewEdition.GetOrAdd(id, ForeignKeyGraph.Build(OneTableForEachId(table)));
    }

    /// <summary>
    /// The tables of this catalog with one object for each id, for the foreign key graph: a second object under the
    /// same id would give each constraint of the table a second plan. The object of the previous edition stands for
    /// its id, except that <paramref name="written"/> stands for its own.
    /// </summary>
    private ICollection<TableSchema> OneTableForEachId(TableSchema? written = null)
    {
        if (newEditionNames is null)
            return Tables.Values;

        Dictionary<string, TableSchema> byId = new(Tables.Count, StringComparer.Ordinal);

        foreach ((string name, TableSchema table) in Tables)
        {
            if (table.Id is { Length: > 0 } id && (!byId.ContainsKey(id) || !IsOfTheNewEdition(name)))
                byId[id] = table;
        }

        if (written?.Id is { Length: > 0 } writtenId)
            byId[writtenId] = written;

        return byId.Values;
    }

    /// <summary>
    /// Rebuilds <see cref="ForeignKeys"/>. Same contract as <see cref="RebuildRelationNameIndex"/>: hold
    /// <see cref="Semaphore"/>, call it with <see cref="Tables"/> in its final post-mutation state, and
    /// call it before <see cref="SchemaVersion"/> advances. Cheap when no table has a foreign key: the
    /// walk only counts, and the shared empty graph is published.
    /// </summary>
    public ForeignKeyGraph RebuildForeignKeyGraph()
    {
        ForeignKeyGraph graph = ForeignKeyGraph.Build(OneTableForEachId());
        foreignKeys = graph;
        return graph;
    }

    private ForeignKeyGraph BuildForeignKeyGraphDefensively()
    {
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                return RebuildForeignKeyGraph();
            }
            catch (InvalidOperationException) when (attempt < 2)
            {
                // A delta mutated the map mid-walk; see BuildRelationNameIndexDefensively.
            }
        }
    }

    public void Dispose()
    {
        // Gives the compiled code of this database's inline functions, procedures and triggers back to the
        // engine.
        FunctionCatalog.Dispose();
        ProcedureCatalog.Dispose();

        foreach (TableSchema table in Tables.Values)
            CamusDB.Core.Extensions.TriggerRuntime.RetireAll(table);

        Semaphore?.Dispose();
    }

}

/// <summary>
/// A committed delta this node applied as a no-op because its preconditions no longer held, and the
/// error its proposer reports. See <see cref="Catalogs.Apply.SchemaDeltaRefusedException"/>.
/// </summary>
internal sealed record SchemaDeltaRefusal(SchemaOp Op, byte[] Payload, string Code, string Message);
