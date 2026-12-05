
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using CamusDB.Core.SQLParser;
using Nito.AsyncEx;

namespace CamusDB.Core.CommandsExecutor.Models.Queries;

/// <summary>
/// Per-database cache of bound SELECT statements, keyed by the statement's root <see cref="NodeAst"/>.
///
/// <para><b>Why the AST is the key.</b> The SQL parser cache returns the same <see cref="NodeAst"/>
/// instance for repeated identical statement text, and every artifact this cache stores is derived
/// from that instance alone (plus catalog state, which the stamps below guard). Keying by the AST
/// reference makes the lookup one weak-table probe, and it bounds each entry's lifetime by the parse
/// cache: a statement evicted from the parse cache drops its bound artifacts with it. An AST that is
/// not reference-stable (for example, one produced by view expansion) simply never hits.</para>
///
/// <para><b>Why the table lives on the <see cref="DatabaseDescriptor"/>.</b> A slot holds strong
/// references to a <see cref="TableDescriptor"/> and the bound sources built over it. Hanging the
/// weak table off the database descriptor makes the descriptor's lifetime an upper bound for every
/// slot: when a database is closed, dropped, or idle-evicted, its whole bound-query cache becomes
/// unreachable with it. That holds only while nothing in a slot reaches the descriptor (see
/// <b>Lifetime</b> below). It also makes
/// database identity implicit — the same SQL text executed against two databases uses two
/// independent caches, and a dropped-and-recreated database starts empty because it starts with a
/// fresh descriptor.</para>
///
/// <para><b>Validation contract.</b> A slot must never be served without the consumer re-validating
/// it: the current table descriptor must be the same instance the slot was built over, and the
/// schema stamp (<see cref="Catalogs.Models.TableSchema.Version"/> plus
/// <see cref="Catalogs.Models.TableSchema.ContentsGeneration"/>) and the database's installed-extension
/// stamp must be unchanged. A rename
/// gives every schema-history layout the new name and a materialized-view refresh swaps columns while reusing
/// version numbers — each bumps one of the two stamp fields, which is the same pair the row decode
/// plan cache relies on. On any mismatch the consumer rebinds and replaces the slot wholesale;
/// over-invalidation is the simple safe choice because DDL is rare.</para>
///
/// <para><b>Concurrency.</b> Slot creation is a benign race: two first executions may both bind and
/// both store, and the last writer wins. Both slots are correct for their stamps, so either result
/// is safe to serve. Reads are lock-free.</para>
///
/// <para><b>Lifetime.</b> The parser cache is shared by every database of the engine, and a hit
/// moves its expiry forward. A statement that runs often on any database therefore keeps its tree,
/// and with it every slot keyed by that tree, alive without limit. A slot holds a table descriptor
/// with its table store and row-id cache, so nothing in a slot may reach the
/// <see cref="DatabaseDescriptor"/>: a path back to it keeps a closed or evicted database on the
/// heap. The descriptor clears its cache when it is disposed (<see cref="Clear"/>), and the table
/// opener releases the slots over a replaced table descriptor (<see cref="ReleaseClosedTables"/>).</para>
/// </summary>
public sealed class BoundQueryCache
{
    private readonly ConditionalWeakTable<NodeAst, BoundQuerySlot> slots = new();

    /// <summary>Returns the slot stored for <paramref name="ast"/>, or null when none exists.</summary>
    internal BoundQuerySlot? TryGet(NodeAst ast) =>
        slots.TryGetValue(ast, out BoundQuerySlot? slot) ? slot : null;

    /// <summary>Stores or replaces the slot for <paramref name="ast"/>. Last writer wins.</summary>
    internal void Store(NodeAst ast, BoundQuerySlot slot) => slots.AddOrUpdate(ast, slot);

    /// <summary>
    /// Removes every slot. The database descriptor calls it when it is disposed, so the table
    /// descriptors that the slots hold are released at once. A statement that still runs on the
    /// disposed descriptor finds no slot and binds again.
    /// </summary>
    internal void Clear() => slots.Clear();

    /// <summary>
    /// Removes every slot whose table descriptor is no longer the one that
    /// <paramref name="openTables"/> gives out for its name.
    ///
    /// <para>Such a slot can never pass its identity check again. A descriptor that left the map never
    /// goes back into it, so the next open of its table builds a new one. Until its statement runs
    /// again on this database, the slot holds the old descriptor with its table store and row-id
    /// cache. The table opener calls this method each time it builds a descriptor. In a database that
    /// is open and in use, that follows a DDL or a schema reload that replaced a descriptor. The slot of
    /// a dropped table stays until the database builds another descriptor or the statement leaves the
    /// parser cache.</para>
    ///
    /// <para>A store that runs at the same time can replace a slot between the check and the removal.
    /// The removal then takes a valid slot, and the cost is one bind.</para>
    /// </summary>
    internal void ReleaseClosedTables(ConcurrentDictionary<string, AsyncLazy<TableDescriptor>> openTables)
    {
        List<KeyValuePair<NodeAst, BoundQuerySlot>>? stale = null;

        // The enumerator of a ConditionalWeakTable is safe while other threads add and remove entries.
        foreach (KeyValuePair<NodeAst, BoundQuerySlot> entry in (IEnumerable<KeyValuePair<NodeAst, BoundQuerySlot>>)slots)
        {
            if (entry.Value.Table is { } table && !IsOpen(openTables, table))
                (stale ??= []).Add(entry);
        }

        if (stale is null)
            return;

        foreach (KeyValuePair<NodeAst, BoundQuerySlot> entry in stale)
        {
            if (slots.TryGetValue(entry.Key, out BoundQuerySlot? current) && ReferenceEquals(current, entry.Value))
                slots.Remove(entry.Key);
        }
    }

    /// <summary>
    /// True when <paramref name="table"/> is the descriptor that <paramref name="openTables"/> gives out
    /// for its name: the map is keyed by the table name, and only the table opener adds to it. False
    /// when the entry is missing, still loads, or holds another descriptor. The table opener then
    /// returns another instance, so a slot over <paramref name="table"/> fails its identity check.
    /// </summary>
    internal static bool IsOpen(ConcurrentDictionary<string, AsyncLazy<TableDescriptor>> openTables, TableDescriptor table) =>
        openTables.TryGetValue(table.Name, out AsyncLazy<TableDescriptor>? open)
        && open.IsStarted
        && open.Task.IsCompletedSuccessfully
        && ReferenceEquals(open.Task.Result, table);
}

/// <summary>
/// One cached bound statement, or a permanent bypass marker for a statement shape the cache does not
/// support. The supported shape is a single-table, no-subquery SELECT with no cache hint, no
/// <c>AS OF SYSTEM TIME</c> clause, and no session-scoped function call: exactly the shape whose
/// binding is a pure function of the AST and the stamped schema. Everything the shape excludes either
/// bakes per-execution state into the query record (a rewritten subquery materializes data values) or
/// is a multi-source form (joins, views, derived tables) whose binding this cache does not reuse yet.
/// </summary>
internal sealed class BoundQuerySlot
{
    /// <summary>
    /// The single shared marker for permanently ineligible statement shapes. Shape eligibility is a
    /// function of the AST alone, so one immutable instance serves every ineligible statement and a
    /// later execution skips the shape analysis entirely.
    /// </summary>
    internal static readonly BoundQuerySlot Ineligible = new();

    private BoundQuerySlot() { }

    internal BoundQuerySlot(
        TableDescriptor table,
        BoundSelectQuery bound,
        int schemaVersion,
        long contentsGeneration,
        long extensionStamp)
    {
        Table = table;
        Bound = bound;
        SchemaVersion = schemaVersion;
        ContentsGeneration = contentsGeneration;
        ExtensionStamp = extensionStamp;
        RequiredColumns = new SingleTableRequiredColumnsMemo();
    }

    /// <summary>False only on the shared <see cref="Ineligible"/> marker.</summary>
    internal bool Eligible => Bound is not null;

    /// <summary>
    /// The table descriptor the statement was bound over. A hit requires the freshly opened
    /// descriptor to be this same instance: descriptor eviction (drop, index DDL, element-state
    /// changes) replaces the instance, so a reference mismatch fails closed and forces a rebind.
    /// </summary>
    internal TableDescriptor? Table { get; }

    /// <summary>Schema version stamp captured at bind time; see the class contract.</summary>
    internal int SchemaVersion { get; }

    /// <summary>Contents-generation stamp captured at bind time; see the class contract.</summary>
    internal long ContentsGeneration { get; }

    /// <summary>
    /// The database's installed-extension stamp captured at bind time. A binding resolves function
    /// calls, so <c>CREATE</c>, <c>ALTER</c> or <c>DROP EXTENSION</c> invalidates it.
    /// </summary>
    internal long ExtensionStamp { get; }

    /// <summary>
    /// The bound statement. Its <see cref="BoundSelectQuery.RowNames"/> resolver is frozen before the
    /// slot is published, so concurrent executions share it read-only.
    /// </summary>
    internal BoundSelectQuery? Bound { get; }

    /// <summary>
    /// Cross-execution memo for the single-table required-column analysis. Safe to share because the
    /// eligible shape carries no API filters, no semi-join specs, and no prepared EXISTS subqueries —
    /// the only ticket inputs that could make the analysis differ between executions.
    /// </summary>
    internal SingleTableRequiredColumnsMemo? RequiredColumns { get; }
}

/// <summary>
/// A write-once memo for the result of the single-table required-column analysis. The analysis
/// result may legitimately be null ("decode all columns"), so presence is tracked by a separate
/// flag rather than by a null check. The value is written before the volatile flag, so a reader
/// that observes the flag also observes the value.
/// </summary>
public sealed class SingleTableRequiredColumnsMemo
{
    private IReadOnlySet<string>? value;

    private volatile bool computed;

    /// <summary>True when a result was stored; <paramref name="required"/> then carries it (possibly null).</summary>
    internal bool TryGet(out IReadOnlySet<string>? required)
    {
        if (computed)
        {
            required = value;
            return true;
        }

        required = null;
        return false;
    }

    /// <summary>
    /// Stores the analysis result. The analysis is deterministic for one bound statement, so a
    /// concurrent duplicate store writes an equivalent value and the race is benign.
    /// </summary>
    internal void Set(IReadOnlySet<string>? required)
    {
        value = required;
        computed = true;
    }
}
