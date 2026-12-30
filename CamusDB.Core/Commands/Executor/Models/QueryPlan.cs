
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Controllers.Queries.Spill;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Predicates;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// Physical query plan for a single-table SELECT.
/// <see cref="Root"/> is the authoritative plan tree; <see cref="Steps"/> is a flattened
/// execution view for the legacy executor.
/// </summary>
public sealed class QueryPlan
{
    /// <summary>Physical plan tree root (outermost operator).</summary>
    public PhysicalPlanNode Root { get; internal set; } = null!;

    /// <summary>
    /// Legacy linear steps derived from <see cref="Root"/>. Execution walks the tree directly;
    /// this list remains only for consumers that pattern-match the flattened shape
    /// (scan-limit and index-only detection in the planner, borrowed-decode eligibility in the
    /// scanner). Do not add new consumers — read <see cref="Root"/> instead.
    /// </summary>
	public List<QueryPlanStep> Steps { get; } = new();

    /// <summary>
    /// Physical plan nodes corresponding 1-to-1 with <see cref="Steps"/> (same DFS order).
    /// Populated by <see cref="Controllers.Queries.QueryPlanStepAdapter"/> alongside <see cref="Steps"/>.
    /// The scan leaf is element 0 — scan operators use that slot to publish per-scan runtime
    /// stats during EXPLAIN ANALYZE.
    /// </summary>
    public List<PhysicalPlanNode> StepNodes { get; } = new();

    /// <summary>Centralized predicate analysis for the query WHERE clause.</summary>
    public PredicateAnalysis PredicateAnalysis { get; internal set; } = PredicateAnalysis.Empty;

    /// <summary>
    /// Why this plan was NOT fragmented, when distributed execution is enabled but the
    /// statement or placement disqualified it. Null when the plan fragmented (a
    /// <see cref="Plans.GatherNode"/> is in the tree) or when the feature is off entirely.
    /// Surfaced by EXPLAIN so eligibility is observable rather than guessed.
    /// </summary>
    public string? DistributionSkipReason { get; internal set; }

    /// <summary>
    /// Why a hash join in this plan did NOT run its probe as broadcast fragments, when
    /// distributed execution is on and the broadcast planner declined at execution time. Null
    /// when no hash join ran, when the broadcast probe engaged, or when the feature is off
    /// entirely (off is "never considered", not a decline). A declined broadcast is silent by
    /// design — the local probe is always correct — so this field, plus the Debug-level log
    /// line written with it, is the only signal that separates "declined" from "never
    /// eligible". Set during execution, so plain EXPLAIN cannot carry it; EXPLAIN ANALYZE does
    /// not support joins yet.
    /// </summary>
    public string? BroadcastJoinSkipReason { get; internal set; }

    /// <summary>
    /// The conjuncts that read only the row and that no index scan absorbed, in evaluation order. A
    /// single-table plan evaluates them inside its scan; a join plan evaluates them after its last join and
    /// before its semi joins.
    /// </summary>
    public NodeAst? ExecutionFilter { get; internal set; }

    /// <summary>
    /// The conjuncts that hold a correlated subquery, and the conjuncts that must run after one, in
    /// evaluation order; null when there are none. They run after <see cref="ExecutionFilter"/> and the semi
    /// joins (see <see cref="Plans.SubqueryFilterNode"/>). A plan rule that depends on whether rows are
    /// dropped after the scan must read both properties: see <see cref="FiltersRows"/>.
    /// </summary>
    public NodeAst? SubqueryFilter { get; internal set; }

    /// <summary>True when the plan has a filter, in the scan or above it.</summary>
    internal bool FiltersRows => ExecutionFilter is not null || SubqueryFilter is not null;

    /// <summary>Bound multi-source query when executing joins.</summary>
    public BoundSelectQuery? BoundQuery { get; internal set; }

	public DatabaseDescriptor Database { get; }

    /// <summary>
    /// The base table of a single-table plan, or the first base table found in a join plan. Null only
    /// on a plan built by <see cref="WithoutTable"/>, whose leaves read no table; such a plan is only
    /// ever a join plan. On the join path only the plan-shape hash reads this property, and it checks
    /// for null.
    /// </summary>
	public TableDescriptor Table { get; }

	public QueryTicket Ticket { get; }

    /// <summary>
    /// The layout of <see cref="Table"/> that the names of the statement were resolved against. The operators read the
    /// type of a column from it and decode rows with its version, so a rename that lands while the statement runs does
    /// not change what a name of the statement means. <c>Table.Schema.Columns</c> is the layout of the moment; only the
    /// planner reads it, and it refuses the plan when a rename landed meanwhile (<see cref="RequireBoundNames()"/>).
    /// </summary>
    internal TableLayout TableLayout { get; } = TableLayout.Empty;

    public int TableSchemaVersion => TableLayout.Version;

	public IAsyncEnumerable<QueryResultRow>? DataCursor { get; set; }

    /// <summary>
    /// Cached materializations for derived table scans within a join query.
    /// Each <see cref="SpillableRowList"/> may hold rows in memory or overflow to a spill
    /// file when the threshold is exceeded. All lists must be disposed by calling
    /// <see cref="DisposeMaterializationsAsync"/> after the join cursor is fully consumed.
    /// </summary>
    internal Dictionary<BoundDerivedTableSource, SpillableRowList> DerivedMaterializations { get; } =
        new();

    /// <summary>
    /// Disposes all <see cref="SpillableRowList"/> entries in <see cref="DerivedMaterializations"/>,
    /// deleting any spill files they hold. Called from the join executor after the cursor is consumed
    /// (normal completion, cancellation, or exception).
    /// </summary>
    internal async Task DisposeMaterializationsAsync()
    {
        foreach (SpillableRowList list in DerivedMaterializations.Values)
            await list.DisposeAsync().ConfigureAwait(false);
        DerivedMaterializations.Clear();
    }

    /// <summary>Single-table scan column subset. Null means decode all columns.</summary>
    public IReadOnlySet<string>? ScanRequiredColumns { get; internal set; }

    /// <summary>Per-alias scan column subsets for join plans. A null set means decode all columns.</summary>
    internal Dictionary<string, IReadOnlySet<string>?>? RequiredColumnsByAlias { get; set; }

    /// <summary>The layout each base table of a join plan was bound with, by alias (see <see cref="TableLayout"/>).</summary>
    internal Dictionary<string, TableLayout> TableLayoutByAlias { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// Stable query-shape identifier. Derived from the logical query structure with all
    /// literal and parameter values abstracted away. Two queries differing only in constant
    /// values share the same shape; structurally different queries differ.
    /// Null until set by <see cref="Controllers.Queries.QueryPlanner"/> /
    /// <see cref="Controllers.Queries.JoinQueryPlanner"/>.
    /// </summary>
    public string? QueryShapeId { get; internal set; }

    /// <summary>
    /// Ordered schema-version dependencies for this plan. Each entry names a table and
    /// the schema version the plan was built against. Used to detect stale cached plans.
    /// Null until set by the planner.
    /// </summary>
    public IReadOnlyList<(string TableId, int SchemaVersion)>? SchemaDeps { get; internal set; }

    /// <summary>
    /// How the join order of this plan was chosen, and how many join steps the search costed. Set
    /// by <see cref="Controllers.Queries.JoinQueryPlanner"/> on a join plan; null on a single-table
    /// plan. Only EXPLAIN (ANALYZE) reads it.
    /// </summary>
    internal Controllers.Queries.JoinOrderSearchSummary? JoinOrderSearch { get; set; }

    /// <summary>
    /// Optional scan-level row cap for LIMIT pushdown.
    /// When set, scan operators may stop after emitting this many rows.
    /// </summary>
    public long? ScanRowLimit { get; internal set; }

    /// <summary>
    /// True when the chosen index scan is covering: every column the query needs is already
    /// present in the index key or is a primary-key (row-id) column, so the executor can
    /// synthesize the result row directly from the decoded index entry with no primary-row
    /// fetch and no <c>RowEncoder.DecodeAsync</c> call.
    ///
    /// Set by <see cref="Controllers.Queries.QueryPlanner"/> after projection pushdown, which
    /// is when <see cref="ScanRequiredColumns"/> is finalized. Always false when
    /// <see cref="ScanRequiredColumns"/> is null (SELECT * or decode-all), or when the plan
    /// uses a full table scan rather than an index scan.
    /// </summary>
    public bool IndexOnly { get; internal set; }

    /// <summary>
    /// The names of the columns the query needs that are served from the index key (including
    /// pk columns reachable without a row fetch). Non-empty only when <see cref="IndexOnly"/>
    /// is true; empty list otherwise.
    /// </summary>
    public IReadOnlyList<string> IndexOnlyColumns { get; internal set; } = [];

    /// <summary>
    /// When true, the executor populates <see cref="Plans.PlanNodeStats"/> on each node
    /// reachable via <see cref="StepNodes"/> as rows flow through the pipeline.
    /// Always false during normal execution; set by EXPLAIN ANALYZE.
    /// </summary>
    public bool CollectRuntimeStats { get; internal set; }

    /// <summary>
    /// The plans EXPLAIN built for the derived tables this plan and the plans under it read; null outside
    /// EXPLAIN. The derived-table reader of the join executor runs the plan it finds here (see
    /// <see cref="Controllers.Queries.ExplainedDerivedTable"/>).
    /// </summary>
    internal Controllers.Queries.ExplainedDerivedTables? ExplainedDerivedTables { get; set; }

    /// <summary>
    /// The dependency collector of the cached statement that this plan is a part of; null for a statement
    /// with no cache hint, so a scan pays one null check for it. A scan reads it once, records its range and
    /// schema before it reads its first row, and records each row after that.
    ///
    /// <para>It comes from the transaction at the time of the read
    /// (<see cref="Transactions.KvTransaction.DependencyCollector"/>). A plan is made before the cached read
    /// path decides whether the statement collects, and a nested plan is made by code that does not know. The
    /// three places that send work to another node (the broadcast join, the remote spans of a scan and the
    /// partial aggregation) read it too and stay local, because rows that another node filters away are not
    /// recorded here.</para>
    /// </summary>
    internal QueryDependencyCollector? DepCollector => Ticket.TxnState?.DependencyCollector;

	public QueryPlan(DatabaseDescriptor database, TableDescriptor table, QueryTicket ticket)
	{
		Database = database;
		Table = table;
		Ticket = ticket;
        TableLayout = ticket.BoundLayout ?? table.Schema.Layout;
	}

    /// <summary>
    /// Refuses the plan when a column of the table got another name since the statement bound it. The planner reads the
    /// columns and the indexes of the open table while it runs, so such a plan can mix two sets of names: it finds no
    /// index for a column, or takes the index of another column that has the name now.
    ///
    /// <para>A SELECT plans again (<c>ConsistentSelectCursor</c>). Any other statement returns the retryable
    /// <see cref="CamusDBErrorCodes.TransactionConflict"/>, as the commit does for a table that changed.</para>
    /// </summary>
    internal void RequireBoundNames() => RequireBoundNames(Table, TableLayout);

    /// <summary><see cref="RequireBoundNames()"/> for one table of a plan that reads more than one.</summary>
    internal static void RequireBoundNames(TableDescriptor table, TableLayout bound)
    {
        if (table.NamesVersion != bound.NamesVersion || table.Schema.Layout.NamesVersion != bound.NamesVersion)
            throw new ColumnRenamedWhilePlanningException(table.Name);
    }

    private QueryPlan(DatabaseDescriptor database, QueryTicket ticket)
    {
        Database = database;
        Table = null!;
        Ticket = ticket;
    }

    /// <summary>
    /// Builds a join plan for a query whose every leaf is computed rather than read — a function in
    /// <c>FROM</c>, alone or under derived tables (<c>SELECT * FROM generate_series(1, 3)</c>). There is
    /// no base table to name, so <see cref="Table"/> is null and <see cref="TableSchemaVersion"/> is 0.
    /// Only <c>JoinQueryPlanner</c> may call this: the single-table scan operators read
    /// <see cref="Table"/> unconditionally.
    /// </summary>
    internal static QueryPlan WithoutTable(DatabaseDescriptor database, QueryTicket ticket) => new(database, ticket);
}
