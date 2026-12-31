
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models.Predicates;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;
using CamusDB.Core.Catalogs.Models;

namespace CamusDB.Core.CommandsExecutor.Models.Tickets;

public sealed class QueryTicket
{
    public KvTransaction TxnState { get; }

    public string DatabaseName { get; }

    public string TableName { get; }

    public string? IndexName { get; }

    public List<NodeAst>? Projection { get; }

    private string[]? projectionRowKeys;

    /// <summary>
    /// The row key of each <see cref="Projection"/> item, for a select list with no <c>*</c> item
    /// (<see cref="QueryProjectionResolver.GetRowKeys"/>). Computed once per
    /// ticket because the operators ask for it per row. The keys of a list that holds a <c>*</c>
    /// depend on the columns the <c>*</c> expands to, so the projector resolves those itself.
    /// A concurrent first read computes the same array twice, which is harmless.
    /// </summary>
    internal string[] ProjectionRowKeys =>
        projectionRowKeys ??= QueryProjectionResolver.GetRowKeys(Projection ?? []);

    public List<QueryFilter>? Filters { get; }

    public NodeAst? Where { get; }

    public List<QueryOrderBy>? OrderBy { get; }

    public IReadOnlyList<NodeAst>? GroupBy { get; }

    public NodeAst? Having { get; }

    public NodeAst? Limit { get; }

    public NodeAst? Offset { get; }

    /// <summary>When true, duplicate projected rows are eliminated.</summary>
    public bool IsDistinct { get; }

    public Dictionary<string, ColumnValue>? Parameters { get; }

    public QueryRowNameResolver? RowNameResolver { get; }

    /// <summary>Predicate analysis for <see cref="Where"/>; populated at ticket creation.</summary>
    public PredicateAnalysis? AnalyzedWhere { get; }

    /// <summary>Prepared correlated subqueries keyed by rewritten AST nodes, see <see cref="ExistsSubqueryRegistry"/>.</summary>
    internal ExistsSubqueryRegistry? ExistsSubqueries { get; }

    /// <summary>
    /// Pre-materialized IN-list sets keyed by the ExprInMembership AST node (by reference).
    /// Populated at ticket creation for literal/parameter IN lists extracted by PredicateAnalyzer.
    /// Null when no qualifying IN predicates exist.
    /// </summary>
    internal IReadOnlyDictionary<NodeAst, PreparedInSet>? PreparedInSets { get; }

    /// <summary>
    /// The logical SELECT query this ticket was derived from. Retained so that
    /// <see cref="Controllers.Queries.QueryPlanner"/> can compute the query-shape ID without
    /// re-parsing. Null for tickets created via the legacy (non-SQL) execution path.
    /// </summary>
    internal SelectQuery? SelectQuery { get; }

    /// <summary>Semi/anti-join specs extracted by R11 SemiJoinAnalyzer. Null when there are none.</summary>
    internal IReadOnlyList<SemiJoinSpec>? SemiJoinSpecs { get; }

    /// <summary>
    /// When set by the UPDATE/DELETE locate phase, overrides the projection-derived
    /// column set for scan-time partial decoding. Contains exactly the columns needed to
    /// evaluate the WHERE and SET expressions — candidates that fail the filter are decoded
    /// no further. The write phase still does a full <c>DecodeWritableAsync</c>.
    /// Null means use the normal <see cref="RequiredColumnAnalyzer"/> derivation.
    /// </summary>
    internal IReadOnlySet<string>? LocateColumns { get; }

    /// <summary>
    /// When true, predicate range locks acquired during the locate scan are Exclusive rather
    /// than Shared. Set by UPDATE/DELETE so the scanned row/index range is held against
    /// concurrent Serializable+RW readers until the modifying transaction commits, preventing
    /// them from observing a partial mutation.
    ///
    /// <para>It also marks the scan as write-driving: the rows it observed decide what is
    /// written, so a concurrent change to one of them must invalidate the transaction even if
    /// that row was never written. Whether reads fold into the commit-time read set is decided
    /// by the transaction (<see cref="Transactions.KvTransaction.FoldReads"/>), not by this
    /// flag — an optimistic transaction folds every read, plan shape included.</para>
    /// </summary>
    internal bool ExclusivePredicateLocks { get; }

    /// <summary>
    /// True for the locate scan of an UPDATE or a DELETE: the statement writes the rows that the scan finds. A
    /// read of a row by a unique key then takes the exclusive point lock before the read
    /// (<see cref="Storage.Kv.KvRangeLockManager.AcquireExclusiveRowLockAsync"/>).
    ///
    /// <para><see cref="ExclusivePredicateLocks"/> does not imply it. The source of an INSERT … SELECT sets that
    /// flag too, and the statement only reads those rows, so they keep the shared lock of a read.</para>
    /// </summary>
    internal bool WritesLocatedRows { get; init; }

    /// <summary>
    /// Cross-execution memo for <see cref="RequiredColumnAnalyzer.ComputeSingleTable"/>, attached by
    /// the bound-query cache. Only attach it for a statement with no API filters, no semi-join specs,
    /// and no prepared EXISTS subqueries: those are the ticket inputs that can change the analysis
    /// between executions, and the analysis result would otherwise be reused across tickets that
    /// disagree on them. Null on every other path; the analysis then runs per call as before.
    /// </summary>
    internal Queries.SingleTableRequiredColumnsMemo? RequiredColumnsMemo { get; }

    /// <summary>
    /// The transport's request token, carried here rather than as a parameter on every operator
    /// because <see cref="Controllers.Queries.QueryPlan.Ticket"/> is reachable from every scan and
    /// every query operator, while the leaf scanners are async iterators whose enumerator token
    /// would otherwise have to be threaded through each intermediate stage by hand.
    ///
    /// <para><b>This token bounds reads only.</b> It stops a scan, an index read and a predicate
    /// lock wait. It must never be handed to a commit, a rollback, or a lock release: a cancelled
    /// rollback abandons the transaction's locks until their lease expires. A write phase ignores
    /// it — once the first mutation lands, the statement runs to its commit or its rollback.</para>
    ///
    /// <para>Safe to hold on a ticket because a ticket is built per statement. The plan cache
    /// stores a <c>PlanCacheEntry</c> — the optimization decision alone — and never a
    /// <see cref="Controllers.Queries.QueryPlan"/>, so no cached object can retain a token from a
    /// request that has already ended.</para>
    /// </summary>
    public CancellationToken CancellationToken { get; }

    /// <summary>
    /// Per-statement diagnostic accumulator for the slow query log, or null when the log is off.
    ///
    /// <para>It rides here for the reason the cancellation token does: <c>QueryPlan.Ticket</c> is
    /// reachable from every scan and every query operator, so the alternative is threading a
    /// parameter through each intermediate stage by hand.</para>
    ///
    /// <para>One probe spans the whole statement, so a ticket built for a subquery or for the locate
    /// scan of an UPDATE carries the same instance as the statement that owns it. Its counters are
    /// interlocked for that reason.</para>
    /// </summary>
    internal Diagnostics.StatementProbe? Probe { get; }

    /// <summary>
    /// Where a scan records a retryable Kahuna abort instead of throwing it, or null to throw. Set only
    /// by a consumer that tests it after the scan, today the locate scan of an UPDATE, and never copied
    /// into a ticket built from this one: a scan that records an abort ends early, and only a consumer
    /// that knows to look can tell that from a scan that found nothing. See
    /// <see cref="Transactions.RetryableAbortSink"/>.
    /// </summary>
    internal Transactions.RetryableAbortSink? RetryableAborts { get; }

    /// <summary>
    /// The wait policy of a <c>SELECT … FOR UPDATE</c>, or null for an ordinary read. When set, the
    /// planner puts a <see cref="Plans.LockRowsNode"/> below the projection and turns off every cut of
    /// the scan by the LIMIT (see that node). Set once by the SELECT executor after it validated the
    /// statement shape and the transaction, before the ticket is planned, and never copied into a
    /// ticket built from this one: a subquery reads, it does not lock.
    /// </summary>
    internal Storage.Kv.RowLockWaitPolicy? RowLocking { get; set; }

    /// <summary>
    /// Whether a lock on a row or on a unique index entry must fail at once when another transaction
    /// holds it: true for <c>FOR UPDATE NOWAIT</c>. At Serializable the scan takes such locks before the
    /// lock step runs, so each scan passes this to its row reads and index lookups. The range lock of a
    /// scan does not follow it: that lock covers rows the statement may never return, and it keeps the
    /// wait-die rule of every scan.
    /// </summary>
    internal bool NoWait => RowLocking == Storage.Kv.RowLockWaitPolicy.NoWait;

    /// <summary>
    /// The layout that the one table of a bound SELECT had when its names were resolved
    /// (<see cref="Queries.BoundTableSource.Layout"/>). The plan decodes with it. Null for a join, whose plan takes the
    /// layout of each source from the bound query, and for a ticket made without the binder, whose plan takes the
    /// layout at plan time.
    /// </summary>
    internal Catalogs.Models.TableLayout? BoundLayout { get; init; }

    public QueryTicket(
        KvTransaction txnState,
        string databaseName,
        string tableName,
        string? index,
        List<NodeAst>? projection,
        List<QueryFilter>? filters,
        NodeAst? where,
        List<QueryOrderBy>? orderBy,
        NodeAst? limit,
        NodeAst? offset,
        Dictionary<string, ColumnValue>? parameters,
        IReadOnlyList<NodeAst>? groupBy = null,
        NodeAst? having = null,
        QueryRowNameResolver? rowNameResolver = null,
        PredicateAnalysis? analyzedWhere = null,
        ExistsSubqueryRegistry? existsSubqueries = null,
        bool isDistinct = false,
        SelectQuery? selectQuery = null,
        IReadOnlyList<SemiJoinSpec>? semiJoinSpecs = null,
        IReadOnlySet<string>? locateColumns = null,
        bool exclusivePredicateLocks = false,
        IReadOnlyDictionary<NodeAst, PreparedInSet>? preparedInSets = null,
        Queries.SingleTableRequiredColumnsMemo? requiredColumnsMemo = null,
        CancellationToken cancellationToken = default,
        Diagnostics.StatementProbe? probe = null,
        Transactions.RetryableAbortSink? retryableAborts = null)
    {
        TxnState = txnState;
        DatabaseName = databaseName;
        TableName = tableName;
        IndexName = index;
        Projection = projection;
        Filters = filters;
        Where = where;
        OrderBy = orderBy;
        GroupBy = groupBy;
        Having = having;
        Limit = limit;
        Offset = offset;
        IsDistinct = isDistinct;
        Parameters = parameters;
        RowNameResolver = rowNameResolver;
        AnalyzedWhere = analyzedWhere;
        ExistsSubqueries = existsSubqueries;
        SelectQuery = selectQuery;
        SemiJoinSpecs = semiJoinSpecs;
        LocateColumns = locateColumns;
        ExclusivePredicateLocks = exclusivePredicateLocks;
        PreparedInSets = preparedInSets;
        RequiredColumnsMemo = requiredColumnsMemo;
        CancellationToken = cancellationToken;
        Probe = probe;
        RetryableAborts = retryableAborts;
    }

    /// <summary>
    /// A copy of this ticket for the database <paramref name="databaseName"/>. The typed query entry point takes the
    /// edition off a <c>database@edition</c> name and runs the copy.
    /// </summary>
    internal QueryTicket WithDatabaseName(string databaseName) => new(
        TxnState, databaseName, TableName, IndexName, Projection, Filters, Where, OrderBy, Limit, Offset, Parameters,
        GroupBy, Having, RowNameResolver, AnalyzedWhere, ExistsSubqueries, IsDistinct, SelectQuery, SemiJoinSpecs,
        LocateColumns, ExclusivePredicateLocks, PreparedInSets, RequiredColumnsMemo, CancellationToken, Probe,
        RetryableAborts)
    {
        RowLocking = RowLocking,
        BoundLayout = BoundLayout,
        WritesLocatedRows = WritesLocatedRows,
    };
}
