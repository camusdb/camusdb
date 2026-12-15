/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Controllers.Queries.Spill;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Reads the rows of one join leaf — a base table, an index walk, an IN-list probe, or a
/// materialized derived table — and hands them to whichever join operator asked. It is the only
/// one place a join leaf reads storage, so a change to how a leaf scans, decodes, or records its
/// dependencies has one home.
///
/// <para>The join strategies that only consume rows — nested loop, hash, merge, and Grace hash —
/// read every row through this class and touch neither <see cref="KvTableStore"/> nor
/// <see cref="RowEncoder"/> themselves. Three other classes do still read storage directly,
/// because each drives a different access pattern:
/// <see cref="IndexNestedLoopJoinOperator"/> walks an index per outer row,
/// <see cref="BroadcastHashProbeExecutor"/> and <see cref="JoinFragmentProbeExecutor"/> scan one
/// placement span each, and <see cref="JoinLeafRowPage"/> performs the batched row fetch this
/// class and the index probe share.</para>
///
/// <para><b>Dependency-collection scaffolding:</b> every scan here reads <c>plan.DepCollector</c>
/// and calls <c>deps?.RecordRange / RecordPoint / RecordSchema</c>. Those calls are currently
/// no-ops, because a join plan never assigns a collector (see <see cref="QueryJoinExecutor"/> for
/// why the join path bypasses the result cache). They are kept deliberately: when the
/// multi-keyspace cache fence lands, the join cache path assigns a collector and this
/// instrumentation starts recording with no further change here.</para>
///
/// <para><b>Runtime counters:</b> every read method takes an optional <see cref="PlanNodeStats"/>,
/// the counters of the plan node the read is charged to. A leaf scan passes its own node's; a join
/// operator reading its right side passes the join node's, because the right side has no node of
/// its own (see <see cref="PlanNodeStats"/>). The argument is null unless the statement runs under
/// EXPLAIN (ANALYZE). The statement's slow-query-log probe (<c>plan.Ticket.Probe</c>) is counted at
/// the same sites, so a join reports the rows it read exactly as a single-table scan does.</para>
///
/// <para><b>Locks:</b> every leaf takes the predicate lock a single-table scan of the same shape takes,
/// before it reads (see <c>docs/transactions-locking-and-isolation.md</c> §6.2): a shared lock over the
/// whole row range for a table scan, over the whole index range for an index walk, over the bounded
/// range for an index range scan, and over the range of each value for an IN-list scan (see <see cref="InListSeekLocks"/>). The lock fires only for
/// a Serializable read-write transaction, where it is the phantom fence of strict two-phase locking:
/// without it a key the join read as absent could be inserted by another transaction before this one
/// ends, and a second read of the same join in the same transaction would see it. The rows a leaf
/// then fetches are point-locked by <see cref="JoinLeafRowPage"/>, so the lock set a join leaves is
/// the one the equivalent single-table scan leaves.</para>
///
/// <para>Nothing in this class is thread-safe. A scan builds its layouts and its decode state
/// lazily and reuses them across rows, so one scan belongs to one consumer.</para>
/// </summary>
internal sealed class JoinLeafScanner
{
    private readonly JoinExecutionServices services;

    private readonly DerivedTableExecutor derivedTableExecutor;

    public JoinLeafScanner(JoinExecutionServices services, DerivedTableExecutor derivedTableExecutor)
    {
        this.services = services;
        this.derivedTableExecutor = derivedTableExecutor;
    }

    /// <summary>
    /// Reads the right side of a join: a full scan of a base table, or the materialized rows of a
    /// derived table. <paramref name="stats"/> is the join node's counters (null outside
    /// EXPLAIN (ANALYZE)); a nested-loop join calls this once per left row, so its counters show
    /// every re-read.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ScanJoinRightSource(
        BoundJoinRightSource source,
        NodeAst? executionFilter,
        QueryPlan plan,
        PlanNodeStats? stats = null)
    {
        if (source.Table is not null)
        {
            await foreach (QueryResultRow row in ScanBoundTable(source.Table, executionFilter, plan, stats: stats).ConfigureAwait(false))
                yield return row;

            yield break;
        }

        await foreach (QueryResultRow row in ScanDerivedTable(source.Derived!, executionFilter, plan).ConfigureAwait(false))
            yield return row;
    }

    /// <summary>
    /// Reads a <c>LATERAL</c> right side for one left row of a nested-loop join, see
    /// <see cref="DerivedTableExecutor.StreamLateral"/>. Under EXPLAIN (ANALYZE), <paramref name="joinStats"/>
    /// is the join's counters, which count the run or the read of kept rows.
    /// </summary>
    internal IAsyncEnumerable<QueryResultRow> ScanLateralRightSource(
        BoundDerivedTableSource source,
        NodeAst? executionFilter,
        QueryPlan plan,
        IReadOnlyDictionary<string, ColumnValue> leftRow,
        PlanNodeStats? joinStats = null) =>
        derivedTableExecutor.StreamLateral(plan.Database, source, plan.Ticket, executionFilter, leftRow, joinStats);

    /// <summary>
    /// Adds the rows of a <c>LATERAL</c> body of expressions only for one left row to <paramref name="output"/>,
    /// less the rows the right filter drops; see <see cref="DerivedTableExecutor.EvaluateLateralExpressionsAsync"/>.
    /// </summary>
    internal ValueTask EvaluateLateralExpressionsAsync(
        BoundDerivedTableSource source,
        NodeAst? executionFilter,
        QueryPlan plan,
        IReadOnlyDictionary<string, ColumnValue> leftRow,
        List<QueryResultRow> output,
        LateralExpressionBody.ParameterBuffer parameterBuffer) =>
        derivedTableExecutor.EvaluateLateralExpressionsAsync(plan.Database, source, plan.Ticket, executionFilter, leftRow, output, parameterBuffer);

    internal async IAsyncEnumerable<QueryResultRow> ScanBoundTable(
        BoundTableSource source,
        NodeAst? executionFilter,
        QueryPlan plan,
        IReadOnlySet<string>? requiredColumns = null,
        PlanNodeStats? stats = null)
    {
        TableDescriptor table = source.Table;
        HLCTimestamp txId = plan.Ticket.TxnState.TransactionId;
        IReadOnlySet<string>? required = requiredColumns ?? JoinAliasMetadata.GetRequiredColumnsForAlias(plan, source.Alias);
        QueryDependencyCollector? deps = plan.DepCollector;
        CamusDB.Core.Diagnostics.StatementProbe? probe = plan.Ticket.Probe;
        RowEncoder.RowDecodeState rowDecodeState = new();
        RowLayout? qualifiedLayout = null;

        // The phantom fence of a Serializable read-write transaction: a shared lock over the whole row
        // range, taken before the scan exactly as the single-table scan takes it. A row of this table
        // another transaction inserts, changes or deletes is then held back until this one ends. Every
        // other isolation level and mode takes nothing here.
        await table.Store.AcquireRowRangeLockAsync(plan.Ticket.TxnState,
            exclusive: plan.Ticket.ExclusivePredicateLocks, cancellationToken: plan.Ticket.CancellationToken).ConfigureAwait(false);

        deps?.RecordRange(table.Store.RowKeySpace);
        deps?.RecordRange(table.Store.LargeValueKeySpace);
        deps?.RecordSchema(table.Id, JoinAliasMetadata.GetTableSchemaVersionForAlias(plan, source.Alias), table.Schema.ContentsGeneration);

        await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in table.Store.ScanRows(
            plan.Ticket.TxnState, cancellationToken: plan.Ticket.CancellationToken,
            largeValues: LargeValueFetch.Columns(table.Schema, required, JoinAliasMetadata.GetTableSchemaVersionForAlias(plan, source.Alias))).ConfigureAwait(false))
        {
            if (data.Length == 0)
                continue;

            deps?.RecordPoint(table.Store.RowPointKey(rowId));

            QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                table.Schema,
                txId,
                rowId,
                data,
            services.Options,
                required,
                JoinAliasMetadata.GetTableSchemaVersionForAlias(plan, source.Alias),
                rowDecodeState).ConfigureAwait(false);

            probe?.AddRowRead();
            if (stats is not null)
            {
                stats.KvScanEntries++;
                stats.RowsRead++;
            }

            if (executionFilter is not null)
            {
                qualifiedLayout ??= QueryRowMerger.BuildQualifiedLayout(row.Layout, source.Alias);
                IReadOnlyDictionary<string, ColumnValue> qualified = QueryRowMerger.QualifyRowAsQueryRow(row, qualifiedLayout);

                if (!await services.Filterer.MeetWhereAsync(executionFilter, qualified, plan.Ticket, plan.Database).ConfigureAwait(false))
                    continue;
            }

            yield return new QueryResultRow(rowId, row);
        }
    }

    /// <summary>
    /// Scans a table in join-key order by walking its secondary index from the first entry to
    /// the last. Used by <see cref="MergeJoinOperator.ExecuteMergeJoin"/> when the planner detected free ordering
    /// on the right side (a <see cref="TableScanSource.ForcedIndex"/> node). Row ids are collected
    /// in index order and each page is fetched in one batch call (see <see cref="JoinLeafRowPage"/>);
    /// deleted or empty rows are skipped.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ScanBoundTableByIndex(
        BoundTableSource source,
        TableIndexSchema index,
        NodeAst? executionFilter,
        QueryPlan plan,
        PlanNodeStats? stats = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        TableDescriptor table = source.Table;
        ColumnType[] keyTypes = JoinAliasMetadata.GetIndexColumnTypes(table, index, JoinAliasMetadata.GetTableLayoutForAlias(plan, source.Alias));
        QueryDependencyCollector? deps = plan.DepCollector;

        bool unique = index.Type == IndexType.Unique;

        deps?.RecordRange(table.Store.IndexKeySpace(index.KvId));
        deps?.RecordSchema(table.Id, JoinAliasMetadata.GetTableSchemaVersionForAlias(plan, source.Alias), table.Schema.ContentsGeneration);

        using CancellationTokenSource? linked = JoinCancellation.Link(plan, cancellationToken);
        CancellationToken scanToken = linked?.Token ?? plan.Ticket.CancellationToken;
        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;

        // Phantom fence over the whole index range, as the single-table full index scan takes it.
        await table.Store.AcquireIndexRangeLockAsync(plan.Ticket.TxnState, index.KvId,
            exclusive: plan.Ticket.ExclusivePredicateLocks, cancellationToken: scanToken).ConfigureAwait(false);

        JoinLeafRowPage page = new(services, plan, source, executionFilter, stats: stats, index: index);

        await foreach ((CompositeColumnValue entryKey, ObjectIdValue rowId, ReadOnlyMemory<byte> _) in Diagnostics.TableIndexUsage.Count(table.Store.IndexUsage, index.KvId, table.Store.ScanIndex(
            plan.Ticket.TxnState,
            index.KvId,
            keyTypes,
            from: null, to: null, unique: unique, cancellationToken: scanToken)).ConfigureAwait(false))
        {
            scanToken.ThrowIfCancellationRequested();
            statementDeadline?.ThrowIfExpired();

            if (stats is not null)
                stats.KvScanEntries++;

            // Recorded before the fetch, per row id, exactly as the per-entry path did: a later update
            // to a non-indexed projected column must invalidate this result even if the row is skipped.
            deps?.RecordPoint(table.Store.RowPointKey(rowId));

            page.Add(rowId, entryKey);

            if (!page.IsFull)
                continue;

            await foreach (QueryResultRow row in page.FlushAsync(scanToken).ConfigureAwait(false))
                yield return row;
        }

        if (page.Count > 0)
        {
            await foreach (QueryResultRow row in page.FlushAsync(scanToken).ConfigureAwait(false))
                yield return row;
        }
    }

    /// <summary>
    /// Executes a bounded index range scan for a join leaf node, fetching the primary rows one page
    /// at a time (see <see cref="JoinLeafRowPage"/>) and applying the residual execution filter (if
    /// any). Used when <see cref="JoinQueryPlanner"/> chose an index range scan for this leaf.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ScanBoundTableByIndexRange(
        IndexRangeScanNode rangeNode,
        QueryPlan plan,
        PlanNodeStats? stats = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        BoundTableSource source = rangeNode.BoundSource!;
        TableDescriptor table = source.Table;
        ColumnType[] keyTypes = JoinAliasMetadata.GetIndexColumnTypes(table, rangeNode.Index, JoinAliasMetadata.GetTableLayoutForAlias(plan, source.Alias));
        QueryDependencyCollector? deps = plan.DepCollector;

        bool unique = rangeNode.Index.Type == IndexType.Unique;

        // Index range scan: the index bucket range covers membership phantoms; per-row point
        // deps cover updates to non-indexed projected columns.
        deps?.RecordRange(table.Store.IndexKeySpace(rangeNode.Index.KvId));
        deps?.RecordSchema(table.Id, JoinAliasMetadata.GetTableSchemaVersionForAlias(plan, source.Alias), table.Schema.ContentsGeneration);

        using CancellationTokenSource? linked = JoinCancellation.Link(plan, cancellationToken);
        CancellationToken scanToken = linked?.Token ?? plan.Ticket.CancellationToken;
        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;

        // Phantom fence over exactly the scanned sub-range, as the single-table range scan takes it;
        // a prefix bound spans every row of the prefix (keyColumnCount).
        await table.Store.AcquireBoundedIndexRangeLockAsync(
            plan.Ticket.TxnState, rangeNode.Index.KvId,
            rangeNode.FromBound, rangeNode.FromInclusive,
            rangeNode.ToBound, rangeNode.ToInclusive,
            unique, exclusive: plan.Ticket.ExclusivePredicateLocks,
            cancellationToken: scanToken,
            keyColumnCount: rangeNode.Index.Columns.Length).ConfigureAwait(false);

        JoinLeafRowPage page = new(services, plan, source, rangeNode.ExecutionFilter, stats: stats, index: rangeNode.Index);

        await foreach ((CompositeColumnValue entryKey, ObjectIdValue rowId, ReadOnlyMemory<byte> _) in Diagnostics.TableIndexUsage.Count(table.Store.IndexUsage, rangeNode.Index.KvId, table.Store.ScanIndex(
            plan.Ticket.TxnState,
            rangeNode.Index.KvId,
            keyTypes,
            from: rangeNode.FromBound,
            to: rangeNode.ToBound,
            fromInclusive: rangeNode.FromInclusive,
            toInclusive: rangeNode.ToInclusive,
            unique: unique, cancellationToken: scanToken,
            boundsInIndexOrder: true)).ConfigureAwait(false))
        {
            scanToken.ThrowIfCancellationRequested();
            statementDeadline?.ThrowIfExpired();

            if (stats is not null)
                stats.KvScanEntries++;

            deps?.RecordPoint(table.Store.RowPointKey(rowId));

            page.Add(rowId, entryKey);

            if (!page.IsFull)
                continue;

            await foreach (QueryResultRow row in page.FlushAsync(scanToken).ConfigureAwait(false))
                yield return row;
        }

        if (page.Count > 0)
        {
            await foreach (QueryResultRow row in page.FlushAsync(scanToken).ConfigureAwait(false))
                yield return row;
        }
    }

    /// <summary>
    /// Executes an IN-list index scan for a join leaf node. Each value seeks
    /// <see cref="IndexInListScanNode.SeekKey"/>: the equality prefix, then the value. When that key
    /// is the whole key of a unique index, the seek is one <c>LookupUnique</c>; every other index
    /// (non-unique, or a unique index with key columns after the list column) performs one
    /// equality range scan per value. Duplicate row IDs are suppressed across all values, on the
    /// index side, before a row id is buffered. The surviving ids are fetched one page at a time
    /// (see <see cref="JoinLeafRowPage"/>) and the residual
    /// <see cref="IndexInListScanNode.ExecutionFilter"/> (if any) is applied after each row is
    /// decoded, using the alias-qualified row.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ScanBoundTableByInList(
        IndexInListScanNode inListNode,
        QueryPlan plan,
        PlanNodeStats? stats = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        BoundTableSource source = inListNode.BoundSource!;
        TableDescriptor table = source.Table;
        ColumnType[] keyTypes = JoinAliasMetadata.GetIndexColumnTypes(table, inListNode.Index, JoinAliasMetadata.GetTableLayoutForAlias(plan, source.Alias));
        // isUnique selects the point-lookup arm: the seek key (prefix, value) is the whole key of a
        // unique index. A unique index with key columns after the list column takes the range arm:
        // a point lookup of a partial key finds nothing.
        bool isUnique = inListNode.IsPointLookup;
        bool uniqueEntries = inListNode.Index.Type == IndexType.Unique;
        HashSet<ObjectIdValue> seen = new();
        QueryDependencyCollector? deps = plan.DepCollector;

        // IN-list scan: record the index bucket once (covers all per-value range probes) and schema.
        deps?.RecordRange(table.Store.IndexKeySpace(inListNode.Index.KvId));
        deps?.RecordSchema(table.Id, JoinAliasMetadata.GetTableSchemaVersionForAlias(plan, source.Alias), table.Schema.ContentsGeneration);

        using CancellationTokenSource? linked = JoinCancellation.Link(plan, cancellationToken);
        CancellationToken scanToken = linked?.Token ?? plan.Ticket.CancellationToken;
        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;

        // Phantom fence, as the single-table IN-list scan takes it: a point lookup locks its own
        // key in LookupUnique, present or absent; a range seek locks the range of each value, or one
        // span over all the values when the list is too long for one lock each (see InListSeekLocks).
        bool lockEachValue = !isUnique && await InListSeekLocks.BeginAsync(
            table, inListNode, plan.Ticket.TxnState,
            plan.Ticket.ExclusivePredicateLocks, scanToken).ConfigureAwait(false);

        // One page spans the whole IN list: ids are appended in list order (and, per value, in index
        // order), so a page can hold the tail of one value's matches and the head of the next. Order
        // and the index-side `seen` dedup are unaffected — both happen before an id is buffered.
        JoinLeafRowPage page = new(services, plan, source, inListNode.ExecutionFilter, stats: stats, index: inListNode.Index);

        // One index read for the whole IN list; each seek adds the entries it returns.
        Diagnostics.IndexUsageCounters? usage = table.Store.IndexUsage?.BeginRead(inListNode.Index.KvId);

        foreach (ColumnValue value in inListNode.Values)
        {
            scanToken.ThrowIfCancellationRequested();
            statementDeadline?.ThrowIfExpired();

            CompositeColumnValue lookupKey = inListNode.SeekKey(value);

            if (isUnique)
            {
                ObjectIdValue? rowId = await table.Store.LookupUnique(
                    plan.Ticket.TxnState, inListNode.Index.KvId, lookupKey, scanToken).ConfigureAwait(false);

                if (stats is not null)
                    stats.KvPointLookups++;

                if (rowId is not null)
                    usage?.AddEntriesRead(1);

                if (rowId is null || !seen.Add(rowId.Value))
                    continue;

                deps?.RecordPoint(table.Store.RowPointKey(rowId.Value));

                page.Add(rowId.Value, lookupKey);

                if (!page.IsFull)
                    continue;

                await foreach (QueryResultRow row in page.FlushAsync(scanToken).ConfigureAwait(false))
                    yield return row;
            }
            else
            {
                // Equality scan over one IN value: every entry whose leading key columns hold the
                // seek key. The helper picks a range that is non-empty in the index's own key order,
                // which a descending column reverses. When key columns follow the list column, the
                // key is a prefix bound, and ScanIndex extends it over those columns.
                (CompositeColumnValue toBound, bool toInclusive) = IndexScanSelector.EqualitySeekUpperBound(table, inListNode.Index, lookupKey);

                if (lockEachValue)
                    await InListSeekLocks.AcquireValueAsync(
                        table, inListNode.Index, lookupKey, toBound, toInclusive, plan.Ticket.TxnState,
                        plan.Ticket.ExclusivePredicateLocks, scanToken).ConfigureAwait(false);

                await foreach ((CompositeColumnValue entryKey, ObjectIdValue rowId, ReadOnlyMemory<byte> _) in Diagnostics.TableIndexUsage.CountInto(usage, table.Store.ScanIndex(
                    plan.Ticket.TxnState, inListNode.Index.KvId, keyTypes,
                    lookupKey, toBound, unique: uniqueEntries,
                    fromInclusive: true, toInclusive: toInclusive,
                    maxRows: null, cancellationToken: scanToken)).ConfigureAwait(false))
                {
                    scanToken.ThrowIfCancellationRequested();
                    statementDeadline?.ThrowIfExpired();

                    if (stats is not null)
                        stats.KvScanEntries++;

                    if (!seen.Add(rowId))
                        continue;

                    deps?.RecordPoint(table.Store.RowPointKey(rowId));

                    page.Add(rowId, entryKey);

                    if (!page.IsFull)
                        continue;

                    await foreach (QueryResultRow row in page.FlushAsync(scanToken).ConfigureAwait(false))
                        yield return row;
                }
            }
        }

        if (page.Count > 0)
        {
            await foreach (QueryResultRow row in page.FlushAsync(scanToken).ConfigureAwait(false))
                yield return row;
        }
    }

    /// <param name="readOnce">
    /// True when the caller reads this derived table exactly once, which is the case when its scan is
    /// the root of the plan. A set operation then streams instead of being materialized; any other
    /// caller, such as the inner side of a nested-loop join, may read it again and gets the kept rows.
    /// </param>
    /// <param name="setOperationStats">The per-operand row counts of a set operation, for EXPLAIN (ANALYZE).</param>
    /// <param name="windowStats">The window operator's counters of a windowed SELECT, for EXPLAIN (ANALYZE).</param>
    internal async IAsyncEnumerable<QueryResultRow> ScanDerivedTable(
        BoundDerivedTableSource source,
        NodeAst? executionFilter,
        QueryPlan plan,
        [EnumeratorCancellation] CancellationToken ct = default,
        bool readOnce = false,
        SetOperationStats? setOperationStats = null,
        WindowStats? windowStats = null)
    {
        // A LATERAL derived table has rows only for a left row, which the nested-loop join gives it.
        if (source.Lateral is not null)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"LATERAL derived table '{source.Alias}' was read without the left row it reads");
        }

        // The plan EXPLAIN built for this derived table's query, if any; the executor runs it in place of a
        // new plan, so EXPLAIN (ANALYZE) counts the rows that ran.
        ExplainedDerivedTable? explained = plan.ExplainedDerivedTables?.For(source);

        // A windowed SELECT's derived table is read once too: its window operator already holds what
        // it must, and keeping its output again would copy every row a second time.
        // The reader of a recursive CTE streams too when it is read once: a LIMIT over a recursion with
        // no end must stop it, as in PostgreSQL, and keeping the rows first would run it to its limit.
        if (readOnce && (source.SetOperation is not null || source.Source.Windows is not null || ReadsRecursiveUnion(source)))
        {
            await foreach (QueryResultRow row in derivedTableExecutor
                .Stream(plan.Database, source, plan.Ticket, executionFilter, setOperationStats, windowStats, explained)
                .WithCancellation(ct)
                .ConfigureAwait(false))
                yield return row;

            yield break;
        }

        // The work table of a recursive CTE is kept by the recursive UNION already, so a read, and a
        // re-read by a join, streams those rows and copies nothing.
        if (source.Source.WorkTable is not null)
        {
            await foreach (QueryResultRow row in derivedTableExecutor
                .Stream(plan.Database, source, plan.Ticket, executionFilter)
                .WithCancellation(ct)
                .ConfigureAwait(false))
                yield return row;

            yield break;
        }

        // A function in FROM is streamed, never materialized: its rows cost no I/O to make again,
        // and a series can be far larger than memory (LIMIT 10 over a billion-row series must return
        // at once). A join that re-reads it simply generates it again.
        if (source.Source.Function is { } call)
        {
            // A volatile function (an extension that declares it) may yield other rows on a second
            // call, so its output is kept for the statement after the first read: every re-read of a
            // join's inner side then sees the same rows. Spill rules apply to the kept rows.
            if (TableFunctionRegistry.Resolve(call.FunctionName, call.Arguments.Count).IsVolatile)
            {
                if (!plan.DerivedMaterializations.TryGetValue(source, out SpillableRowList? spooled))
                {
                    spooled = await SpoolTableFunctionAsync(source, call, executionFilter, plan, ct).ConfigureAwait(false);
                    plan.DerivedMaterializations[source] = spooled;
                }

                await foreach (QueryResultRow row in spooled.EnumerateAsync(ct).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            await foreach (QueryResultRow row in ScanTableFunction(source, call, executionFilter, plan, ct).ConfigureAwait(false))
                yield return row;

            yield break;
        }

        if (!plan.DerivedMaterializations.TryGetValue(source, out SpillableRowList? rows))
        {
            rows = await derivedTableExecutor
                .MaterializeAsync(plan.Database, source, plan.Ticket, executionFilter, explained)
                .ConfigureAwait(false);
            plan.DerivedMaterializations[source] = rows;
        }

        await foreach (QueryResultRow row in rows.EnumerateAsync(ct).ConfigureAwait(false))
            yield return row;
    }

    /// <summary>
    /// True when <paramref name="source"/> is a CTE reference whose query only passes a recursive UNION
    /// through (<c>SELECT *</c> over it), which is the form the parser gives every reader of a
    /// recursive CTE.
    /// </summary>
    private static bool ReadsRecursiveUnion(BoundDerivedTableSource source) =>
        source.SetOperation is null
        && source.Source.Function is null
        && source.Source.WorkTable is null
        && BoundSetOperation.PassedThrough(source.InnerBound) is { Source.WorkTable: not null };

    /// <summary>
    /// Streams the rows of a function in <c>FROM</c> (see <see cref="TableFunctionSource"/>). The
    /// arguments are evaluated once, with the statement's parameters, before the first row. Nothing
    /// here touches storage, so the scan takes no lock and records nothing in the read set.
    /// <para>The pushed-down filter is applied per row the same way a materialized derived table
    /// applies it, so a predicate on the series column filters before the join sees the row.
    /// Cancellation is checked every <see cref="TableFunction.CancellationCheckInterval"/> rows (each row
    /// for an extension function, whose values can be slow), because a filter that rejects every row
    /// would otherwise loop without ever reaching a consumer that checks it.</para>
    /// <para>The row past <see cref="CamusDBOptions.MaxTableFunctionRows"/> fails the statement with
    /// <see cref="CamusDBErrorCodes.TableFunctionRowLimitExceeded"/>. The count starts at zero for each
    /// read, and it includes the rows that the filter drops. A consumer that stops early, such as a
    /// <c>LIMIT</c>, ends the read before the limit.</para>
    /// </summary>
    private async IAsyncEnumerable<QueryResultRow> ScanTableFunction(
        BoundDerivedTableSource source,
        TableFunctionSource call,
        NodeAst? executionFilter,
        QueryPlan plan,
        [EnumeratorCancellation] CancellationToken ct)
    {
        TableFunction function = TableFunctionRegistry.Resolve(call.FunctionName, call.Arguments.Count);

        ColumnValue[] arguments = TableFunctionEvaluation.EvaluateArguments(call, plan.Ticket.Parameters);

        RowLayout layout = RowLayout.ForColumns(call.ColumnNames);

        bool qualifyForFilter = executionFilter is not null
                                && plan.Ticket.RowNameResolver is { } resolver
                                && resolver.UsesQualifiedRowKeys();
        RowLayout? qualifiedLayout = qualifyForFilter ? QueryRowMerger.BuildQualifiedLayout(layout, source.Alias) : null;

        CancellationToken statementToken = plan.Ticket.CancellationToken;
        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;
        int checkInterval = function.CancellationCheckInterval;
        int untilCheck = checkInterval;

        long maxRows = plan.Database.Options.MaxTableFunctionRows;
        long made = 0;

        // The foreach disposes the function's enumerator when the consumer stops early (a LIMIT, a
        // cancel, an error above this scan), which is what runs a finally block in an extension's
        // iterator method.
        foreach (ColumnValue[] values in function.GenerateRows(arguments))
        {
            if (++made > maxRows && maxRows > 0)
                throw new CamusDBException(
                    CamusDBErrorCodes.TableFunctionRowLimitExceeded,
                    $"Function '{call.FunctionName}' in FROM made more than {maxRows} rows (max_table_function_rows). " +
                    "Narrow the arguments, add a LIMIT that stops the read, or raise the setting");

            if (--untilCheck == 0)
            {
                untilCheck = checkInterval;
                statementToken.ThrowIfCancellationRequested();
                statementDeadline?.ThrowIfExpired();
                ct.ThrowIfCancellationRequested();
            }

            QueryRow row = new(default, layout, values);

            if (executionFilter is not null)
            {
                IReadOnlyDictionary<string, ColumnValue> evalRow = qualifiedLayout is not null
                    ? QueryRowMerger.QualifyRowAsQueryRow(row, qualifiedLayout)
                    : row;

                if (!await services.Filterer.MeetWhereAsync(executionFilter, evalRow, plan.Ticket, plan.Database).ConfigureAwait(false))
                    continue;
            }

            yield return new QueryResultRow(default, row);
        }
    }

    /// <summary>
    /// Runs a volatile function scan once into a <see cref="SpillableRowList"/> that the plan owns and
    /// disposes with its other materializations. On a failure the partial list is disposed here, the
    /// same rule <see cref="DerivedTableExecutor.MaterializeAsync"/> follows.
    /// </summary>
    private async Task<SpillableRowList> SpoolTableFunctionAsync(
        BoundDerivedTableSource source,
        TableFunctionSource call,
        NodeAst? executionFilter,
        QueryPlan plan,
        CancellationToken ct)
    {
        SpillableRowList rows = new(QueryExecutionContext.For(plan.Database, plan.Ticket));

        try
        {
            await foreach (QueryResultRow row in ScanTableFunction(source, call, executionFilter, plan, ct).ConfigureAwait(false))
                await rows.AddAsync(row, ct).ConfigureAwait(false);

            await rows.SealAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            await rows.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        return rows;
    }
}
