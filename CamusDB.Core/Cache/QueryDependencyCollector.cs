
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// What one cached statement read, and the fence of each table that it read. Every plan of the statement
/// records in the same collector: the plan of the outer query and the plans of its derived tables,
/// subqueries and set operation branches. They reach it through the transaction of the statement
/// (<see cref="CamusDB.Core.Transactions.KvTransaction.DependencyCollector"/>).
///
/// <para><b>First-touch fence.</b> The first record for a table takes the fence of that table from the
/// <see cref="CachePublishGate"/> (<see cref="TouchTable(KvTableStore)"/>), so a scan must record before it
/// reads its first row. The fence belongs to the read, because only the read knows its table. A list of
/// tables made before the run misses a table that a nested query reads, and a write to that table would then
/// leave the entry in place. The fence covers the row keyspace alone: the gate counts every write to a table
/// for that keyspace, also when the statement read an index.</para>
///
/// <para>A fence that is taken late is as safe as one taken at the start. A write that committed before the
/// touch and that the statement does not see has a commit time above the snapshot of the statement, and
/// <see cref="PublishBlocked"/> is set. The gate compares a write after the touch with the reads of the statement
/// (<see cref="CacheWrite.IsMissingFrom"/>).</para>
///
/// <para><b>No read without a record.</b> The store asks the collector about each read of the statement
/// (<see cref="CheckRead"/>). A read path that forgot its record would give an entry that a write to its table
/// does not evict, and no error would show it. Such a read refuses the entry instead.</para>
///
/// <para><b>Design contract:</b></para>
/// <list type="bullet">
///   <item><description>
///     Table-scan paths record the entire row-bucket keyspace as a range dep
///     (<c>{dbId}:{tableId}|r</c>). Every write to the table matches it, so the keys of the rows
///     are recorded for a strict entry only (<see cref="RecordRow"/>).
///   </description></item>
///   <item><description>
///     Index-scan paths record the index bucket keyspace (<c>{dbId}:{tableId}|i:{indexId}</c>)
///     as a range dep plus each fetched row's point dep. Both must be present: the index range
///     catches phantom inserts / membership changes; the row point catches updates to columns that
///     the index does not hold. A covering scan fetches no row and records the row keys for a strict
///     entry only (<see cref="RecordCoveredRow"/>).
///   </description></item>
///   <item><description>
///     A strict entry also records the interval of each index read (<see cref="RecordIndexRead"/>), because its check
///     reads the store again and must not read the whole index.
///   </description></item>
///   <item><description>
///     <see cref="CamusDBOptions.QueryResultCacheMaxPointDeps"/> caps the row keys of all tables
///     together. No row is left out at the cap: an entry records the whole row range of the table in
///     the place of its row keys, and a strict entry is refused.
///   </description></item>
///   <item><description>
///     <see cref="CamusDBOptions.QueryResultCacheMaxDeps"/> caps the total dep count across all
///     three categories. If the total is exceeded, <see cref="CapExceeded"/> is set and
///     <see cref="Build"/> returns <see cref="QueryDependencySet.Empty"/> — the caller must
///     bypass publish rather than store an incomplete dep set.
///   </description></item>
///   <item><description>
///     <see cref="CamusDBOptions.QueryResultCacheMaxRanges"/> caps the number of distinct range
///     deps. Unlike point deps, a truncated range set cannot provide conservative coverage —
///     a missing range means writes into that keyspace go undetected. Overflow sets
///     <see cref="CapExceeded"/> and the caller must bypass publish.
///   </description></item>
/// </list>
///
/// <para><b>Thread safety:</b> every member takes one lock. The operators of a statement record one after the
/// other, because the parallel parts of a scan leave the records to the consumer of their rows. A second
/// statement of the same transaction can record while the first still reads, and
/// <see cref="Seal"/> must give one consistent answer.</para>
/// </summary>
internal sealed class QueryDependencyCollector
{
    /// <summary>Configuration for this engine; injected, never ambient.</summary>
    private readonly CamusDBOptions options;

    private readonly CachePublishGate gate;

    /// <summary>
    /// The fence of each touched table. Only this object gives it to the gate for a new table, and it does so under
    /// <c>_sync</c>.
    /// </summary>
    private readonly CacheGenerationToken fence;

    private readonly bool strict;

    /// <param name="gate">The gate of the cache that the statement publishes to.</param>
    /// <param name="readTimestamp">
    /// The snapshot that every read of the statement uses, or Zero when it reads the latest committed values.
    /// </param>
    /// <param name="options">The caps of the entry.</param>
    /// <param name="strict">
    /// True for an entry that is checked against the store at each hit. It finds a deleted row only through the
    /// key of the row, so it needs the key of every row that the result rests on.
    /// </param>
    public QueryDependencyCollector(CachePublishGate gate, HLCTimestamp readTimestamp, CamusDBOptions options, bool strict = false)
    {
        this.gate = gate;
        fence = new CacheGenerationToken(readTimestamp);
        this.options = options;
        this.strict = strict;
    }

    private readonly Lock _sync = new();

    /// <summary>True after <see cref="Seal"/>. The gate then reads the sets with no lock, so they must not change.</summary>
    private bool _sealed;

    private QueryCacheBypassReason _blockReason;

    private bool _sawWriteInProgress;

    private readonly HashSet<string> _rangeDeps  = new(StringComparer.Ordinal);
    
    private readonly HashSet<string> _pointDeps  = new(StringComparer.Ordinal);
    
    private readonly List<(string TableId, int SchemaVersion, long ContentsGeneration)> _schemaDeps = new();

    /// <summary>The most intervals that one entry keeps. The check reads that many with one call.</summary>
    internal const int MaxIndexReads = KvStoreConstants.ProbeBatchMaxKeys;

    /// <summary>The intervals that a strict entry read of each index. Null for an index that is checked whole.</summary>
    private readonly Dictionary<string, HashSet<KeyInterval>?> _indexReads = new(StringComparer.Ordinal);

    private int _indexReadCount;

    /// <summary>The row keyspace of each table in <see cref="_schemaDeps"/>, because the store does not know a table id.</summary>
    private readonly HashSet<string> _schemaKeySpaces = new(StringComparer.Ordinal);

    private string? _unrecordedRead;

    private bool _capExceeded;

    /// <summary>True when a record changes nothing: the entry is refused already, or the statement ended.</summary>
    private bool IgnoresRecords => _capExceeded || _sealed;

    /// <summary>
    /// True if any dep cap was exceeded. When true, <see cref="Build"/> returns
    /// <see cref="QueryDependencySet.Empty"/> and the caller must bypass publish.
    /// </summary>
    public bool CapExceeded
    {
        get { lock (_sync) return _capExceeded; }
    }

    /// <summary>
    /// True when the result must not become an entry, whatever the gate says at the publish: a write with unknown keys
    /// to a touched table had no outcome, a write above the snapshot of the statement was committed before the
    /// touch, another statement took over the transaction, or a read had no record. It stays set.
    /// </summary>
    public bool PublishBlocked
    {
        get { lock (_sync) return _blockReason != QueryCacheBypassReason.None; }
    }

    /// <summary>
    /// True when a write to a touched table had no outcome at the touch and its keys are not known. Every result of the
    /// table can lack it. The cached read path reports this case as a bypass when it finds it before the statement
    /// runs. A write with known keys is not reported here: the gate compares it at the publish.
    /// </summary>
    public bool SawWriteInProgress
    {
        get { lock (_sync) return _sawWriteInProgress; }
    }

    /// <summary>
    /// Takes the fence of a table at its first touch (<see cref="CachePublishGate.BeginRead"/>). A later touch of
    /// the same table changes nothing, because the first one is the only one from before every read of the table.
    /// The record methods call it.
    /// </summary>
    public void TouchTable(KvTableStore store) => TouchTable(store.RowKeySpace);

    /// <inheritdoc cref="TouchTable(KvTableStore)"/>
    /// <param name="rowKeySpace">The row keyspace of the table (<c>{dbId}:{tableId}|r</c>).</param>
    internal void TouchTable(string rowKeySpace)
    {
        lock (_sync)
            TouchTableLocked(rowKeySpace);
    }

    private void TouchTableLocked(string rowKeySpace)
    {
        if (_sealed || fence.Generations.ContainsKey(rowKeySpace))
            return;

        CachePublishGate.Observation observed = gate.BeginRead(fence, rowKeySpace);

        _sawWriteInProgress |= observed.WriteInProgress;

        if (observed.WriteInProgress || observed.CommittedAfterRead)
            BlockLocked(QueryCacheBypassReason.InFlightWrite);
    }

    /// <summary>True when the statement recorded a read of <paramref name="store"/>, so its fence is taken.</summary>
    internal bool HasTouched(KvTableStore store)
    {
        lock (_sync)
            return fence.Generations.ContainsKey(store.RowKeySpace);
    }

    /// <summary>
    /// Refuses the entry when the statement reads something that it did not record. The store calls it before
    /// each read, and a correct scan recorded the range and the schema version before that.
    ///
    /// <para>The row keys are not checked here. A scan that stops early fetched rows that it never looked at,
    /// and those rows need no record.</para>
    ///
    /// <para>One correct statement can fail the check: a cursor of the same transaction that was open before
    /// this statement started, and that goes on while this one is open. Its later reads belong to a scan that
    /// this collector did not see start. The refused entry costs one more miss.</para>
    /// </summary>
    /// <param name="rowKeySpace">The row keyspace of the table that is read.</param>
    /// <param name="keyspaceBucket">
    /// The bucket that a scan or an index lookup reads. Null for a read of rows by their ids: the ids come from
    /// a scan that was checked itself.
    /// </param>
    internal void CheckRead(string rowKeySpace, string? keyspaceBucket)
    {
        lock (_sync)
        {
            // After a cap is passed the records are dropped, and the entry is refused for that reason.
            if (IgnoresRecords)
                return;

            if (_schemaKeySpaces.Contains(rowKeySpace) && (keyspaceBucket is null || _rangeDeps.Contains(keyspaceBucket)))
                return;

            _unrecordedRead ??= keyspaceBucket ?? rowKeySpace;
            BlockLocked(QueryCacheBypassReason.UnrecordedRead);
        }
    }

    /// <summary>The keyspace of the first read that had no record, or null. A test names it in its message.</summary>
    internal string? UnrecordedRead
    {
        get { lock (_sync) return _unrecordedRead; }
    }

    /// <summary>
    /// Refuses the publish for a reason that is not a write. The transaction calls it when a second cached
    /// statement starts while this one is open: the later reads of this statement then record in the other
    /// collector.
    /// </summary>
    internal void BlockPublish(QueryCacheBypassReason reason)
    {
        lock (_sync)
            BlockLocked(reason);
    }

    // The first reason is the one the response reports.
    private void BlockLocked(QueryCacheBypassReason reason)
    {
        if (_blockReason == QueryCacheBypassReason.None)
            _blockReason = reason;
    }

    /// <summary>
    /// Records a scan of the rows of a table. The keyspace of the out-of-line values is not recorded: a write of such a
    /// value always writes its row too.
    /// </summary>
    public void RecordRows(KvTableStore store) => RecordRange(store.RowKeySpace, store.RowKeySpace);

    /// <summary>Records a scan or a lookup of one index of a table.</summary>
    public void RecordIndex(KvTableStore store, string indexId) =>
        RecordRange(store.RowKeySpace, store.IndexKeySpace(indexId));

    /// <summary>
    /// Records the keys that one read of an index asks the store for. The index accessor calls it with the bounds that
    /// it reads. The caller of the accessor recorded the bucket itself (<see cref="RecordIndex"/>), and a write evicts by the
    /// bucket, so only a strict entry keeps the interval.
    /// </summary>
    internal void RecordIndexRead(string indexBucket, in KeyInterval interval)
    {
        if (!strict)
            return;

        lock (_sync)
        {
            if (IgnoresRecords)
                return;

            if (!_indexReads.TryGetValue(indexBucket, out HashSet<KeyInterval>? intervals))
                _indexReads[indexBucket] = intervals = [];

            if (intervals is null || intervals.Contains(interval))
                return;

            if (_indexReadCount == MaxIndexReads)
            {
                _indexReads[indexBucket] = null;
                _indexReadCount -= intervals.Count;
                return;
            }

            intervals.Add(interval);
            _indexReadCount++;
        }
    }

    /// <summary>
    /// Records the schema version that the plan decodes the rows of a table with, and the generation of the
    /// contents of the table.
    /// </summary>
    public void RecordSchema(TableDescriptor table, int schemaVersion) =>
        RecordSchema(table.Store.RowKeySpace, table.Id, schemaVersion, table.Schema.ContentsGeneration);

    /// <summary>
    /// Records a keyspace range as a dependency (table row bucket or index bucket).
    /// The bucket string must use the real KvTableStore format:
    /// <c>{dbId}:{tableId}|r</c> for rows, <c>{dbId}:{tableId}|i:{indexId}</c> for indexes.
    /// The row keyspace of its table is a parameter of its own, so no range is recorded without a fence.
    /// Scans call <see cref="RecordRows"/> and <see cref="RecordIndex"/>.
    ///
    /// <para>A range that is dropped has no replacement: a write into that keyspace would go undetected,
    /// violating the "dependency-complete or bypass" invariant. When <see cref="CamusDBOptions.QueryResultCacheMaxRanges"/>
    /// is reached, <see cref="CapExceeded"/> is set and <see cref="Build"/> returns
    /// <see cref="QueryDependencySet.Empty"/> so the caller bypasses publish.</para>
    /// </summary>
    internal void RecordRange(string rowKeySpace, string keyspaceBucket)
    {
        lock (_sync)
        {
            TouchTableLocked(rowKeySpace);
            RecordRangeLocked(keyspaceBucket);
        }
    }

    private void RecordRangeLocked(string keyspaceBucket)
    {
        if (IgnoresRecords) return;

        // If the bucket is already recorded, adding it to the HashSet is a no-op — skip the cap
        // check to avoid counting duplicates as new additions.
        if (_rangeDeps.Contains(keyspaceBucket))
            return;

        if (_rangeDeps.Count >= options.QueryResultCacheMaxRanges)
        {
            _capExceeded = true;
            return;
        }

        _rangeDeps.Add(keyspaceBucket);
        CheckTotalCap();
    }

    /// <summary>
    /// Records a row that the statement fetched from the rows of a table. An entry whose table has its whole row
    /// range recorded needs no key of a row, because every write to the table evicts it. A strict entry needs the key
    /// of every row: a delete leaves nothing in the range for the validation to find.
    ///
    /// <para>It takes no fence, because the scan that found the row recorded its range.</para>
    /// </summary>
    public void RecordRow(KvTableStore store, ObjectIdValue rowId)
    {
        lock (_sync)
        {
            if (NeedsRowKeysLocked(store.RowKeySpace))
                RecordPointLocked(store.RowKeySpace, store.RowPointKey(rowId));
        }
    }

    /// <summary>
    /// <see cref="RecordRow"/> for a caller that has the key of the row and no store. The tests of this class use it.
    /// </summary>
    internal void RecordPoint(string rowKeySpace, string rowKey)
    {
        lock (_sync)
        {
            if (NeedsRowKeysLocked(rowKeySpace))
                RecordPointLocked(rowKeySpace, rowKey);
        }
    }

    /// <summary>
    /// Records a row that a covering scan returned from the index alone. A strict entry needs it, because a
    /// delete removes the index entry too and leaves nothing for the scan of the index range to find. Any other
    /// entry does not get it: the range of the index covers every write that can change the row it returned, and
    /// the row key would let an update of a column outside the index evict the entry.
    /// </summary>
    public void RecordCoveredRow(KvTableStore store, ObjectIdValue rowId)
    {
        if (strict)
            RecordRow(store, rowId);
    }

    private bool NeedsRowKeysLocked(string rowKeySpace) => !IgnoresRecords && (strict || !_rangeDeps.Contains(rowKeySpace));

    private void RecordPointLocked(string rowKeySpace, string rowKey)
    {
        // A key that is recorded already costs nothing: a nested loop reads the same rows many times.
        if (_pointDeps.Count >= options.QueryResultCacheMaxPointDeps && !_pointDeps.Contains(rowKey))
        {
            if (strict)
                _capExceeded = true;
            else
                RecordRowRangeForKeysLocked(rowKeySpace);

            return;
        }

        _pointDeps.Add(rowKey);
        CheckTotalCap();
    }

    /// <summary>
    /// Records the row range of a table in the place of its row keys, because there is no room for one more. The keys
    /// must not be dropped without it: the range of an index does not match a write to a column outside the index.
    /// The keys of the table then serve nothing, and their removal makes room for the keys of other tables. A write of
    /// a large value also writes its row, so the range of the rows is sufficient.
    /// </summary>
    private void RecordRowRangeForKeysLocked(string rowKeySpace)
    {
        _pointDeps.RemoveWhere(key => KvKeyBuilder.IsInKeySpace(key, rowKeySpace));

        TouchTableLocked(rowKeySpace);
        RecordRangeLocked(rowKeySpace);
    }

    /// <summary>
    /// Records a schema version dependency — the table ID and the schema version the plan was
    /// built against. Duplicate (tableId, version) pairs are collapsed.
    /// </summary>
    internal void RecordSchema(string rowKeySpace, string tableId, int schemaVersion, long contentsGeneration = 0)
    {
        lock (_sync)
        {
            TouchTableLocked(rowKeySpace);
            RecordSchemaLocked(tableId, schemaVersion, contentsGeneration);

            if (!IgnoresRecords)
                _schemaKeySpaces.Add(rowKeySpace);
        }
    }

    private void RecordSchemaLocked(string tableId, int schemaVersion, long contentsGeneration)
    {
        if (IgnoresRecords) return;

        // Avoid duplicates
        for (int i = 0; i < _schemaDeps.Count; i++)
        {
            if (_schemaDeps[i].TableId == tableId)
                return;
        }

        _schemaDeps.Add((tableId, schemaVersion, contentsGeneration));
        CheckTotalCap();
    }

    /// <summary>
    /// Builds and returns an immutable <see cref="QueryDependencySet"/> from the collected facts.
    /// Returns <see cref="QueryDependencySet.Empty"/> if <see cref="CapExceeded"/> is true —
    /// the caller must bypass publish in that case.
    /// </summary>
    public QueryDependencySet Build()
    {
        lock (_sync)
        {
            if (_capExceeded)
                return QueryDependencySet.Empty;

            QueryDependencySet deps = new([.. _rangeDeps], [.. _pointDeps], [.. _schemaDeps]);

            if (_indexReadCount == 0)
                return deps;

            Dictionary<string, IReadOnlyList<KeyInterval>> indexReads = new(_indexReads.Count, StringComparer.Ordinal);

            foreach ((string bucket, HashSet<KeyInterval>? intervals) in _indexReads)
            {
                if (intervals is not null)
                    indexReads.Add(bucket, [.. intervals]);
            }

            return new QueryDependencySet(deps.RangeDeps, deps.PointDeps, deps.SchemaDeps) { IndexReads = indexReads };
        }
    }

    /// <summary>
    /// Gives the fence token and the dependencies of the entry, or the reason that there must be no entry.
    /// Call it after the last read. A later record changes nothing. The flags and the sets are read under one lock: a cap that is passed
    /// between a check and a build would give an entry with no dependencies, which no write evicts.
    /// </summary>
    /// <param name="token">The token to publish under; null when the answer is a reason.</param>
    /// <param name="deps">The dependencies of the entry; empty when the answer is a reason.</param>
    /// <returns><see cref="QueryCacheBypassReason.None"/> when the entry can go to the gate.</returns>
    public QueryCacheBypassReason Seal(out CacheGenerationToken? token, out QueryDependencySet deps)
    {
        lock (_sync)
        {
            token = null;
            deps = QueryDependencySet.Empty;
            _sealed = true;

            if (_capExceeded)
                return QueryCacheBypassReason.DependencyLimitExceeded;

            if (_blockReason != QueryCacheBypassReason.None)
                return _blockReason;

            fence.Reads = new StatementReads(_rangeDeps, _pointDeps);
            token = fence;
            deps = Build();
            return QueryCacheBypassReason.None;
        }
    }

    /// <summary>
    /// Ends the statement in the gate (<see cref="CachePublishGate.EndRead"/>). Call it after the publish, and also when
    /// there is none. A second call does nothing.
    /// </summary>
    public void Close()
    {
        lock (_sync)
        {
            _sealed = true;
            gate.EndRead(fence);
        }
    }

    private void CheckTotalCap()
    {
        int total = _rangeDeps.Count + _pointDeps.Count + _schemaDeps.Count;
        if (total > options.QueryResultCacheMaxDeps)
            _capExceeded = true;
    }
}
