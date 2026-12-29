/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections;
using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries.Spill;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Runs a <see cref="SemiJoinNode"/>: for each outer row of its input stream, decides from the inner
/// table whether to emit the row, by the rules of its <see cref="SemiJoinMode"/>. It emits each outer
/// row unchanged and in input order, whatever the method.
///
/// <para><b>Hash.</b> One scan of the inner table, with the inner filter, builds a hash table of the
/// inner keys (<see cref="JoinHashTable"/>): the distinct keys alone when there is no residual
/// condition, the decoded inner rows when there is one. The same scan records whether the inner side
/// has a row and whether it has a NULL key, the two facts <see cref="SemiJoinMode.NullAwareAnti"/>
/// needs. Each outer row then costs one lookup, so the statement reads the inner table once instead of
/// once for each outer row.</para>
///
/// <para><b>Spilled hash.</b> When the build passes the spill limit (<see cref="CamusDBOptions.SpillEffectiveThreshold"/>
/// rows or <see cref="CamusDBOptions.SpillThresholdBytes"/> estimated bytes) the in-memory table is
/// dropped and both sides are partitioned to files by a hash of the key (<see cref="GraceHashJoinOperator.PartitionIndex"/>),
/// so each partition decides its outer rows alone: equal keys share a partition. The two facts are
/// known when the inner side is partitioned, before the first outer row is judged. Outer rows with a
/// NULL key go to one extra file and are judged by the kind alone. To keep the input order, a route
/// file records the partition of each outer row; each partition yields one bit for each of its rows,
/// and the last pass reads the route file and the partitions together and emits the rows whose bit is
/// set. A partition whose build is still too large is partitioned again with a new seed, up to
/// <see cref="MaxGraceDepth"/> levels, and past that is decided by a nested loop over its two files.
/// Every file lives in one <see cref="SpillScope"/>, which a <c>finally</c> disposes, so a fault, a
/// cancellation or an abandoned enumeration deletes them.</para>
///
/// <para><b>Index lookup.</b> One lookup in the inner index for each outer row, with the row read when
/// the filter or the residual condition needs it. The inner key is the first key column of the index.
/// A unique index over that one column answers with a point lookup (<see cref="IsPointProbe"/>). Every
/// other index, a non-unique one or one with more key columns, answers with a scan of the entries that
/// start with the probe value. <see cref="SemiJoinMode.NullAwareAnti"/> over a column that can hold a
/// NULL first scans the inner table once for a NULL key, which is why the planner prefers the hash
/// method for it.</para>
///
/// <para><b>Fallback with spill off.</b> A build that passes <see cref="CamusDBOptions.HashJoinMaxBuildRows"/>
/// or <see cref="CamusDBOptions.HashJoinMaxBuildBytes"/> with spill off continues as an index lookup
/// when the node has an index, and otherwise scans the inner table for each outer row.</para>
///
/// <para><b>Locks.</b> Under Serializable read-write a scan of the inner table first takes the lock
/// over its whole row range, exclusive when the statement drives a write
/// (<see cref="QueryTicket.ExclusivePredicateLocks"/>), so an insert into the inner table that would
/// change the answer waits or conflicts. An index lookup takes the point lock of the key for a point
/// lookup, and the equality lock of the probe value for a scan, which covers every entry that starts
/// with the value. Other isolation levels and read-only snapshots take no lock.</para>
///
/// <para>The residual condition of a lifted EXISTS evaluates against the row
/// <see cref="CorrelatedRowMerger.MergeForEvaluation"/> builds from the inner and the outer row, with
/// the combined resolver of the subquery, as the per-row EXISTS path did. Only TRUE is a match.</para>
/// </summary>
internal sealed class SemiJoinExecutor
{
    /// <summary>The levels of re-partitioning before a partition is decided by a nested loop over its files.</summary>
    private const int MaxGraceDepth = 2;

    /// <summary>
    /// The most partitions of one level. The route file keeps one byte for each outer row, and the
    /// value <see cref="NullKeyRoute"/> marks an outer row with a NULL key.
    /// </summary>
    private const int MaxPartitions = 254;

    private const byte NullKeyRoute = 255;

    /// <summary>The row the hash table keeps for a key when no residual condition reads the inner row.</summary>
    private static readonly IReadOnlyDictionary<string, ColumnValue> KeyOnly = new Dictionary<string, ColumnValue>();

    public async IAsyncEnumerable<QueryResultRow> ExecuteAsync(
        IAsyncEnumerable<QueryResultRow> outerCursor,
        SemiJoinNode node,
        QueryPlan plan,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        using CancellationTokenSource? linked = JoinCancellation.Link(plan, ct);
        CancellationToken token = JoinCancellation.Effective(plan, linked);

        RecordInnerDependencies(node, plan);

        IAsyncEnumerable<QueryResultRow> rows = node.Method == SemiJoinMethod.IndexLookup && node.InnerIndex is not null
            ? IndexLookupAsync(outerCursor, node, plan, token)
            : HashAsync(outerCursor, node, plan, token);

        await foreach (QueryResultRow row in rows.WithCancellation(token).ConfigureAwait(false))
            yield return row;
    }

    /// <summary>
    /// Records the inner table in the result-cache dependencies of the statement, when it has a
    /// collector. The inner table decides which outer rows pass, so a committed write to it must
    /// evict a cached result of the outer query as a write to the outer table does. Every method can
    /// read the row key space (the hash build, the nested-loop fallback, the row fetch of an index
    /// lookup), so it is recorded whatever the method, with the index this node may probe. The rows that
    /// the answer rests on are recorded as they are read (<see cref="RecordInnerRow"/>).
    /// </summary>
    private static void RecordInnerDependencies(SemiJoinNode node, QueryPlan plan)
    {
        if (plan.DepCollector is not { } deps)
            return;

        TableDescriptor inner = node.Spec.InnerTable;
        deps.RecordRange(inner.Store.RowKeySpace);
        deps.RecordRange(inner.Store.LargeValueKeySpace);

        if (node.InnerIndex is not null)
            deps.RecordRange(inner.Store.IndexKeySpace(node.InnerIndex.KvId));

        deps.RecordSchema(inner.Id, node.Spec.InnerLayout.Version, inner.Schema.ContentsGeneration);
    }

    /// <summary>
    /// Records one inner row whose removal can change the answer: a row that passed the inner filter, or
    /// the row that gave an index probe its match. A strict hit needs it, because a deleted row leaves no
    /// key behind and the check of the key space cannot see that it is gone. A row that the filter removed
    /// is left out: its removal changes nothing, and an insert or an update leaves a new version in the key
    /// space. The key of the row serves for a probe that read the index alone, because a delete removes
    /// both keys and an update writes a new version of the row.
    /// </summary>
    private static void RecordInnerRow(TableDescriptor inner, QueryPlan plan, ObjectIdValue rowId)
        => plan.DepCollector?.RecordPoint(inner.Store.RowPointKey(rowId));

    // ── hash ─────────────────────────────────────────────────────────────

    private async IAsyncEnumerable<QueryResultRow> HashAsync(
        IAsyncEnumerable<QueryResultRow> outerCursor,
        SemiJoinNode node,
        QueryPlan plan,
        [EnumeratorCancellation] CancellationToken token)
    {
        CamusDBOptions options = QueryExecutionContext.For(plan.Database, plan.Ticket).Options;
        bool spill = options.SpillEnabled;
        int rowCap = spill ? options.SpillEffectiveThreshold : options.HashJoinMaxBuildRows;
        long byteSetting = spill ? options.SpillThresholdBytes : options.HashJoinMaxBuildBytes;
        long byteCap = byteSetting > 0 ? byteSetting : long.MaxValue;

        bool residual = node.Spec.Residual is not null;
        JoinHashTable table = new();
        ColumnValue[] buildKey = new ColumnValue[node.InnerKeys.Count];
        InnerFacts facts = new();
        long buildBytes = 0;
        bool overflow = false;

        await foreach ((ObjectIdValue _, Dictionary<string, ColumnValue> innerRow) in ScanInnerAsync(node, plan, token).ConfigureAwait(false))
        {
            facts.SawRow = true;

            if (!TryInnerKey(innerRow, node.InnerKeys, buildKey))
            {
                facts.SawNullKey = true;

                // NOT IN with a NULL in the subquery emits no row, whatever the rest of the inner side holds.
                if (node.Mode == SemiJoinMode.NullAwareAnti)
                    break;

                continue;
            }

            // Without a residual condition a key either exists or not: keep one entry for each key.
            if (!residual && table.TryGetBucket(buildKey, out _))
                continue;

            if (table.RowCount >= rowCap || buildBytes >= byteCap)
            {
                overflow = true;
                break;
            }

            IReadOnlyDictionary<string, ColumnValue> kept = residual ? innerRow : KeyOnly;
            bool newBucket = table.Add(buildKey, kept);
            buildBytes += JoinHashTable.EstimateAddedBytes(buildKey, kept, newBucket);
        }

        if (node.Mode == SemiJoinMode.NullAwareAnti && facts.SawNullKey)
        {
            SetRanAs(node, "hash");
            yield break;
        }

        if (overflow)
        {
            // The in-memory table is dropped; the fallback reads the inner side again under the same
            // transaction, so it sees the same rows.
            table = new();

            if (spill)
            {
                SetRanAs(node, "grace-hash");

                await foreach (QueryResultRow row in GraceAsync(outerCursor, node, plan, token).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            if (node.InnerIndex is not null)
            {
                await foreach (QueryResultRow row in IndexLookupAsync(outerCursor, node, plan, token).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            SetRanAs(node, "nested-loop-fallback");

            await foreach (QueryResultRow row in NestedLoopAsync(outerCursor, node, plan, token).ConfigureAwait(false))
                yield return row;

            yield break;
        }

        SetRanAs(node, "hash");

        ColumnValue[] probeKey = new ColumnValue[node.OuterKeys.Count];
        Dictionary<string, ColumnValue>? parameters = plan.Ticket.Parameters;

        await foreach (QueryResultRow outerRow in outerCursor.WithCancellation(token).ConfigureAwait(false))
        {
            token.ThrowIfCancellationRequested();

            bool matched;

            if (!TryOuterKey(outerRow.Row, node.OuterKeys, probeKey))
            {
                if (EmitForNullOuterKey(node.Mode, facts.SawRow))
                    yield return outerRow;

                continue;
            }

            matched = table.TryGetBucket(probeKey, out JoinBucket bucket)
                && (!residual || AnyResidualMatch(node, bucket, outerRow.Row, parameters));

            if (Emit(node.Mode, matched))
                yield return outerRow;
        }
    }

    /// <summary>What the scan of the inner side found, for the NULL rules.</summary>
    private sealed class InnerFacts
    {
        /// <summary>True when a row passed the inner filter: the subquery has a row.</summary>
        public bool SawRow;

        /// <summary>True when a row that passed the inner filter has a NULL key.</summary>
        public bool SawNullKey;
    }

    private static bool AnyResidualMatch(
        SemiJoinNode node,
        JoinBucket bucket,
        IReadOnlyDictionary<string, ColumnValue> outerRow,
        Dictionary<string, ColumnValue>? parameters)
    {
        foreach (IReadOnlyDictionary<string, ColumnValue> innerRow in bucket)
        {
            if (ResidualHolds(node.Spec.Residual!, innerRow, outerRow, parameters))
                return true;
        }

        return false;
    }

    // ── spilled hash ─────────────────────────────────────────────────────

    private async IAsyncEnumerable<QueryResultRow> GraceAsync(
        IAsyncEnumerable<QueryResultRow> outerCursor,
        SemiJoinNode node,
        QueryPlan plan,
        [EnumeratorCancellation] CancellationToken token)
    {
        QueryExecutionContext context = QueryExecutionContext.For(plan.Database, plan.Ticket);
        CamusDBOptions options = context.Options;
        int partitions = Math.Clamp(options.SpillMergeFanIn, 2, MaxPartitions);
        int maxFrameBytes = options.SpillMaxFrameBytes;

        plan.Ticket.Probe?.NoteSpill();
        SpillScope scope = SpillFileManager.CreateScope(context.SpillDirectory, options);

        try
        {
            InnerFacts facts = new();

            string[] buildFiles = await PartitionInnerAsync(scope, partitions, node, plan, facts, token).ConfigureAwait(false);

            if (node.Mode == SemiJoinMode.NullAwareAnti && facts.SawNullKey)
                yield break;

            (string[] probeFiles, string routeFile, long outerRows) =
                await PartitionOuterAsync(scope, partitions, seed: 0, outerCursor, node.OuterKeys, keepNullKeys: true, token).ConfigureAwait(false);

            if (outerRows == 0)
                yield break;

            BitArray[] survivors = new BitArray[partitions];

            for (int p = 0; p < partitions; p++)
            {
                survivors[p] = await DecidePartitionAsync(
                    scope, node, plan, buildFiles[p], probeFiles[p], partitions, seed: 0, depth: 0, facts, token).ConfigureAwait(false);
            }

            bool nullKeyEmits = EmitForNullOuterKey(node.Mode, facts.SawRow);

            await foreach (QueryResultRow row in EmitInOrderAsync(
                scope, routeFile, probeFiles, survivors, nullKeyEmits, maxFrameBytes, token).ConfigureAwait(false))
                yield return row;
        }
        finally
        {
            await scope.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Writes the inner rows that pass the filter to one file for each partition, by a hash of the
    /// key, and records the two facts. A row with a NULL key is written nowhere; for
    /// <see cref="SemiJoinMode.NullAwareAnti"/> the first one ends the scan, because no outer row will
    /// be emitted.
    /// </summary>
    private static async Task<string[]> PartitionInnerAsync(
        SpillScope scope,
        int partitions,
        SemiJoinNode node,
        QueryPlan plan,
        InnerFacts facts,
        CancellationToken token)
    {
        SpillWriteStream[] writers = new SpillWriteStream[partitions];
        string[] paths = new string[partitions];

        for (int i = 0; i < partitions; i++)
            paths[i] = scope.OpenWriter(out writers[i]);

        try
        {
            ColumnValue[] key = new ColumnValue[node.InnerKeys.Count];

            await foreach ((ObjectIdValue rowId, Dictionary<string, ColumnValue> innerRow) in ScanInnerAsync(node, plan, token).ConfigureAwait(false))
            {
                facts.SawRow = true;

                if (!TryInnerKey(innerRow, node.InnerKeys, key))
                {
                    facts.SawNullKey = true;

                    if (node.Mode == SemiJoinMode.NullAwareAnti)
                        break;

                    continue;
                }

                SpillRowCodec.EncodeToStream(writers[GraceHashJoinOperator.PartitionIndex(key, partitions, 0)], new QueryResultRow(rowId, innerRow));
            }

            await CloseAllAsync(writers, token).ConfigureAwait(false);
            return paths;
        }
        catch
        {
            CloseQuietly(writers);
            throw;
        }
    }

    /// <summary>
    /// Writes the rows of <paramref name="input"/> to one file for each partition by a hash of
    /// <paramref name="keyColumns"/>, and the partition of each row, one byte, to a route file in input
    /// order. With <paramref name="keepNullKeys"/> a row with a NULL key goes to one more file, the
    /// last path, and its route byte is <see cref="NullKeyRoute"/>; without it such a row is an
    /// internal error, because a partition file holds keyed rows only.
    /// </summary>
    private static async Task<(string[] Paths, string RoutePath, long Rows)> PartitionOuterAsync(
        SpillScope scope,
        int partitions,
        int seed,
        IAsyncEnumerable<QueryResultRow> input,
        IReadOnlyList<string> keyColumns,
        bool keepNullKeys,
        CancellationToken token)
    {
        int fileCount = keepNullKeys ? partitions + 1 : partitions;
        SpillWriteStream[] writers = new SpillWriteStream[fileCount + 1];
        string[] paths = new string[fileCount];

        for (int i = 0; i < fileCount; i++)
            paths[i] = scope.OpenWriter(out writers[i]);

        string routePath = scope.OpenWriter(out writers[fileCount]);
        SpillWriteStream route = writers[fileCount];

        byte[] routeBuffer = new byte[64 * 1024];
        int buffered = 0;
        long rows = 0;

        try
        {
            ColumnValue[] key = new ColumnValue[keyColumns.Count];

            await foreach (QueryResultRow row in input.WithCancellation(token).ConfigureAwait(false))
            {
                byte target;

                if (TryOuterKey(row.Row, keyColumns, key))
                {
                    target = (byte)GraceHashJoinOperator.PartitionIndex(key, partitions, seed);
                    SpillRowCodec.EncodeToStream(writers[target], row);
                }
                else if (keepNullKeys)
                {
                    target = NullKeyRoute;
                    SpillRowCodec.EncodeToStream(writers[partitions], row);
                }
                else
                {
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInternalOperation,
                        "A semi or anti join partition holds an outer row with a NULL key");
                }

                routeBuffer[buffered++] = target;
                rows++;

                if (buffered == routeBuffer.Length)
                {
                    await route.WriteAsync(routeBuffer.AsMemory(0, buffered), token).ConfigureAwait(false);
                    buffered = 0;
                }
            }

            if (buffered > 0)
                await route.WriteAsync(routeBuffer.AsMemory(0, buffered), token).ConfigureAwait(false);

            await CloseAllAsync(writers, token).ConfigureAwait(false);
            return (paths, routePath, rows);
        }
        catch
        {
            CloseQuietly(writers);
            throw;
        }
    }

    /// <summary>
    /// Decides each outer row of one partition: one bit for each row of <paramref name="probeFile"/>, in
    /// file order, set when the row is emitted. The inner rows of the partition go into a hash table;
    /// when they pass the spill limit the two files are partitioned again with a new seed, and the bits
    /// of the sub-partitions are put back in the order of this partition through a route file. Past
    /// <see cref="MaxGraceDepth"/> the partition is decided by a nested loop over its two files.
    /// </summary>
    private async Task<BitArray> DecidePartitionAsync(
        SpillScope scope,
        SemiJoinNode node,
        QueryPlan plan,
        string buildFile,
        string probeFile,
        int partitions,
        int seed,
        int depth,
        InnerFacts facts,
        CancellationToken token)
    {
        CamusDBOptions options = plan.Database.Options;
        int threshold = options.SpillEffectiveThreshold;
        long byteThreshold = options.SpillEffectiveThresholdBytes;
        int maxFrameBytes = options.SpillMaxFrameBytes;
        bool residual = node.Spec.Residual is not null;
        Dictionary<string, ColumnValue>? parameters = plan.Ticket.Parameters;

        JoinHashTable table = new();
        ColumnValue[] buildKey = new ColumnValue[node.InnerKeys.Count];
        long buildBytes = 0;
        bool overflow = false;

        await foreach (QueryResultRow innerRow in ReadSpillFileAsync(buildFile, maxFrameBytes, token).ConfigureAwait(false))
        {
            if (!TryInnerKey(innerRow.Row, node.InnerKeys, buildKey))
                continue;

            if (!residual && table.TryGetBucket(buildKey, out _))
                continue;

            if (table.RowCount >= threshold || buildBytes >= byteThreshold)
            {
                overflow = true;
                break;
            }

            IReadOnlyDictionary<string, ColumnValue> kept = residual ? innerRow.Row : KeyOnly;
            bool newBucket = table.Add(buildKey, kept);
            buildBytes += JoinHashTable.EstimateAddedBytes(buildKey, kept, newBucket);
        }

        if (overflow)
        {
            table = new();

            if (depth < MaxGraceDepth)
                return await RepartitionAsync(scope, node, plan, buildFile, probeFile, partitions, seed + 1, depth + 1, facts, token).ConfigureAwait(false);

            return await NestedLoopPartitionAsync(node, plan, buildFile, probeFile, facts, token).ConfigureAwait(false);
        }

        List<bool> bits = [];
        ColumnValue[] probeKey = new ColumnValue[node.OuterKeys.Count];

        await foreach (QueryResultRow outerRow in ReadSpillFileAsync(probeFile, maxFrameBytes, token).ConfigureAwait(false))
        {
            token.ThrowIfCancellationRequested();

            if (!TryOuterKey(outerRow.Row, node.OuterKeys, probeKey))
            {
                bits.Add(EmitForNullOuterKey(node.Mode, facts.SawRow));
                continue;
            }

            bool matched = table.TryGetBucket(probeKey, out JoinBucket bucket)
                && (!residual || AnyResidualMatch(node, bucket, outerRow.Row, parameters));

            bits.Add(Emit(node.Mode, matched));
        }

        return ToBitArray(bits);
    }

    private async Task<BitArray> RepartitionAsync(
        SpillScope scope,
        SemiJoinNode node,
        QueryPlan plan,
        string buildFile,
        string probeFile,
        int partitions,
        int seed,
        int depth,
        InnerFacts facts,
        CancellationToken token)
    {
        int maxFrameBytes = plan.Database.Options.SpillMaxFrameBytes;

        string[] subBuild = await RepartitionInnerFileAsync(scope, partitions, seed, buildFile, node.InnerKeys, maxFrameBytes, token).ConfigureAwait(false);

        (string[] subProbe, string subRoute, long rows) = await PartitionOuterAsync(
            scope, partitions, seed, ReadSpillFileAsync(probeFile, maxFrameBytes, token), node.OuterKeys, keepNullKeys: false, token).ConfigureAwait(false);

        BitArray[] subBits = new BitArray[partitions];

        for (int p = 0; p < partitions; p++)
            subBits[p] = await DecidePartitionAsync(scope, node, plan, subBuild[p], subProbe[p], partitions, seed, depth, facts, token).ConfigureAwait(false);

        // Put the bits back in the order of this partition's probe file.
        BitArray bits = new(checked((int)rows));
        int[] next = new int[partitions];
        long index = 0;

        await foreach (byte target in ReadRouteAsync(scope, subRoute, token).ConfigureAwait(false))
            bits[(int)index++] = subBits[target][next[target]++];

        return bits;
    }

    private static async Task<string[]> RepartitionInnerFileAsync(
        SpillScope scope,
        int partitions,
        int seed,
        string buildFile,
        IReadOnlyList<string> keyColumns,
        int maxFrameBytes,
        CancellationToken token)
    {
        SpillWriteStream[] writers = new SpillWriteStream[partitions];
        string[] paths = new string[partitions];

        for (int i = 0; i < partitions; i++)
            paths[i] = scope.OpenWriter(out writers[i]);

        try
        {
            ColumnValue[] key = new ColumnValue[keyColumns.Count];

            await foreach (QueryResultRow row in ReadSpillFileAsync(buildFile, maxFrameBytes, token).ConfigureAwait(false))
            {
                if (!TryInnerKey(row.Row, keyColumns, key))
                    continue;

                SpillRowCodec.EncodeToStream(writers[GraceHashJoinOperator.PartitionIndex(key, partitions, seed)], row);
            }

            await CloseAllAsync(writers, token).ConfigureAwait(false);
            return paths;
        }
        catch
        {
            CloseQuietly(writers);
            throw;
        }
    }

    /// <summary>
    /// The backstop for a partition whose inner rows share keys that no seed separates: for each outer
    /// row, the inner file is read from the start. Constant memory, many more reads.
    /// </summary>
    private static async Task<BitArray> NestedLoopPartitionAsync(
        SemiJoinNode node,
        QueryPlan plan,
        string buildFile,
        string probeFile,
        InnerFacts facts,
        CancellationToken token)
    {
        int maxFrameBytes = plan.Database.Options.SpillMaxFrameBytes;
        Dictionary<string, ColumnValue>? parameters = plan.Ticket.Parameters;
        SemiJoinResidual? residual = node.Spec.Residual;
        ColumnValue[] probeKey = new ColumnValue[node.OuterKeys.Count];
        ColumnValue[] buildKey = new ColumnValue[node.InnerKeys.Count];
        List<bool> bits = [];

        await foreach (QueryResultRow outerRow in ReadSpillFileAsync(probeFile, maxFrameBytes, token).ConfigureAwait(false))
        {
            token.ThrowIfCancellationRequested();

            if (!TryOuterKey(outerRow.Row, node.OuterKeys, probeKey))
            {
                bits.Add(EmitForNullOuterKey(node.Mode, facts.SawRow));
                continue;
            }

            bool matched = false;

            await foreach (QueryResultRow innerRow in ReadSpillFileAsync(buildFile, maxFrameBytes, token).ConfigureAwait(false))
            {
                if (!TryInnerKey(innerRow.Row, node.InnerKeys, buildKey)
                    || !CompositeColumnValueComparer.Instance.Equals(probeKey.AsSpan(), buildKey.AsSpan()))
                    continue;

                if (residual is null || ResidualHolds(residual, innerRow.Row, outerRow.Row, parameters))
                {
                    matched = true;
                    break;
                }
            }

            bits.Add(Emit(node.Mode, matched));
        }

        return ToBitArray(bits);
    }

    /// <summary>
    /// The last pass of the spilled form: reads the route file in outer order and, for each route,
    /// the next row of that partition's file, and emits the row when its bit is set. A row of the
    /// NULL-key file is emitted when <paramref name="nullKeyEmits"/>.
    /// </summary>
    private static async IAsyncEnumerable<QueryResultRow> EmitInOrderAsync(
        SpillScope scope,
        string routeFile,
        string[] probeFiles,
        BitArray[] survivors,
        bool nullKeyEmits,
        int maxFrameBytes,
        [EnumeratorCancellation] CancellationToken token)
    {
        int partitions = survivors.Length;
        SpillRunReader?[] readers = new SpillRunReader?[partitions + 1];
        bool[] started = new bool[partitions + 1];
        int[] next = new int[partitions];

        try
        {
            await foreach (byte target in ReadRouteAsync(scope, routeFile, token).ConfigureAwait(false))
            {
                token.ThrowIfCancellationRequested();

                int file = target == NullKeyRoute ? partitions : target;
                QueryResultRow row = await NextRowAsync(readers, started, file, probeFiles[file], maxFrameBytes, token).ConfigureAwait(false);

                bool emit = file == partitions ? nullKeyEmits : survivors[file][next[file]++];

                if (emit)
                    yield return row;
            }
        }
        finally
        {
            foreach (SpillRunReader? reader in readers)
            {
                if (reader is not null)
                    await reader.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private static async Task<QueryResultRow> NextRowAsync(
        SpillRunReader?[] readers,
        bool[] started,
        int file,
        string path,
        int maxFrameBytes,
        CancellationToken token)
    {
        if (!started[file])
        {
            started[file] = true;
            readers[file] = await SpillRunReader.OpenAsync(path, maxFrameBytes, ct: token).ConfigureAwait(false);
        }
        else if (readers[file] is { } open && !await open.AdvanceAsync(token).ConfigureAwait(false))
        {
            readers[file] = null;
            await open.DisposeAsync().ConfigureAwait(false);
        }

        if (readers[file] is not { IsExhausted: false } reader)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "A semi or anti join partition file has fewer rows than its route file names");
        }

        return reader.Current;
    }

    private static async IAsyncEnumerable<byte> ReadRouteAsync(
        SpillScope scope,
        string path,
        [EnumeratorCancellation] CancellationToken token)
    {
        FileStream stream = scope.OpenReader(path);
        byte[] buffer = new byte[64 * 1024];

        await using (stream.ConfigureAwait(false))
        {
            int read;

            while ((read = await stream.ReadAsync(buffer.AsMemory(), token).ConfigureAwait(false)) > 0)
            {
                for (int i = 0; i < read; i++)
                    yield return buffer[i];
            }
        }
    }

    private static async IAsyncEnumerable<QueryResultRow> ReadSpillFileAsync(
        string path,
        int maxFrameBytes,
        [EnumeratorCancellation] CancellationToken token)
    {
        SpillRunReader? reader = await SpillRunReader.OpenAsync(path, maxFrameBytes, ct: token).ConfigureAwait(false);
        if (reader is null)
            yield break;

        await using (reader.ConfigureAwait(false))
        {
            while (!reader.IsExhausted)
            {
                yield return reader.Current;

                if (!await reader.AdvanceAsync(token).ConfigureAwait(false))
                    break;
            }
        }
    }

    private static async Task CloseAllAsync(SpillWriteStream[] writers, CancellationToken token)
    {
        for (int i = 0; i < writers.Length; i++)
        {
            await writers[i].FlushAsync(token).ConfigureAwait(false);
            writers[i].Close();
            writers[i] = null!;
        }
    }

    private static void CloseQuietly(SpillWriteStream[] writers)
    {
        foreach (SpillWriteStream? writer in writers)
        {
            try { writer?.Close(); } catch { }
        }
    }

    private static BitArray ToBitArray(List<bool> bits)
    {
        BitArray array = new(bits.Count);

        for (int i = 0; i < bits.Count; i++)
            array[i] = bits[i];

        return array;
    }

    // ── nested loop (spill off) ──────────────────────────────────────────

    /// <summary>
    /// For each outer row, scans the inner table for a matching row. The fallback of a build that
    /// passed its cap with spill off and no index; the cost is one inner scan for each outer row.
    /// </summary>
    private static async IAsyncEnumerable<QueryResultRow> NestedLoopAsync(
        IAsyncEnumerable<QueryResultRow> outerCursor,
        SemiJoinNode node,
        QueryPlan plan,
        [EnumeratorCancellation] CancellationToken token)
    {
        bool? sawRow = null;
        ColumnValue[] probeKey = new ColumnValue[node.OuterKeys.Count];
        ColumnValue[] innerKey = new ColumnValue[node.InnerKeys.Count];
        Dictionary<string, ColumnValue>? parameters = plan.Ticket.Parameters;
        SemiJoinResidual? residual = node.Spec.Residual;

        // NOT IN with a NULL in the subquery emits no row: one scan answers it before any outer row.
        if (node.Mode == SemiJoinMode.NullAwareAnti && !node.Spec.InnerKeyNotNull)
        {
            (bool hasNull, bool hasRow) = await InnerNullAndRowAsync(node, plan, token).ConfigureAwait(false);

            if (hasNull)
                yield break;

            sawRow = hasRow;
        }

        await foreach (QueryResultRow outerRow in outerCursor.WithCancellation(token).ConfigureAwait(false))
        {
            if (!TryOuterKey(outerRow.Row, node.OuterKeys, probeKey))
            {
                if (node.Mode != SemiJoinMode.Semi)
                    sawRow ??= await InnerHasRowAsync(node, plan, token).ConfigureAwait(false);

                if (EmitForNullOuterKey(node.Mode, sawRow ?? true))
                    yield return outerRow;

                continue;
            }

            bool matched = false;

            await foreach ((ObjectIdValue _, Dictionary<string, ColumnValue> innerRow) in ScanInnerAsync(node, plan, token).ConfigureAwait(false))
            {
                if (!TryInnerKey(innerRow, node.InnerKeys, innerKey)
                    || !CompositeColumnValueComparer.Instance.Equals(probeKey.AsSpan(), innerKey.AsSpan()))
                    continue;

                if (residual is null || ResidualHolds(residual, innerRow, outerRow.Row, parameters))
                {
                    matched = true;
                    break;
                }
            }

            if (Emit(node.Mode, matched))
                yield return outerRow;
        }
    }

    // ── index lookup ─────────────────────────────────────────────────────

    private async IAsyncEnumerable<QueryResultRow> IndexLookupAsync(
        IAsyncEnumerable<QueryResultRow> outerCursor,
        SemiJoinNode node,
        QueryPlan plan,
        [EnumeratorCancellation] CancellationToken token)
    {
        SetRanAs(node, "index");

        // The answer for a NULL outer key, and for NOT IN the NULL search: null until a row needs it.
        bool? sawRow = null;

        if (node.Mode == SemiJoinMode.NullAwareAnti && !node.Spec.InnerKeyNotNull)
        {
            (bool hasNull, bool hasRow) = await InnerNullAndRowAsync(node, plan, token).ConfigureAwait(false);

            if (hasNull)
                yield break;

            sawRow = hasRow;
        }

        ColumnValue[] probeKey = new ColumnValue[node.OuterKeys.Count];

        // One fetch for the whole run: it caches which out-of-line cells each stored layout needs.
        LargeValueFetch? largeValues = LargeValueFetch.Columns(node.InnerTable.Schema, node.Spec.InnerRequiredColumns, node.Spec.InnerLayout.Version);

        // The types of every key column of the index, which a scan needs to decode its entries. Fixed
        // for the run; a point lookup decodes no entry.
        ColumnType[]? scanKeyTypes = IsPointProbe(node.InnerIndex!)
            ? null
            : JoinAliasMetadata.GetIndexColumnTypes(node.InnerTable, node.InnerIndex!, node.Spec.InnerLayout);

        await foreach (QueryResultRow outerRow in outerCursor.WithCancellation(token).ConfigureAwait(false))
        {
            if (!TryOuterKey(outerRow.Row, node.OuterKeys, probeKey))
            {
                if (node.Mode != SemiJoinMode.Semi)
                    sawRow ??= await InnerHasRowAsync(node, plan, token).ConfigureAwait(false);

                if (EmitForNullOuterKey(node.Mode, sawRow ?? true))
                    yield return outerRow;

                continue;
            }

            bool matched = await ProbeIndexAsync(node, plan, probeKey[0], outerRow.Row, largeValues, scanKeyTypes, token).ConfigureAwait(false);

            if (Emit(node.Mode, matched))
                yield return outerRow;
        }
    }

    /// <summary>
    /// The key types whose index key decodes to a value equal to the encoded one under the join's
    /// <c>=</c> rule (<see cref="ColumnValuesEqual"/>), in each direction the type can be indexed in.
    /// <c>TestKeyEncoder.SemiJoinIndexOnlyTypes_DecodeToAnEqualValue</c> checks every one of them. A float32
    /// key holds the value at single precision, and <c>=</c> compares float32 values at that precision too.
    /// A type that gains a key encoding later reads the row until it is added here with its samples.
    /// </summary>
    internal static readonly FrozenSet<ColumnType> IndexOnlyProbeTypes = new[]
    {
        ColumnType.Integer64, ColumnType.String, ColumnType.Bool, ColumnType.Float64, ColumnType.Float32,
        ColumnType.Bytes, ColumnType.Date, ColumnType.DateTime, ColumnType.Uuid, ColumnType.Numeric, ColumnType.Id,
    }.ToFrozenSet();

    /// <summary>
    /// True when a probe of <paramref name="index"/> is one point lookup: the index is unique and the
    /// inner key is its whole key, so one value has at most one entry. A probe of every other index
    /// scans the entries that start with the value: a non-unique index holds any number of them, and so
    /// does a unique index with more key columns. The executor and the cost model must agree on this,
    /// so both ask here.
    /// </summary>
    internal static bool IsPointProbe(TableIndexSchema index)
        => index.Type == IndexType.Unique && index.Columns.Length == 1;

    /// <summary>
    /// True when an index probe of <paramref name="node"/> reads inner rows. A probe with an inner filter
    /// or a residual reads them to test the condition. A point lookup without either answers from the
    /// lookup. A scan without either answers from the decoded key of the first entry, as a covering
    /// index read does, when the type of the first key column is one of <see cref="IndexOnlyProbeTypes"/>.
    /// Like every covering read, it then skips the comparison of the row with its entry
    /// (<see cref="IndexEntryCheck"/>).
    /// </summary>
    internal static bool ProbeReadsRow(SemiJoinNode node)
    {
        if (node.Spec.InnerFilter is not null || node.Spec.Residual is not null)
            return true;

        TableIndexSchema index = node.InnerIndex!;
        if (IsPointProbe(index))
            return false;

        return !IndexOnlyProbeTypes.Contains(node.InnerTable.IndexKeyType(index, 0, node.Spec.InnerLayout) ?? ColumnType.String);
    }

    /// <summary>
    /// Whether the inner index holds a row for <paramref name="probeValue"/> that passes the inner filter
    /// and the residual. Each row it fetches counts as read on the node and on the statement probe, the
    /// same as a row of an index nested-loop join; a probe that needs no row (<see cref="ProbeReadsRow"/>)
    /// reads none.
    /// </summary>
    /// <param name="scanKeyTypes">
    /// The types of every key column of the index, for a probe that scans; null for a point lookup
    /// (<see cref="IsPointProbe"/>).
    /// </param>
    private static async Task<bool> ProbeIndexAsync(
        SemiJoinNode node,
        QueryPlan plan,
        ColumnValue probeValue,
        IReadOnlyDictionary<string, ColumnValue> outerRow,
        LargeValueFetch? largeValues,
        ColumnType[]? scanKeyTypes,
        CancellationToken token)
    {
        TableDescriptor inner = node.InnerTable;
        TableIndexSchema index = node.InnerIndex!;
        QueryTicket ticket = plan.Ticket;
        HLCTimestamp txId = ticket.TxnState.TransactionId;
        IReadOnlySet<string> required = node.Spec.InnerRequiredColumns;
        CompositeColumnValue key = new(new[] { probeValue });
        bool needsRow = ProbeReadsRow(node);

        PlanNodeStats? stats = node.Stats;
        if (stats is not null)
            stats.KvPointLookups++;

        if (scanKeyTypes is null)
        {
            Diagnostics.IndexUsageCounters? usage = inner.Store.IndexUsage?.BeginRead(index.KvId);

            ObjectIdValue? rowId = await inner.Store.LookupUnique(ticket.TxnState, index.KvId, key, token).ConfigureAwait(false);
            if (rowId is null)
                return false;

            usage?.AddEntriesRead(1);

            if (!needsRow)
            {
                RecordInnerRow(inner, plan, rowId.Value);
                return true;
            }

            ReadOnlyMemory<byte>? data = await inner.Store.GetRow(ticket.TxnState, rowId.Value, token, largeValues).ConfigureAwait(false);
            if (data is null || data.Value.Length == 0)
                return false;

            CountRowRead(stats, ticket);

            Dictionary<string, ColumnValue> innerRow = await RowEncoder.DecodeAsync(
                inner.Schema, txId, rowId.Value, data.Value, required, node.Spec.InnerLayout.Version).ConfigureAwait(false);

            if (!InnerRowMatches(node, innerRow, outerRow, ticket.Parameters))
                return false;

            RecordInnerRow(inner, plan, rowId.Value);
            return true;
        }

        // A scan of the entries that start with the probe value, with the same direction-aware bounds as
        // every other single-value index seek. The value is the first key column, so the entries of an
        // index with more key columns are one range too. A unique index keeps the row id in the entry
        // value and a non-unique one in the key, so the scan must know which it reads.
        bool unique = index.Type == IndexType.Unique;
        (CompositeColumnValue upperBound, bool toInclusive) = IndexScanSelector.EqualitySeekUpperBound(inner, index, key);

        // The predicate lock of the probed value under Serializable read-write: an entry another
        // transaction inserts for it is held back until this one ends, so the existence answer holds
        // for the whole transaction. The point lookup above gets the same from LookupUnique's point lock.
        await inner.Store.AcquireIndexEqualityLockAsync(
            ticket.TxnState, index.KvId, key, unique, index.Columns.Length, token).ConfigureAwait(false);

        await foreach ((CompositeColumnValue entryKey, ObjectIdValue rowId, ReadOnlyMemory<byte> _) in Diagnostics.TableIndexUsage.Count(inner.Store.IndexUsage, index.KvId, inner.Store.ScanIndex(
            ticket.TxnState, index.KvId, scanKeyTypes,
            key, upperBound,
            unique, fromInclusive: true, toInclusive: toInclusive,
            maxRows: null, cancellationToken: token)))
        {
            if (stats is not null)
                stats.KvScanEntries++;

            if (!needsRow)
            {
                if (ColumnValuesEqual(entryKey.Values[0], probeValue))
                {
                    RecordInnerRow(inner, plan, rowId);
                    return true;
                }

                continue;
            }

            ReadOnlyMemory<byte>? data = await inner.Store.GetRow(ticket.TxnState, rowId, token, largeValues).ConfigureAwait(false);
            if (data is null || data.Value.Length == 0)
                continue;

            CountRowRead(stats, ticket);

            Dictionary<string, ColumnValue> innerRow = await RowEncoder.DecodeAsync(
                inner.Schema, txId, rowId, data.Value, required, node.Spec.InnerLayout.Version).ConfigureAwait(false);

            // The decoded-key filter already trims the scan to the probe value; the comparison here
            // is a second guard that keeps the existence answer exact.
            if (!innerRow.TryGetValue(node.InnerKeys[0], out ColumnValue? innerValue) || !ColumnValuesEqual(innerValue, probeValue))
                continue;

            if (InnerRowMatches(node, innerRow, outerRow, ticket.Parameters))
            {
                RecordInnerRow(inner, plan, rowId);
                return true;
            }
        }

        return false;
    }

    private static bool InnerRowMatches(
        SemiJoinNode node,
        Dictionary<string, ColumnValue> innerRow,
        IReadOnlyDictionary<string, ColumnValue> outerRow,
        Dictionary<string, ColumnValue>? parameters)
    {
        SemiJoinSpec spec = node.Spec;

        if (spec.InnerFilter is not null && !FilterHolds(spec, innerRow, parameters))
            return false;

        return spec.Residual is null || ResidualHolds(spec.Residual, innerRow, outerRow, parameters);
    }

    // ── inner reads ──────────────────────────────────────────────────────

    /// <summary>
    /// The inner rows that pass the inner filter, decoded to <see cref="SemiJoinSpec.InnerRequiredColumns"/>.
    /// Takes the row-range lock of the inner table first; see the class summary.
    /// </summary>
    private static async IAsyncEnumerable<(ObjectIdValue RowId, Dictionary<string, ColumnValue> Row)> ScanInnerAsync(
        SemiJoinNode node,
        QueryPlan plan,
        [EnumeratorCancellation] CancellationToken token)
    {
        TableDescriptor inner = node.InnerTable;
        QueryTicket ticket = plan.Ticket;
        HLCTimestamp txId = ticket.TxnState.TransactionId;
        SemiJoinSpec spec = node.Spec;

        PlanNodeStats? stats = node.Stats;

        await AcquireInnerRowRangeLockAsync(inner, ticket, token).ConfigureAwait(false);

        await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in inner.Store.ScanRows(
            ticket.TxnState, maxRows: null, cancellationToken: token,
            largeValues: LargeValueFetch.Columns(inner.Schema, spec.InnerRequiredColumns, spec.InnerLayout.Version)).ConfigureAwait(false))
        {
            if (stats is not null)
                stats.KvScanEntries++;

            if (data.Length == 0)
                continue;

            CountRowRead(stats, ticket);

            Dictionary<string, ColumnValue> innerRow = await RowEncoder.DecodeAsync(
                inner.Schema, txId, rowId, data, spec.InnerRequiredColumns, spec.InnerLayout.Version).ConfigureAwait(false);

            if (spec.InnerFilter is not null && !FilterHolds(spec, innerRow, ticket.Parameters))
                continue;

            RecordInnerRow(inner, plan, rowId);
            yield return (rowId, innerRow);
        }
    }

    /// <summary>
    /// Counts one inner row read from storage on the node and on the statement's probe, which feeds the
    /// statement's <c>rows_read</c> in the slow query log and the statement statistics.
    /// </summary>
    private static void CountRowRead(PlanNodeStats? stats, QueryTicket ticket)
    {
        if (stats is not null)
            stats.RowsRead++;

        ticket.Probe?.AddRowRead();
    }

    /// <summary>
    /// One scan of the inner side: whether a row that passes the filter has a NULL key, and whether
    /// any row passes it. Stops at the first NULL key.
    /// </summary>
    private static async Task<(bool HasNull, bool HasRow)> InnerNullAndRowAsync(SemiJoinNode node, QueryPlan plan, CancellationToken token)
    {
        bool hasRow = false;
        ColumnValue[] key = new ColumnValue[node.InnerKeys.Count];

        await foreach ((ObjectIdValue _, Dictionary<string, ColumnValue> innerRow) in ScanInnerAsync(node, plan, token).ConfigureAwait(false))
        {
            hasRow = true;

            if (!TryInnerKey(innerRow, node.InnerKeys, key))
                return (true, true);
        }

        return (false, hasRow);
    }

    /// <summary>
    /// True when a row of the inner side passes the inner filter: the answer a NULL outer key needs.
    /// A row the filter removes says nothing, so with a filter that removes every row this reads the
    /// whole inner table once.
    /// </summary>
    private static async Task<bool> InnerHasRowAsync(SemiJoinNode node, QueryPlan plan, CancellationToken token)
    {
        await foreach ((ObjectIdValue _, Dictionary<string, ColumnValue> _) in ScanInnerAsync(node, plan, token).ConfigureAwait(false))
            return true;

        return false;
    }

    /// <summary>
    /// The phantom fence of a scan of the inner table: a lock over its whole row range, taken only by a
    /// Serializable read-write transaction, exclusive when the statement drives a write. A lock the
    /// transaction already holds costs no round trip.
    /// </summary>
    private static Task AcquireInnerRowRangeLockAsync(TableDescriptor inner, QueryTicket ticket, CancellationToken token)
        => inner.Store.AcquireRowRangeLockAsync(
            ticket.TxnState,
            exclusive: ticket.ExclusivePredicateLocks,
            cancellationToken: token);

    // ── rules ────────────────────────────────────────────────────────────

    /// <summary>Whether an outer row with no NULL key is emitted, by the kind and whether a key matched.</summary>
    private static bool Emit(SemiJoinMode mode, bool matched) => mode switch
    {
        SemiJoinMode.Semi => matched,
        // A row with no NULL key matches nothing in an empty inner side, so the empty rule of NOT IN
        // needs no arm of its own.
        SemiJoinMode.Anti or SemiJoinMode.NullAwareAnti => !matched,
        _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Unknown semi join kind {mode}"),
    };

    /// <summary>Whether an outer row with a NULL key is emitted; see <see cref="SemiJoinMode"/>.</summary>
    private static bool EmitForNullOuterKey(SemiJoinMode mode, bool innerHasRow) => mode switch
    {
        SemiJoinMode.Semi => false,
        SemiJoinMode.Anti => true,
        SemiJoinMode.NullAwareAnti => !innerHasRow,
        _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Unknown semi join kind {mode}"),
    };

    private static bool FilterHolds(SemiJoinSpec spec, IReadOnlyDictionary<string, ColumnValue> innerRow, Dictionary<string, ColumnValue>? parameters)
    {
        ColumnValue result = SqlExecutor.EvalExpr(spec.InnerFilter!, innerRow, parameters, spec.InnerResolver);
        return QueryFilterer.ToPredicateResult(result, "WHERE");
    }

    private static bool ResidualHolds(
        SemiJoinResidual residual,
        IReadOnlyDictionary<string, ColumnValue> innerRow,
        IReadOnlyDictionary<string, ColumnValue> outerRow,
        Dictionary<string, ColumnValue>? parameters)
    {
        Dictionary<string, ColumnValue> inner = innerRow as Dictionary<string, ColumnValue> ?? new Dictionary<string, ColumnValue>(innerRow);

        Dictionary<string, ColumnValue> merged = CorrelatedRowMerger.MergeForEvaluation(
            inner, residual.InnerSource, outerRow, residual.OuterSources, residual.OuterDerivedSources);

        ColumnValue result = SqlExecutor.EvalExpr(residual.Condition, merged, parameters, residual.RowNames);
        return QueryFilterer.ToPredicateResult(result, "WHERE");
    }

    /// <summary>The inner key of a decoded inner row; false when a component is NULL.</summary>
    private static bool TryInnerKey(IReadOnlyDictionary<string, ColumnValue> row, IReadOnlyList<string> columns, ColumnValue[] destination)
    {
        for (int i = 0; i < columns.Count; i++)
        {
            ColumnValue value = Lookup(row, columns[i])
                ?? throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    $"A semi or anti join read an inner row without its key column '{columns[i]}'");

            if (value.Type == ColumnType.Null)
                return false;

            destination[i] = value;
        }

        return true;
    }

    /// <summary>
    /// The key of an outer row; false when a component is NULL. A missing key column is an internal
    /// error: the scan of the outer query decodes every column of <see cref="SemiJoinSpec.OuterColumns"/>,
    /// and dropping the row instead would turn an anti join's answer around.
    /// </summary>
    private static bool TryOuterKey(IReadOnlyDictionary<string, ColumnValue> row, IReadOnlyList<string> keys, ColumnValue[] destination)
    {
        for (int i = 0; i < keys.Count; i++)
        {
            ColumnValue value = Lookup(row, keys[i])
                ?? throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    $"A semi or anti join read an outer row without its key column '{keys[i]}'");

            if (value.Type == ColumnType.Null)
                return false;

            destination[i] = value;
        }

        return true;
    }

    private static ColumnValue? Lookup(IReadOnlyDictionary<string, ColumnValue> row, string key)
    {
        if (row.TryGetValue(key, out ColumnValue? value))
            return value;

        foreach (KeyValuePair<string, ColumnValue> entry in row)
        {
            if (entry.Key.Equals(key, StringComparison.OrdinalIgnoreCase))
                return entry.Value;
        }

        return null;
    }

    private static void SetRanAs(SemiJoinNode node, string method)
    {
        if (node.Stats is { } stats)
            stats.RanAs = method;
    }

    /// <summary>
    /// SQL equality of an inner value read through the index and the outer probe value, the second
    /// guard of the index lookup. Every indexable type must have an arm: a type that falls through to
    /// "not equal" makes every lookup on that type miss, so an IN subquery loses its matches and a NOT IN
    /// subquery keeps rows it must remove. The types without a rule of their own use
    /// <see cref="ColumnValue.CompareTo"/>, the order of the index itself.
    /// </summary>
    internal static bool ColumnValuesEqual(ColumnValue? a, ColumnValue b)
    {
        if (a is null) return false;
        if (a.Type != b.Type) return false;

        return a.Type switch
        {
            ColumnType.Integer64 => a.LongValue == b.LongValue,
            ColumnType.String => string.Equals(a.StrValue, b.StrValue, StringComparison.Ordinal),
            ColumnType.Id => string.Equals(a.StrValue, b.StrValue, StringComparison.Ordinal),
            // SQL equality, the rule of `=`: NaN equals NaN (see FloatMath).
            ColumnType.Float64 => FloatMath.SqlEquals(a.FloatValue, b.FloatValue),
            ColumnType.Bool => a.BoolValue == b.BoolValue,
            ColumnType.Null => false,
            _ => a.CompareTo(b) == 0,
        };
    }
}
