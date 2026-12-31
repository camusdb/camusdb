/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// The index lookup method of <see cref="SemiJoinExecutor"/> for a page of outer rows: finds out for each
/// one whether the inner index holds a row for its key that passes the inner filter and the residual. One
/// store call answers the distinct keys of the page, so the cost of a round trip to the node that leads
/// the inner table is shared by the page and not paid for each outer row.
///
/// <para><b>Index entries.</b> The keys are read with one batched point lookup when the index is unique
/// over the one key column (<see cref="SemiJoinExecutor.IsPointProbe"/>), and otherwise with one batched
/// equality scan, which answers at most <see cref="EntriesPerKey"/> entries for a key. When a probe needs
/// no row (<see cref="SemiJoinExecutor.ProbeReadsRow"/>) the first entry of a key is the answer: the raw
/// window of the equality scan holds the entries of that value only.</para>
///
/// <para><b>Inner rows.</b> A probe stops at the first inner row that matches, so the rows of a key are
/// read in rounds: one row for each undecided key, then as many again as were read before. A round is one
/// batched read. A key reads at most twice the rows that a read of one row at a time would need, and a key
/// with <c>n</c> rows takes about <c>log2(n)</c> rounds. The rows are tested in index order, each one only
/// when the rows before it did not match.</para>
///
/// <para><b>Keys with more entries than one page.</b> When none of the first <see cref="EntriesPerKey"/>
/// entries matches, the key is read again from its start with the paged equality scan and batched row
/// reads (<see cref="ScanWholeKeyAsync"/>). The page never holds more than its limit for a key.</para>
///
/// <para><b>Size of a page.</b> The first page holds <see cref="FirstPageRows"/> outer rows and each later
/// one twice as many, up to <see cref="CamusDBOptions.IndexScanFetchBatchSize"/>. A LIMIT above the join
/// that needs few rows then reads few outer rows ahead.</para>
///
/// <para><b>Locks.</b> Under Serializable read-write each call takes the locks that the same reads one at a
/// time would take: the point lock of each key for a point lookup, the equality lock of each value before
/// a scan reads it, and the shared lock of every row read. The rows and keys read ahead are locked too.</para>
///
/// <para>One instance serves one execution of the node. It is not thread-safe.</para>
/// </summary>
internal sealed class SemiJoinIndexProbe
{
    /// <summary>The outer rows of the first page.</summary>
    internal const int FirstPageRows = 8;

    /// <summary>The most index entries that the batched equality scan reads for one key when the probe reads rows.</summary>
    internal const int EntriesPerKey = 64;

    private static readonly List<ObjectIdValue> NoEntries = [];

    /// <summary>One inner row that was read. <see cref="Values"/> is null when the row is gone or another key owns it.</summary>
    private sealed class InnerRow(ObjectIdValue rowId, Dictionary<string, ColumnValue>? values)
    {
        internal readonly ObjectIdValue RowId = rowId;
        internal readonly Dictionary<string, ColumnValue>? Values = values;

        /// <summary>The answer of the inner filter, or null until an outer row needs it.</summary>
        internal bool? PassesFilter;
    }

    /// <summary>One distinct key of the page, shared by every outer row that carries it.</summary>
    private sealed class ProbedKey(CompositeColumnValue key)
    {
        internal readonly CompositeColumnValue Key = key;
        internal List<ObjectIdValue> Entries = NoEntries;
        internal bool HasMoreEntries;
        internal readonly List<InnerRow> Rows = [];
        internal bool InRound;

        /// <summary>The answer of <see cref="ScanWholeKeyAsync"/>, kept when no residual makes it differ by outer row.</summary>
        internal bool? WholeKeyAnswer;
    }

    /// <summary>
    /// One outer row of the page. <see cref="Key"/> is null for a row that was decided without a probe.
    /// <see cref="Tested"/> counts the rows of the key that it was tested against.
    /// </summary>
    private struct OuterRow
    {
        internal QueryResultRow Row;
        internal ProbedKey? Key;
        internal int Tested;
        internal bool Matched;
    }

    private readonly SemiJoinNode node;
    private readonly QueryPlan plan;
    private readonly QueryTicket ticket;
    private readonly TableDescriptor inner;
    private readonly TableIndexSchema index;
    private readonly bool unique;
    private readonly bool pointProbe;
    private readonly bool readsRows;
    private readonly int maxPageRows;

    /// <summary>The types of every key column of the index, which a scan on a branch decodes. Null for a point lookup.</summary>
    private readonly ColumnType[]? scanKeyTypes;

    /// <summary>One fetch for the whole run: it caches which out-of-line cells each stored layout needs.</summary>
    private readonly LargeValueFetch? largeValues;

    private readonly List<ProbedKey> keys = [];
    private readonly Dictionary<CompositeColumnValue, ProbedKey> keyOf = new(CompositeColumnValueComparer.Instance);
    private readonly Dictionary<CompositeColumnValue, ProbedKey>.AlternateLookup<ReadOnlySpan<ColumnValue>> keyBySpan;
    private readonly List<ProbedKey> round = [];
    private readonly List<ObjectIdValue> roundRowIds = [];

    private OuterRow[] outers;
    private int count;
    private int pageRows;

    internal SemiJoinIndexProbe(SemiJoinNode node, QueryPlan plan)
    {
        this.node = node;
        this.plan = plan;
        ticket = plan.Ticket;
        inner = node.InnerTable;
        index = node.InnerIndex!;
        unique = index.Type == IndexType.Unique;
        pointProbe = SemiJoinExecutor.IsPointProbe(index);
        readsRows = SemiJoinExecutor.ProbeReadsRow(node);
        scanKeyTypes = pointProbe ? null : JoinAliasMetadata.GetIndexColumnTypes(inner, index, node.Spec.InnerLayout);
        largeValues = LargeValueFetch.Columns(inner.Schema, node.Spec.InnerRequiredColumns, node.Spec.InnerLayout.Version);
        keyBySpan = keyOf.GetAlternateLookup<ReadOnlySpan<ColumnValue>>();

        maxPageRows = Math.Max(1, plan.Database.Options.IndexScanFetchBatchSize);
        pageRows = Math.Min(FirstPageRows, maxPageRows);
        outers = new OuterRow[pageRows];
    }

    internal bool IsFull => count == pageRows;

    internal int Count => count;

    /// <summary>The outer row at <paramref name="position"/> of the page, in input order.</summary>
    internal QueryResultRow RowAt(int position) => outers[position].Row;

    /// <summary>False for a row that <see cref="AddDecided"/> added: it is emitted whatever its key.</summary>
    internal bool WasProbed(int position) => outers[position].Key is not null;

    /// <summary>Whether the key of the outer row found a match. Valid after <see cref="ProbeAsync"/>.</summary>
    internal bool Matched(int position) => outers[position].Matched;

    /// <summary>
    /// Adds an outer row that is emitted without a probe, such as one with a NULL key. It takes its place in
    /// the page, so the output keeps the input order.
    /// </summary>
    internal void AddDecided(QueryResultRow row) => outers[count++] = new OuterRow { Row = row };

    /// <summary>
    /// Adds an outer row with a key that holds no NULL. <paramref name="key"/> is a view of the caller's
    /// reused array; it is copied when the page does not hold the key yet. A repeated key is probed once.
    /// </summary>
    internal void Add(QueryResultRow row, ReadOnlySpan<ColumnValue> key)
    {
        if (keyBySpan.TryGetValue(key, out ProbedKey? probed))
        {
            if (node.Stats is { } stats)
                stats.ProbeMemoHits++;
        }
        else
        {
            CompositeColumnValue owned = new(key.ToArray());
            probed = new ProbedKey(owned);
            keyOf[owned] = probed;
            keys.Add(probed);
        }

        outers[count++] = new OuterRow { Row = row, Key = probed };
    }

    /// <summary>Empties the page and lets the next one hold twice the rows, up to the limit.</summary>
    internal void Clear()
    {
        Array.Clear(outers, 0, count);
        count = 0;
        keys.Clear();
        keyOf.Clear();

        if (pageRows < maxPageRows)
        {
            pageRows = Math.Min(pageRows * 2, maxPageRows);
            outers = new OuterRow[pageRows];
        }
    }

    /// <summary>Decides every outer row of the page that was added with a key.</summary>
    internal async Task ProbeAsync(CancellationToken token)
    {
        if (keys.Count == 0)
            return;

        await ReadEntriesAsync(token).ConfigureAwait(false);

        while (SelectRound())
            await ReadRoundAsync(token).ConfigureAwait(false);

        for (int i = 0; i < count; i++)
        {
            if (outers[i] is not { Matched: false, Key: { HasMoreEntries: true } key })
                continue;

            bool matched = key.WholeKeyAnswer ?? await ScanWholeKeyAsync(key, outers[i].Row.Row, token).ConfigureAwait(false);
            if (node.Spec.Residual is null)
                key.WholeKeyAnswer = matched;

            outers[i].Matched = matched;
        }
    }

    /// <summary>Reads the index entries of every distinct key of the page with one batched call.</summary>
    private async Task ReadEntriesAsync(CancellationToken token)
    {
        PlanNodeStats? stats = node.Stats;
        if (stats is not null)
        {
            stats.KvPointLookups += keys.Count;
            stats.ProbeBatches++;
        }

        // An Id that no stored key can hold has no encoding, so its key has no entry and is not sent.
        List<ProbedKey> sent = new(keys.Count);
        List<CompositeColumnValue> values = new(keys.Count);
        foreach (ProbedKey key in keys)
        {
            if (!KeyEncoder.CanEncode(key.Key))
                continue;

            sent.Add(key);
            values.Add(key.Key);
        }

        if (sent.Count == 0)
            return;

        Diagnostics.IndexUsageCounters? usage = inner.Store.IndexUsage?.BeginRead(index.KvId);
        long entries = 0;

        if (pointProbe)
        {
            ObjectIdValue?[] rowIds = await inner.Store.LookupUniqueRowIdsAsync(ticket.TxnState, index.KvId, values, token).ConfigureAwait(false);

            for (int i = 0; i < rowIds.Length; i++)
            {
                if (rowIds[i] is not { } rowId)
                    continue;

                sent[i].Entries = [rowId];
                entries++;
            }
        }
        else
        {
            // The predicate lock of each probed value under Serializable read-write, before the index is
            // read: an entry another transaction inserts for the value is held back until this one ends,
            // so the answer holds for the whole transaction. A point lookup locks its keys itself.
            foreach (CompositeColumnValue value in values)
                await inner.Store.AcquireIndexEqualityLockAsync(ticket.TxnState, index.KvId, value, unique, index.Columns.Length, token).ConfigureAwait(false);

            KvIndexAccessor.IndexEqualityProbe[] probes = await inner.Store.ScanIndexEqualityManyAsync(
                ticket.TxnState, index.KvId, scanKeyTypes!, values, readsRows ? EntriesPerKey : 1, token, unique).ConfigureAwait(false);

            for (int i = 0; i < probes.Length; i++)
            {
                sent[i].Entries = probes[i].RowIds;
                sent[i].HasMoreEntries = probes[i].HasMore;
                entries += probes[i].RowIds.Count;
            }

            if (stats is not null)
                stats.KvScanEntries += entries;
        }

        usage?.AddEntriesRead(entries);
    }

    /// <summary>
    /// Tests each undecided outer row against the rows of its key that are already read, and puts the keys
    /// that need more rows in <see cref="round"/>. False when no key needs a read.
    /// </summary>
    private bool SelectRound()
    {
        round.Clear();

        for (int i = 0; i < count; i++)
        {
            ref OuterRow outer = ref outers[i];
            if (outer.Matched || outer.Key is not { } key)
                continue;

            if (!readsRows)
            {
                if (key.Entries.Count > 0)
                {
                    SemiJoinExecutor.RecordInnerRow(inner, plan, key.Entries[0]);
                    outer.Matched = true;
                }

                continue;
            }

            while (!outer.Matched && outer.Tested < key.Rows.Count)
                outer.Matched = Matches(key.Rows[outer.Tested++], outer.Row.Row);

            if (!outer.Matched && !key.InRound && key.Rows.Count < key.Entries.Count)
            {
                key.InRound = true;
                round.Add(key);
            }
        }

        return round.Count > 0;
    }

    /// <summary>Reads the next rows of every key of the round with one batched call: one row, then as many as the key has read.</summary>
    private async Task ReadRoundAsync(CancellationToken token)
    {
        roundRowIds.Clear();

        foreach (ProbedKey key in round)
            roundRowIds.AddRange(key.Entries.GetRange(key.Rows.Count, NextRows(key)));

        ReadOnlyMemory<byte>?[] data = await inner.Store.GetRowsBatchForRead(ticket.TxnState, roundRowIds, token, largeValues).ConfigureAwait(false);

        int position = 0;
        foreach (ProbedKey key in round)
        {
            for (int left = NextRows(key); left > 0; left--, position++)
                key.Rows.Add(await DecodeAsync(key.Key, roundRowIds[position], data[position]).ConfigureAwait(false));

            key.InRound = false;
        }

        static int NextRows(ProbedKey key) => Math.Min(Math.Max(1, key.Rows.Count), key.Entries.Count - key.Rows.Count);
    }

    /// <summary>
    /// Decides one outer row against every entry of a key that has more entries than the batched scan
    /// answers. Pages the entries, reads their rows in batches, and stops at the first match. It starts at
    /// the first entry again, so it does not depend on two reads returning the entries in one sequence.
    /// </summary>
    private async Task<bool> ScanWholeKeyAsync(ProbedKey key, IReadOnlyDictionary<string, ColumnValue> outerRow, CancellationToken token)
    {
        List<ObjectIdValue> page = new(maxPageRows);

        await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> _) in Diagnostics.TableIndexUsage.Count(inner.Store.IndexUsage, index.KvId, inner.Store.ScanIndexEquality(
            ticket.TxnState, index.KvId, scanKeyTypes!, key.Key, KvStoreConstants.DefaultPageSize, token, unique)).ConfigureAwait(false))
        {
            token.ThrowIfCancellationRequested();

            if (node.Stats is { } stats)
                stats.KvScanEntries++;

            if (!readsRows)
            {
                SemiJoinExecutor.RecordInnerRow(inner, plan, rowId);
                return true;
            }

            page.Add(rowId);
            if (page.Count < maxPageRows)
                continue;

            if (await PageMatchesAsync(key.Key, page, outerRow, token).ConfigureAwait(false))
                return true;

            page.Clear();
        }

        return page.Count > 0 && await PageMatchesAsync(key.Key, page, outerRow, token).ConfigureAwait(false);
    }

    private async Task<bool> PageMatchesAsync(CompositeColumnValue key, List<ObjectIdValue> page, IReadOnlyDictionary<string, ColumnValue> outerRow, CancellationToken token)
    {
        ReadOnlyMemory<byte>?[] data = await inner.Store.GetRowsBatchForRead(ticket.TxnState, page, token, largeValues).ConfigureAwait(false);

        for (int i = 0; i < page.Count; i++)
        {
            if (Matches(await DecodeAsync(key, page[i], data[i]).ConfigureAwait(false), outerRow))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Decodes one inner row and counts it as read. A row found through a scan is compared with the probed
    /// value, so an index entry that its row no longer carries gives no match.
    /// </summary>
    private async ValueTask<InnerRow> DecodeAsync(CompositeColumnValue key, ObjectIdValue rowId, ReadOnlyMemory<byte>? data)
    {
        if (data is not { Length: > 0 } bytes)
            return new InnerRow(rowId, null);

        SemiJoinExecutor.CountRowRead(node.Stats, ticket);

        HLCTimestamp txId = ticket.TxnState.TransactionId;
        Dictionary<string, ColumnValue> values = await RowEncoder.DecodeAsync(
            inner.Schema, txId, rowId, bytes, node.Spec.InnerRequiredColumns, node.Spec.InnerLayout.Version).ConfigureAwait(false);

        if (!pointProbe && (!values.TryGetValue(node.InnerKeys[0], out ColumnValue? value) || !SemiJoinExecutor.ColumnValuesEqual(value, key.Values[0])))
            return new InnerRow(rowId, null);

        return new InnerRow(rowId, values);
    }

    /// <summary>Whether an inner row passes the inner filter, and the residual with this outer row.</summary>
    private bool Matches(InnerRow row, IReadOnlyDictionary<string, ColumnValue> outerRow)
    {
        if (row.Values is not { } values)
            return false;

        SemiJoinSpec spec = node.Spec;

        row.PassesFilter ??= spec.InnerFilter is null || SemiJoinExecutor.FilterHolds(spec, values, ticket.Parameters);
        if (!row.PassesFilter.Value)
            return false;

        if (spec.Residual is not null && !SemiJoinExecutor.ResidualHolds(spec.Residual, values, outerRow, ticket.Parameters))
            return false;

        SemiJoinExecutor.RecordInnerRow(inner, plan, row.RowId);
        return true;
    }
}
