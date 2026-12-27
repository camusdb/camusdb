
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.SQLParser;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

internal sealed class QueryProjector
{
    /// <summary>
    /// Evaluates the select list for each row of <paramref name="dataCursor"/>. An item with a correlated
    /// subquery runs that subquery for each row first, and the item reads its value, see
    /// <see cref="CorrelatedSubqueryValues"/>. A subquery that a sort key needed already has its value on the
    /// row and does not run again. Every other item evaluates as before, with no extra cost.
    /// </summary>
    /// <param name="database">The database a correlated subquery reads. Only a select list that holds one
    /// needs it; a RETURNING list has none.</param>
    internal async IAsyncEnumerable<QueryResultRow> ProjectResultset(
        QueryTicket ticket,
        IAsyncEnumerable<QueryResultRow> dataCursor,
        DatabaseDescriptor? database = null)
    {
        if (ticket.Projection is null || ticket.Projection.Count == 0)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "This resultset shouldn't be projected");

        if (ticket.GroupBy is { Count: > 0 })
        {
            // The aggregator keyed each projected cell by its row key, so the same keys read it back.
            string[] visibleColumns = ticket.ProjectionRowKeys;

            await foreach (QueryResultRow resultRow in dataCursor.ConfigureAwait(false))
            {
                Dictionary<string, ColumnValue> projected = new(visibleColumns.Length, StringComparer.OrdinalIgnoreCase);

                foreach (string columnName in visibleColumns)
                    projected[columnName] = resultRow.Row[columnName];

                yield return new QueryResultRow(resultRow.RowId, projected);
            }

            yield break;
        }

        // Build a fixed projection layout once before the row loop so rows can be emitted as
        // QueryRow (ColumnValue[] + shared RowLayout) instead of a per-row Dictionary.
        // Returns null when any projection item is ExprAllFields (SELECT *) because the output
        // set depends on the input row's columns and cannot be fixed at plan time.
        RowLayout? projLayout = TryBuildProjectionLayout(ticket);
        bool[]? correlated = FindCorrelatedItems(ticket, database);

        if (projLayout is not null)
        {
            await foreach (QueryResultRow resultRow in dataCursor)
            {
                QueryRow? inputQr = resultRow.Row as QueryRow;
                ColumnValue[] values = new ColumnValue[projLayout.Count];
                Dictionary<string, ColumnValue>? parameters = correlated is null
                    ? ticket.Parameters
                    : await RowParametersAsync(ticket, correlated, resultRow.Row, database!).ConfigureAwait(false);

                for (int i = 0; i < ticket.Projection.Count; i++)
                {
                    NodeAst ast = ticket.Projection[i];
                    values[i] = EvalOrProjectExprFast(ticket, ast, resultRow.Row, inputQr, i, parameters);
                }

                yield return new(resultRow.RowId, new QueryRow(resultRow.RowId, projLayout, values));
            }

            yield break;
        }

        // Star path: a select list that mixes * with other items, so the output set depends on the
        // input row's columns. The explicit items' row keys depend on those columns too (an item named
        // like an expanded column must not share its cell), so they are resolved against the first row
        // and again only if a later row arrives under a different layout. A QueryRow input also gets
        // its output layout from that same step (StarLayout), so the row it emits is a QueryRow too.
        string[]? starRowKeys = null;
        RowLayout? starKeysLayout = null;
        StarLayout? starLayout = null;

        // A * must not expand to a hidden cell: a window column of a windowed SELECT's derived table, or the
        // value of a correlated subquery that the sort below computed.
        HiddenCells hidden = new(
            Windows: QueryPostScanPipeline.IsWindowedSource(ticket),
            SubqueryValues: correlated is not null);

        await foreach (QueryResultRow resultRow in dataCursor)
        {
            QueryRow? inputQr = resultRow.Row as QueryRow;
            RowLayout? inputLayout = inputQr?.Layout;

            if (starRowKeys is null || !ReferenceEquals(inputLayout, starKeysLayout))
            {
                starRowKeys = QueryProjectionResolver.GetRowKeys(ticket.Projection, resultRow.Row.Keys);
                starKeysLayout = inputLayout;
                starLayout = inputLayout is null ? null : StarLayout.Build(ticket.Projection, starRowKeys, inputLayout, hidden);
            }

            Dictionary<string, ColumnValue>? parameters = correlated is null
                ? ticket.Parameters
                : await RowParametersAsync(ticket, correlated, resultRow.Row, database!).ConfigureAwait(false);

            if (inputQr is not null)
            {
                yield return new(resultRow.RowId, starLayout!.Project(ticket, inputQr, starRowKeys, parameters));
                continue;
            }

            Dictionary<string, ColumnValue> projected = new(resultRow.Row.Count + ticket.Projection.Count, StringComparer.OrdinalIgnoreCase);

            for (int i = 0; i < ticket.Projection.Count; i++)
            {
                NodeAst ast = ticket.Projection[i];

                if (ast.nodeType == NodeType.ExprAllFields)
                {
                    foreach (KeyValuePair<string, ColumnValue> keyValue in resultRow.Row)
                    {
                        if (hidden.Contains(keyValue.Key))
                            continue;

                        projected[keyValue.Key] = keyValue.Value;
                    }

                    continue;
                }

                projected[starRowKeys[i]] = EvalOrProjectExpr(ticket, ast, resultRow.Row, starRowKeys[i], parameters);
            }

            yield return new(resultRow.RowId, projected);
        }
    }

    /// <summary>
    /// The kinds of hidden cell that an input row of the select list can hold. A <c>*</c> leaves out each one.
    /// </summary>
    /// <param name="Windows">The rows come from a windowed SELECT's derived table
    /// (<see cref="QueryPostScanPipeline.IsWindowedSource"/>).</param>
    /// <param name="SubqueryValues">The select list has a correlated subquery, so a sort below can have put its
    /// value on the row (<see cref="CorrelatedSortKeyCells"/>).</param>
    private readonly record struct HiddenCells(bool Windows, bool SubqueryValues)
    {
        public bool Contains(string columnName) =>
            (Windows && WindowQueryRewriter.IsHiddenColumn(columnName))
            || (SubqueryValues && CorrelatedSubqueryValues.IsHiddenCell(columnName));
    }

    /// <summary>
    /// Marks each select-list item that holds a correlated subquery, or returns null when none does, which
    /// keeps the loop free of any extra work. Computed once for the whole result.
    /// </summary>
    private static bool[]? FindCorrelatedItems(QueryTicket ticket, DatabaseDescriptor? database)
    {
        if (ticket.ExistsSubqueries is null)
            return null;

        bool[]? correlated = null;

        for (int i = 0; i < ticket.Projection!.Count; i++)
        {
            if (!CorrelatedSubqueryValues.Contains(ticket.Projection[i]))
                continue;

            if (database is null)
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    "A select list with a correlated subquery needs the database it reads");
            }

            correlated ??= new bool[ticket.Projection.Count];
            correlated[i] = true;
        }

        return correlated;
    }

    /// <summary>The statement parameters and the value of each correlated subquery of the select list for one row.</summary>
    private static async ValueTask<Dictionary<string, ColumnValue>> RowParametersAsync(
        QueryTicket ticket,
        bool[] correlated,
        IReadOnlyDictionary<string, ColumnValue> row,
        DatabaseDescriptor database)
    {
        Dictionary<string, ColumnValue> parameters = CorrelatedSubqueryValues.NewRowParameters(ticket);

        for (int i = 0; i < correlated.Length; i++)
        {
            if (correlated[i])
                await CorrelatedSubqueryValues.AddForRowAsync(ticket.Projection![i], row, ticket, database, parameters).ConfigureAwait(false);
        }

        return parameters;
    }

    /// <summary>
    /// Builds the fixed <see cref="RowLayout"/> of the projection output, one slot per select-list
    /// item, named by the item's row key (<see cref="QueryTicket.ProjectionRowKeys"/>). Row keys are
    /// unique, so two items that share an output name (<c>SELECT a.id, b.id</c>) still get one slot
    /// each. Returns null when any item is <see cref="NodeType.ExprAllFields"/> (SELECT *): the
    /// output column set then depends on the input row and cannot be fixed ahead of the loop.
    /// </summary>
    private static RowLayout? TryBuildProjectionLayout(QueryTicket ticket)
    {
        for (int i = 0; i < ticket.Projection!.Count; i++)
        {
            if (ticket.Projection[i].nodeType == NodeType.ExprAllFields)
                return null;
        }

        return RowLayout.ForColumns(ticket.ProjectionRowKeys);
    }

    /// <summary>
    /// Evaluates a single projection expression for the QueryRow fast path.
    /// When <paramref name="inputQr"/> is non-null (scanner-emitted row), passes it to
    /// <see cref="SqlExecutor.EvalExpr(NodeAst,QueryRow,Dictionary{string,ColumnValue}?,QueryRowNameResolver?)"/>
    /// so column identifier lookups use ordinal access rather than the dictionary adapter.
    /// </summary>
    private static ColumnValue EvalOrProjectExprFast(
        QueryTicket ticket,
        NodeAst ast,
        IReadOnlyDictionary<string, ColumnValue> row,
        QueryRow? inputQr,
        int projectionIndex,
        Dictionary<string, ColumnValue>? parameters)
    {
        // The aggregator already computed this cell and stored it under the item's row key.
        if (QueryExpressionClassifier.IsAggregateProjection(ast)
            || QueryExpressionClassifier.IsCompoundAggregateProjection(ast))
        {
            return row[ticket.ProjectionRowKeys[projectionIndex]];
        }

        NodeAst unwrapped = QueryExpressionClassifier.UnwrapAlias(ast);

        if (inputQr is not null)
            return SqlExecutor.EvalExpr(unwrapped, inputQr, parameters, ticket.RowNameResolver);

        return SqlExecutor.EvalExpr(unwrapped, row, parameters, ticket.RowNameResolver);
    }

    private static ColumnValue EvalOrProjectExpr(
        QueryTicket ticket,
        NodeAst ast,
        IReadOnlyDictionary<string, ColumnValue> row,
        string rowKey,
        Dictionary<string, ColumnValue>? parameters)
    {
        if (QueryExpressionClassifier.IsAggregateProjection(ast)
            || QueryExpressionClassifier.IsCompoundAggregateProjection(ast))
        {
            return row[rowKey];
        }

        return SqlExecutor.EvalExpr(
            QueryExpressionClassifier.UnwrapAlias(ast),
            row,
            parameters,
            ticket.RowNameResolver);
    }

    /// <summary>
    /// The output of a select list with <c>*</c> over one input <see cref="RowLayout"/>: the output layout,
    /// and for each output slot the input slot it copies or the select-list item that computes it. Built one
    /// time for each input layout, so a row costs one value array and no key hashing.
    ///
    /// <para>The output is the same as the dictionary that the star path builds for a dictionary row, in
    /// keys, key order and values. A key takes the position of its first write and the value of its last
    /// write: that is the case of a column that two <c>*</c> items expand, or of two input slots with one
    /// name. A hidden cell (<see cref="HiddenCells"/>) is left out. The output layout has no
    /// alias names, because the dictionary has only the keys it writes; a join input's bare-name aliases
    /// therefore do not resolve on the output row, the same as before.</para>
    ///
    /// <para>The object is immutable after <see cref="Build"/>, and one projection loop owns it.</para>
    /// </summary>
    private sealed class StarLayout
    {
        private readonly RowLayout output;

        // For each output slot: the input slot it copies, or -1 when a select-list item computes it.
        private readonly int[] copyFrom;

        // For each select-list item: the output slot it writes, or -1 for a * item.
        private readonly int[] itemSlot;

        private StarLayout(RowLayout output, int[] copyFrom, int[] itemSlot)
        {
            this.output = output;
            this.copyFrom = copyFrom;
            this.itemSlot = itemSlot;
        }

        public static StarLayout Build(IReadOnlyList<NodeAst> projection, string[] rowKeys, RowLayout input, HiddenCells hidden)
        {
            Dictionary<string, int> slotOf = new(input.Count + projection.Count, StringComparer.OrdinalIgnoreCase);
            List<string> names = new(input.Count + projection.Count);
            List<int> copyFrom = new(input.Count + projection.Count);
            int[] itemSlot = new int[projection.Count];

            for (int i = 0; i < projection.Count; i++)
            {
                if (projection[i].nodeType == NodeType.ExprAllFields)
                {
                    itemSlot[i] = -1;

                    for (int ordinal = 0; ordinal < input.Count; ordinal++)
                    {
                        string name = input.OutputNames[ordinal];

                        if (hidden.Contains(name))
                            continue;

                        if (slotOf.TryGetValue(name, out int existing))
                        {
                            copyFrom[existing] = ordinal;
                            continue;
                        }

                        slotOf.Add(name, names.Count);
                        names.Add(name);
                        copyFrom.Add(ordinal);
                    }

                    continue;
                }

                string key = rowKeys[i];

                if (slotOf.TryGetValue(key, out int slot))
                {
                    copyFrom[slot] = -1;
                    itemSlot[i] = slot;
                    continue;
                }

                slotOf.Add(key, names.Count);
                itemSlot[i] = names.Count;
                names.Add(key);
                copyFrom.Add(-1);
            }

            // A later write to a slot wins, so a * that expands after an item with the same key copies
            // the input cell into that slot, and the item's value is not kept.
            for (int i = 0; i < projection.Count; i++)
            {
                if (itemSlot[i] >= 0 && copyFrom[itemSlot[i]] >= 0)
                    itemSlot[i] = -2;
            }

            return new StarLayout(RowLayout.ForColumns(names), copyFrom.ToArray(), itemSlot);
        }

        /// <summary>
        /// The output row for <paramref name="input"/>. Each item is evaluated in select-list order, as in the
        /// dictionary path, so an error of an item comes from the same item.
        /// </summary>
        public QueryRow Project(QueryTicket ticket, QueryRow input, string[] rowKeys, Dictionary<string, ColumnValue>? parameters)
        {
            ColumnValue[] values = new ColumnValue[output.Count];

            for (int i = 0; i < itemSlot.Length; i++)
            {
                int slot = itemSlot[i];

                if (slot == -1)
                    continue;

                ColumnValue value = EvalItem(ticket, ticket.Projection![i], input, rowKeys[i], parameters);

                if (slot >= 0)
                    values[slot] = value;
            }

            for (int slot = 0; slot < copyFrom.Length; slot++)
            {
                if (copyFrom[slot] >= 0)
                    values[slot] = input.GetColumnValue(copyFrom[slot]);
            }

            return new QueryRow(input.RowId, output, values);
        }

        private static ColumnValue EvalItem(
            QueryTicket ticket,
            NodeAst ast,
            QueryRow input,
            string rowKey,
            Dictionary<string, ColumnValue>? parameters)
        {
            if (QueryExpressionClassifier.IsAggregateProjection(ast)
                || QueryExpressionClassifier.IsCompoundAggregateProjection(ast))
            {
                return input[rowKey];
            }

            return SqlExecutor.EvalExpr(QueryExpressionClassifier.UnwrapAlias(ast), input, parameters, ticket.RowNameResolver);
        }
    }
}
