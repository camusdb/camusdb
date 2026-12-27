/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Runs the correlated subqueries of the sort keys for each row, and puts their values on the row as hidden
/// cells, so the projection above the sort reads them. A sort key has a correlated subquery only when it names
/// a select-list item (<c>SELECT id, (SELECT COUNT(*) FROM r WHERE r.id = d.id) AS n FROM d ORDER BY n</c>),
/// and a plain SELECT sorts before it projects, so both stages need the value of the same subquery.
///
/// <para><b>Why the value travels with the row.</b> A subquery that ran in the sort and again in the projection
/// would cost two runs for each row. With a volatile body (<c>random()</c>) the two runs would also differ, and
/// the client would get rows that are not in the order of the values it sees. A hidden cell goes through the
/// bounded retention, the spill files and the merge like any other cell.</para>
///
/// <para><b>The cell name</b> is the hidden name of the subquery node
/// (<see cref="CorrelatedSubqueryValues.ParameterPrefix"/>), where
/// <see cref="CorrelatedSubqueryValues.AddForRowAsync"/> looks before it runs a body. The projector drops the
/// cells: a list of items never copies them, and a <c>*</c> skips them. So they never reach an outer query,
/// which numbers its own nodes from zero.</para>
///
/// <para><b>A row with no cells.</b> A stage between the sort and the projection can read the row again
/// (<c>FOR UPDATE</c> does, after it locks the row), and the new row has no hidden cell. The projection then
/// runs the subquery for the row it got, which can hold newer values.</para>
///
/// <para>Not thread-safe: one instance belongs to one sort, whose rows arrive on one path.</para>
/// </summary>
internal sealed class CorrelatedSortKeyCells
{
    private readonly QueryTicket ticket;

    private readonly DatabaseDescriptor database;

    /// <summary>The sort keys that hold a correlated subquery.</summary>
    private readonly List<NodeAst> keys;

    /// <summary>The hidden name of each subquery, once each, in the order of the hidden cells.</summary>
    private readonly string[] names;

    /// <summary>
    /// The layout with the hidden cells for each input layout instance. The rows of one input layout share one
    /// layout, because the spill writer and the order comparer have a fast path for rows with the same layout
    /// instance.
    /// </summary>
    private readonly Dictionary<RowLayout, RowLayout> layouts = new(ReferenceEqualityComparer.Instance);

    private CorrelatedSortKeyCells(QueryTicket ticket, DatabaseDescriptor database, List<NodeAst> keys, string[] names)
    {
        this.ticket = ticket;
        this.database = database;
        this.keys = keys;
        this.names = names;
    }

    /// <summary>The runner for <paramref name="orderBy"/>, or null when no key holds a correlated subquery.</summary>
    public static CorrelatedSortKeyCells? For(QueryTicket ticket, IReadOnlyList<QueryOrderBy> orderBy, DatabaseDescriptor? database)
    {
        if (ticket.ExistsSubqueries is not { } registry)
            return null;

        List<NodeAst>? keys = null;
        List<string> names = [];

        foreach (QueryOrderBy clause in orderBy)
        {
            if (clause.Expression is not { } expression || !CorrelatedSubqueryValues.Contains(expression))
                continue;

            (keys ??= []).Add(expression);

            foreach (string name in CorrelatedSubqueryValues.HiddenNamesOf(expression, registry))
            {
                if (!names.Contains(name))
                    names.Add(name);
            }
        }

        if (keys is null)
            return null;

        if (database is null)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "A sort key with a correlated subquery needs the database it reads");
        }

        return new CorrelatedSortKeyCells(ticket, database, keys, [.. names]);
    }

    /// <summary>
    /// The statement parameters and the value of each subquery of the sort keys for <paramref name="row"/>.
    /// An error of a subquery is kept with its value, and the evaluation of the key throws it when it reads
    /// that value.
    /// </summary>
    public async ValueTask<Dictionary<string, ColumnValue>> RunForRowAsync(QueryResultRow row)
    {
        Dictionary<string, ColumnValue> parameters = CorrelatedSubqueryValues.NewRowParameters(ticket);

        foreach (NodeAst key in keys)
            await CorrelatedSubqueryValues.AddForRowAsync(key, row.Row, ticket, database, parameters).ConfigureAwait(false);

        return parameters;
    }

    /// <summary>
    /// <paramref name="row"/> with the subquery values of <paramref name="parameters"/> as hidden cells. The
    /// input row is not changed. The row stays as it is when a subquery failed and no key read its value (a
    /// CASE branch that is not taken): the error is known only by the identity of its marker, which a spill
    /// file does not keep, so the projection runs the subquery again.
    /// </summary>
    public QueryResultRow Attach(QueryResultRow row, Dictionary<string, ColumnValue> parameters)
    {
        foreach (string name in names)
        {
            if (CorrelatedSubqueryValues.IsDeferredError(parameters[name]))
                return row;
        }

        if (row.Row is QueryRow input)
        {
            if (!layouts.TryGetValue(input.Layout, out RowLayout? layout))
            {
                layout = input.Layout.Append(names);
                layouts.Add(input.Layout, layout);
            }

            int width = input.Layout.Count;
            ColumnValue[] cells = new ColumnValue[width + names.Length];

            for (int i = 0; i < width; i++)
                cells[i] = input.GetColumnValue(i);

            for (int i = 0; i < names.Length; i++)
                cells[width + i] = parameters[names[i]];

            return new QueryResultRow(row.RowId, new QueryRow(input.RowId, layout, cells));
        }

        Dictionary<string, ColumnValue> copy = new(row.Row.Count + names.Length, StringComparer.OrdinalIgnoreCase);

        foreach (KeyValuePair<string, ColumnValue> cell in row.Row)
            copy[cell.Key] = cell.Value;

        foreach (string name in names)
            copy[name] = parameters[name];

        return new QueryResultRow(row.RowId, copy);
    }
}
