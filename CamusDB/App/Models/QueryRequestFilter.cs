/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.App.Models;

/// <summary>
/// One filter of a <c>/query</c>, <c>/update</c> or <c>/delete</c> request, as the JSON body carries it.
///
/// <para>The body has its own type because the engine type <see cref="QueryFilter"/> takes its value as an
/// argument of the constructor. The JSON reader passes a null reference there for a JSON <c>null</c> and also
/// for an absent field. The first is the NULL value and the second is a mistake of the client. A property
/// tells them apart, because the reader calls its setter only for a field that is in the body.</para>
/// </summary>
public sealed class QueryRequestFilter
{
    private ColumnValue? value;

    /// <summary>The column to compare. The engine refuses a filter without one.</summary>
    public string? ColumnName { get; set; }

    /// <summary>The comparison operator. The engine refuses a filter without one.</summary>
    public string? Op { get; set; }

    /// <summary>
    /// The value to compare with. A JSON <c>null</c> is read as <see cref="ColumnValue.Null"/>. A null
    /// reference means that the body has no value, and <see cref="QueryFilter"/> refuses it.
    /// </summary>
    public ColumnValue? Value
    {
        get => value;
        set => this.value = value ?? ColumnValue.Null;
    }

    /// <summary>
    /// The engine filters of a request, or null when it has none. Call this inside the statement: it refuses a
    /// filter that has no value, and a refusal must end an explicit transaction as any failed statement does.
    /// </summary>
    internal static List<QueryFilter>? ToFilters(List<QueryRequestFilter?>? filters)
    {
        if (filters is null || filters.Count == 0)
            return null;

        List<QueryFilter> result = new(filters.Count);
        foreach (QueryRequestFilter? filter in filters)
            result.Add(new QueryFilter(filter?.ColumnName ?? "", filter?.Op ?? "", filter?.Value));
        return result;
    }
}
