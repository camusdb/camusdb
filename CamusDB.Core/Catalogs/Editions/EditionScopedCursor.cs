/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>
/// Binds the cursor of a query to the edition its statement entered. A client pulls the cursor after the
/// statement returned, in a flow that never saw the <see cref="EditionScope"/> of the statement, and a row
/// can need a catalog lookup (a subquery, a view, a decode of a past layout). Each pull enters the selection
/// again, so the rows are read with the catalog that the plan used.
/// </summary>
internal static class EditionScopedCursor
{
    /// <summary>
    /// Wraps <paramref name="cursor"/> so each pull enters <paramref name="selection"/>. A selection that the
    /// statement resolved to the shared schema needs no wrap: its rows read what a flow with no selection
    /// reads, and the wrap would write the async-local value twice for each row. A selection that is not
    /// resolved yet is kept, so an open during the pull still resolves and checks it.
    /// </summary>
    public static IAsyncEnumerable<T> Bind<T>(IAsyncEnumerable<T> cursor, EditionSelection? selection) =>
        selection is null || (selection.DatabaseId is not null && selection.View is null)
            ? cursor
            : new ScopedEnumerable<T>(cursor, selection);

    private sealed class ScopedEnumerable<T>(IAsyncEnumerable<T> inner, EditionSelection selection) : IAsyncEnumerable<T>
    {
        public IAsyncEnumerator<T> GetAsyncEnumerator(CancellationToken cancellationToken = default)
        {
            EditionSelection? previous = EditionScope.Swap(selection);
            try
            {
                return new ScopedEnumerator<T>(inner.GetAsyncEnumerator(cancellationToken), selection);
            }
            finally
            {
                EditionScope.Swap(previous);
            }
        }
    }

    private sealed class ScopedEnumerator<T>(IAsyncEnumerator<T> inner, EditionSelection selection) : IAsyncEnumerator<T>
    {
        public T Current => inner.Current;

        public ValueTask<bool> MoveNextAsync()
        {
            EditionSelection? previous = EditionScope.Swap(selection);
            try
            {
                return inner.MoveNextAsync();
            }
            finally
            {
                EditionScope.Swap(previous);
            }
        }

        public ValueTask DisposeAsync()
        {
            EditionSelection? previous = EditionScope.Swap(selection);
            try
            {
                return inner.DisposeAsync();
            }
            finally
            {
                EditionScope.Swap(previous);
            }
        }
    }
}
