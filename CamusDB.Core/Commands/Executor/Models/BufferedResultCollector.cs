/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Cache;

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// Reads a whole query cursor into memory for a transport that sends its response only after the
/// last row: the buffered REST endpoints, and the RETURNING rows that the stream endpoints collect
/// before their commit. It stops with <see cref="CamusDBErrorCodes.ResultSetTooLarge"/> as soon as the
/// rows pass <see cref="CamusDBOptions.MaxBufferedResultRows"/> or their estimated memory passes
/// <see cref="CamusDBOptions.MaxBufferedResultBytes"/>.
///
/// <para>The cap is at the consumer, because the same cursor feeds the streaming
/// transports, which hold one row at a time and must stay unbounded. Only a consumer that keeps
/// every row can run the node out of memory. The SQL session of a C# trigger or procedure is such a
/// consumer too, and enforces the same two settings (<see cref="BufferedResultCap"/>). Without the cap, one
/// statement of a few bytes, such as <c>SELECT * FROM a, b</c> over two tables of 100,000 rows, grows
/// the managed heap until the process dies, with no error to the caller and no rollback.</para>
///
/// <para>Callers must collect <b>before</b> they commit, as they already do so that a serializable
/// retry can restart. The refusal then rolls the statement back, and a client is never told that a
/// committed write failed.</para>
///
/// <para>The byte estimate is <see cref="QueryResultCache.EstimateRowBytes"/>, which errs high. It
/// reads every cell of a lazy row; the JSON writer reads the same cells later, so the extra cost is
/// a walk, not a decode.</para>
/// </summary>
public static class BufferedResultCollector
{
    /// <summary>
    /// Reads every row of <paramref name="cursor"/> into a list, with the caps of
    /// <paramref name="options"/>. Disposes the cursor's enumerator on every path, so a refusal
    /// releases the scan at once.
    /// </summary>
    /// <exception cref="CamusDBException"><see cref="CamusDBErrorCodes.ResultSetTooLarge"/>.</exception>
    public static async Task<List<QueryResultRow>> CollectAsync(
        IAsyncEnumerable<QueryResultRow> cursor,
        CamusDBOptions options,
        CancellationToken cancellationToken = default)
    {
        BufferedResultCap cap = new(
            options, "one buffered response", "Use /execute-sql-query-stream or the gRPC query stream, or page the result with LIMIT.");

        List<QueryResultRow> rows = [];

        await foreach (QueryResultRow row in cursor.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            cap.Admit(row);
            rows.Add(row);
        }

        return rows;
    }
}

/// <summary>
/// Counts the rows and the estimated bytes of one result that a consumer keeps in memory, and stops it at
/// <see cref="CamusDBOptions.MaxBufferedResultRows"/> or <see cref="CamusDBOptions.MaxBufferedResultBytes"/>.
/// The consumer calls <see cref="Admit"/> before it keeps a row, so it never holds more than the cap.
/// </summary>
/// <param name="options">The settings. Zero turns a cap off.</param>
/// <param name="holder">What holds the rows, for the message.</param>
/// <param name="advice">What the user can do, as whole sentences, for the message.</param>
internal sealed class BufferedResultCap(CamusDBOptions options, string holder, string advice)
{
    private readonly int maxRows = options.MaxBufferedResultRows;

    private readonly long maxBytes = options.MaxBufferedResultBytes;

    private int rows;

    private long bytes;

    /// <summary>Counts <paramref name="row"/>, or refuses the result.</summary>
    /// <exception cref="CamusDBException"><see cref="CamusDBErrorCodes.ResultSetTooLarge"/>.</exception>
    public void Admit(QueryResultRow row)
    {
        if (maxRows > 0 && rows >= maxRows)
            throw new CamusDBException(
                CamusDBErrorCodes.ResultSetTooLarge,
                $"The result has more than {maxRows} rows, the most {holder} may hold (max_buffered_result_rows). {advice}");

        rows++;

        if (maxBytes <= 0)
            return;

        bytes += QueryResultCache.EstimateRowBytes(row);

        if (bytes > maxBytes)
            throw new CamusDBException(
                CamusDBErrorCodes.ResultSetTooLarge,
                $"The result needs more than {maxBytes} bytes, the most {holder} may hold (max_buffered_result_bytes). {advice}");
    }
}
