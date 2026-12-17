/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// A row scan that survives a page the store could not serve for now. It opens the scan again after the
/// last row it returned, so the caller sees each row once and keeps the work it did.
///
/// <para>It retries <see cref="CamusDBErrorCodes.TransactionMustRetry"/> only. Two common causes are a
/// leader election of the partition and a row whose write waits for its outcome, and both end by
/// themselves. Every other error goes to the caller. That includes
/// <see cref="CamusDBErrorCodes.SnapshotTooOld"/>, which the same snapshot always gets again.</para>
///
/// <para><b>The transaction must read one fixed snapshot</b>, and must not be one that the store
/// validates at commit: the part read after a retry then belongs to the same state as the part before
/// it. The snapshot of a background <c>ANALYZE</c> is such a transaction.</para>
/// </summary>
internal static class ResumableRowScan
{
    /// <summary>
    /// Retries in a row that return no row before the scan gives up. One returned row starts the count
    /// again. The waits between them add up to about 23 s, which is longer than an election takes.
    /// </summary>
    internal const int MaxRetriesWithoutProgress = 8;

    private const int FirstDelayMs = 250;

    private const int MaxDelayMs = 5_000;

    /// <summary>Reads the rows of <paramref name="open"/> in row-id order.</summary>
    /// <param name="open">Opens the scan after a row id (exclusive), or at the first row for null.</param>
    /// <param name="beforeRetry">Runs after the wait and before the scan opens again. It throws to end the
    /// scan, when the reason to read may be gone by then. Null to always go on.</param>
    /// <param name="clock">The clock of the waits; null for the system clock.</param>
    internal static async IAsyncEnumerable<(ObjectIdValue rowId, ReadOnlyMemory<byte> data)> ReadAsync(
        Func<ObjectIdValue?, IAsyncEnumerable<(ObjectIdValue rowId, ReadOnlyMemory<byte> data)>> open,
        Func<CancellationToken, ValueTask>? beforeRetry,
        TimeProvider? clock = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ObjectIdValue? lastRowId = null;
        int retries = 0;

        while (true)
        {
            await using (IAsyncEnumerator<(ObjectIdValue rowId, ReadOnlyMemory<byte> data)> rows =
                         open(lastRowId).GetAsyncEnumerator(cancellationToken))
            {
                while (true)
                {
                    bool hasRow;

                    // The catch sits around the advance alone: C# forbids a yield inside a try block that has
                    // a catch, and an error of the caller's own work on a row must not read the row again.
                    try
                    {
                        hasRow = await rows.MoveNextAsync().ConfigureAwait(false);
                    }
                    catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.TransactionMustRetry && retries < MaxRetriesWithoutProgress)
                    {
                        break;
                    }

                    if (!hasRow)
                        yield break;

                    lastRowId = rows.Current.rowId;
                    retries = 0;

                    yield return rows.Current;
                }
            }

            await Task.Delay(DelayBefore(retries++), clock ?? TimeProvider.System, cancellationToken).ConfigureAwait(false);

            if (beforeRetry is not null)
                await beforeRetry(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>The wait before a retry that follows <paramref name="earlierRetries"/> retries without a row.</summary>
    private static TimeSpan DelayBefore(int earlierRetries) =>
        TimeSpan.FromMilliseconds(Math.Min(FirstDelayMs << earlierRetries, MaxDelayMs));
}
