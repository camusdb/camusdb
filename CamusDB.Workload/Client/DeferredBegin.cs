/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data.Common;
using CamusDB.Client;

namespace CamusDB.Workload.Client;

/// <summary>
/// Runs the statements of one transaction attempt, and with <c>--begin-with-first-statement</c> sends
/// <c>BEGIN</c> in the same exchange as the first statement.
///
/// <para>A CamusDB transaction begun with <see cref="CamusTransactionOptions.DeferBegin"/> sends nothing
/// from <c>BeginTransaction</c>. An ordinary command then starts it with a <c>BEGIN</c> exchange of its
/// own, sent before the statement, so deferring alone saves no round trip. A <see cref="CamusPipeline"/>
/// carries the <c>BEGIN</c> inside its first send. This class therefore sends the first statement as a
/// one-statement pipeline and every later statement as an ordinary command. The transaction then costs
/// the exchanges Npgsql spends on PostgreSQL, where the driver writes <c>BEGIN</c> ahead of the first
/// statement in one message.</para>
///
/// <para>When the flag is off, or the transaction is not a deferred CamusDB one, every statement runs as
/// an ordinary command. The statements of one attempt run one at a time, so the class needs no
/// synchronization. A failed first statement, including a failed <c>BEGIN</c> inside it, throws from
/// <see cref="ReaderAsync"/> or <see cref="NonQueryAsync"/> as an ordinary command's failure would, and
/// the caller's usual failure path rolls back and classifies it.</para>
/// </summary>
public sealed class DeferredBegin
{
    private CamusTransaction? _pending;

    private DeferredBegin(CamusTransaction? pending, int beginExchanges)
    {
        _pending = pending;
        BeginExchanges = beginExchanges;
    }

    /// <summary>
    /// The round trips this attempt's <c>BEGIN</c> costs: none when it rides the first statement or on
    /// PostgreSQL, one for an ordinary CamusDB <c>BEGIN</c> (see <see cref="DbSql.BeginExchanges"/>).
    /// </summary>
    public int BeginExchanges { get; }

    /// <summary>
    /// A runner for <paramref name="tx"/> on <paramref name="conn"/>. It pipelines the first statement
    /// only when <paramref name="enabled"/> is set and <paramref name="tx"/> is a CamusDB transaction that
    /// has not started, which is one begun with <see cref="CamusTransactionOptions.DeferBegin"/>.
    /// </summary>
    public static DeferredBegin For(DbConnection conn, DbTransaction tx, bool enabled)
    {
        CamusTransaction? pending = enabled && tx is CamusTransaction { IsStarted: false } camus ? camus : null;
        return new DeferredBegin(pending, pending is null ? conn.BeginExchanges() : 0);
    }

    /// <summary>Runs <paramref name="cmd"/> and returns its reader.</summary>
    public async Task<DbDataReader> ReaderAsync(DbCommand cmd, CancellationToken ct)
    {
        CamusTransaction? tx = TakePending();
        if (tx is null)
            return await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);

        CamusPipeline pipeline = tx.CreatePipeline();
        Task<CamusDataReader> reader = pipeline.QueueReader((CamusCommand)cmd);
        await SendAsync(pipeline, reader, ct).ConfigureAwait(false);
        return await reader.ConfigureAwait(false);
    }

    /// <summary>Runs <paramref name="cmd"/> and returns its affected-row count.</summary>
    public async Task<int> NonQueryAsync(DbCommand cmd, CancellationToken ct)
    {
        CamusTransaction? tx = TakePending();
        if (tx is null)
            return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

        CamusPipeline pipeline = tx.CreatePipeline();
        Task<int> count = pipeline.QueueNonQuery((CamusCommand)cmd);
        await SendAsync(pipeline, count, ct).ConfigureAwait(false);
        return await count.ConfigureAwait(false);
    }

    private CamusTransaction? TakePending()
    {
        CamusTransaction? tx = _pending;
        _pending = null;
        return tx;
    }

    private static async Task SendAsync(CamusPipeline pipeline, Task statement, CancellationToken ct)
    {
        try
        {
            await pipeline.SendAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            // The send throws the statement's failure, and the statement's own task carries the same
            // one. Observe that task so its exception is not reported as unobserved.
            _ = statement.ContinueWith(static t => _ = t.Exception, CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            throw;
        }
    }
}
