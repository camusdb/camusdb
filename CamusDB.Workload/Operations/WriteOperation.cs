/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data.Common;
using System.Diagnostics;
using CamusDB.Client;
using CamusDB.Workload.Client;
using CamusDB.Workload.Workload;

namespace CamusDB.Workload.Operations;

/// <summary>
/// One read/write transaction under the run's configured isolation/locking (defaults: ReadCommitted,
/// Optimistic): BEGIN, read each target row's balance+version, then UPDATE it with a bounded balance change and
/// <c>version = version + 1</c>, and COMMIT — success is counted only after the commit returns. All
/// target rows come from the worker's own <see cref="WorkerShard"/>, so two workers never touch the
/// same row and the baseline is structurally conflict-free. A shard is a stride over the row index, so
/// on a multi-table dataset one transaction can update rows in different tables — each row is written
/// in the table <see cref="Dataset.TableOf"/> assigns it. The begin/read/update/commit spans are
/// timed separately so the report can attribute where a write spends time (the prior investigation
/// found commit — durable WAL — dominates). A conflict here is not retried into a better number; it is
/// classified and surfaced so the run can be invalidated per the non-conflicting contract.
///
/// <para>With <c>--pipeline</c> the same transaction is two <see cref="CamusPipeline"/> exchanges —
/// <c>[BEGIN, every read]</c> then <c>[every update, COMMIT]</c> — whatever the row count, instead of
/// <c>2 + 2 × rows</c> round trips. The read stage then times the first exchange and the commit stage
/// the second; begin and update read as zero.</para>
///
/// <para>On the postgres backend the transaction runs on a pooled connection leased for the whole
/// operation, and the begin stage times that lease, since the driver sends <c>BEGIN</c> with the first
/// read. Pipelined frames are CamusDB's protocol; the CLI refuses <c>--pipeline</c> on that backend.</para>
/// </summary>
public sealed class WriteOperation : IWriteOperation
{
    private readonly CamusTransactionOptions _options;
    private readonly ConnectionSet _connections;
    private readonly Dataset _dataset;
    private readonly int _writesPerTransaction;
    private readonly bool _pipeline;
    private readonly bool _beginWithFirstStatement;
    private long _committedRows;
    private long _indeterminateTxns;

    public WriteOperation(
        ConnectionSet connections, Dataset dataset, int writesPerTransaction,
        CamusLocking locking = CamusLocking.Optimistic,
        CamusIsolationLevel isolationLevel = CamusIsolationLevel.ReadCommitted,
        bool pipeline = false,
        bool beginWithFirstStatement = false)
    {
        _connections = connections;
        _dataset = dataset;
        _writesPerTransaction = Math.Max(1, writesPerTransaction);
        _pipeline = pipeline;
        _beginWithFirstStatement = beginWithFirstStatement;
        _options = new CamusTransactionOptions
        {
            IsolationLevel = isolationLevel,
            Mode = CamusTransactionMode.ReadWrite,
            Locking = locking,
            DeferBegin = pipeline || beginWithFirstStatement,
        };
    }

    /// <summary>
    /// Total rows durably committed by this operation across the whole run — warm-up <em>and</em>
    /// measured windows. Reconciliation compares this to the persisted <c>SUM(version)</c>, because the
    /// database accumulates version increments from warm-up writes too, while the reported throughput
    /// counts only the measured window. Comparing the persisted sum to measured writes alone would
    /// always over-count by the warm-up writes.
    /// </summary>
    public long CommittedRows => System.Threading.Interlocked.Read(ref _committedRows);

    /// <summary>
    /// Transactions whose commit round trip failed without a server verdict, across the whole run
    /// (warm-up <em>and</em> measured windows, mirroring <see cref="CommittedRows"/>). Each may have
    /// durably committed all of its row writes or none; reconciliation widens its expected
    /// <c>SUM(version)</c> delta by up to this count × writes-per-transaction to admit both outcomes.
    /// </summary>
    public long IndeterminateTxns => System.Threading.Interlocked.Read(ref _indeterminateTxns);

    /// <summary>Writes per transaction as configured; a shard smaller than that writes fewer, so this
    /// is the ceiling the band needs.</summary>
    public int RowsPerTransaction => _writesPerTransaction;

    /// <summary>Always 0: the shard-disjoint baseline has no retry loop because it cannot conflict.</summary>
    public long RetryAttempts => 0;

    /// <summary>Always 0, for the same reason as <see cref="RetryAttempts"/>.</summary>
    public long RetriedTxns => 0;

    /// <summary>Always 1: every transaction is a single attempt.</summary>
    public long MaxAttemptsUsed => 1;

    public async Task<OperationResult> ExecuteAsync(WorkerShard shard, long baseRowIndex, CancellationToken ct)
    {
        // Derive distinct in-shard target rows for a multi-row transaction from the base row.
        long baseOrdinal = shard.OrdinalOf(baseRowIndex);
        int count = (int)Math.Min(_writesPerTransaction, shard.OwnedCount);
        long[] rowIndexes = new long[count];
        for (int k = 0; k < count; k++)
        {
            long ordinal = (baseOrdinal + k) % shard.OwnedCount;
            rowIndexes[k] = shard.RowIndexAt(ordinal);
        }

        if (_pipeline)
            return await ExecutePipelinedAsync(_connections.NextWrite(), rowIndexes, ct).ConfigureAwait(false);

        double beginMs = 0, readMs = 0, updateMs = 0, commitMs = 0;
        long ts = Stopwatch.GetTimestamp();

        DbLease lease = default;
        DbTransaction tx;
        try
        {
            lease = await _connections.LeaseWriteAsync(ct).ConfigureAwait(false);
            tx = await lease.Connection.BeginAsync(_options, ct).ConfigureAwait(false);
            beginMs = Elapsed(ref ts);
        }
        catch (Exception ex)
        {
            await lease.DisposeAsync().ConfigureAwait(false);
            (OperationStatus status, string code) = ErrorClassifier.Classify(ex);
            return OperationResult.Failure(OperationKind.Write, status, code, ErrorClassifier.MessageOf(ex));
        }

        await using (lease)
        {
            DbConnection conn = lease.Connection;
            DeferredBegin run = DeferredBegin.For(conn, tx, _beginWithFirstStatement);

            // False until control reaches the commit call itself. A SELECT/UPDATE failure — even one thrown
            // after the row work — is a definite abort because no commit was ever requested; only an
            // exception from the commit round trip leaves the durable outcome unknown.
            bool commitSubmitted = false;
            try
            {
                foreach (long rowIndex in rowIndexes)
                {
                    (string id, _, _, _) = _dataset.RowFor(rowIndex);

                    string table = _dataset.TableOf(rowIndex);

                    long balance;
                    using (DbCommand read = conn.ReadCommand(
                        $"SELECT balance, version FROM {table} WHERE id = @id"))
                    {
                        read.Transaction = tx;
                        read.Bind("@id", ColumnType.Id, id);
                        using DbDataReader reader = await run.ReaderAsync(read, ct).ConfigureAwait(false);
                        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                            throw new InvalidOperationException("write target row missing: " + id);
                        balance = reader.GetInt64(0);
                    }
                    readMs += Elapsed(ref ts);

                    long newBalance = balance + BoundedDelta(rowIndex);
                    using (DbCommand update = conn.WriteCommand(
                        $"UPDATE {table} SET balance = @b, version = version + 1 WHERE id = @id"))
                    {
                        update.Transaction = tx;
                        update.Bind("@b", ColumnType.Integer64, newBalance);
                        update.Bind("@id", ColumnType.Id, id);
                        await run.NonQueryAsync(update, ct).ConfigureAwait(false);
                    }
                    updateMs += Elapsed(ref ts);
                }

                commitSubmitted = true;
                await tx.CommitAsync(ct).ConfigureAwait(false);
                commitMs = Elapsed(ref ts);
                System.Threading.Interlocked.Add(ref _committedRows, count);
                return new OperationResult(
                    OperationKind.Write, OperationStatus.Ok, null, beginMs, readMs, updateMs, commitMs,
                    Exchanges: run.BeginExchanges + 1 + 2 * count);
            }
            catch (Exception ex)
            {
                return await FailedAsync(tx, ex, commitSubmitted, ct).ConfigureAwait(false);
            }
        }
    }

    /// <summary>The same transaction as two pipelined exchanges: BEGIN with every read, then every update with the commit.</summary>
    private async Task<OperationResult> ExecutePipelinedAsync(CamusConnection conn, long[] rowIndexes, CancellationToken ct)
    {
        long ts = Stopwatch.GetTimestamp();

        // No BEGIN is sent here: the options defer it into the first pipeline send.
        CamusTransaction tx = await conn.BeginTransactionAsync(_options, ct).ConfigureAwait(false);
        CamusPipeline pipeline = tx.CreatePipeline();

        bool commitSubmitted = false;
        try
        {
            string[] ids = new string[rowIndexes.Length];
            string[] tables = new string[rowIndexes.Length];
            Task<CamusDataReader>[] reads = new Task<CamusDataReader>[rowIndexes.Length];
            for (int k = 0; k < rowIndexes.Length; k++)
            {
                (ids[k], _, _, _) = _dataset.RowFor(rowIndexes[k]);
                tables[k] = _dataset.TableOf(rowIndexes[k]);

                CamusCommand read = conn.CreateSelectCommand($"SELECT balance, version FROM {tables[k]} WHERE id = @id");
                read.Parameters.Add("@id", ColumnType.Id, ids[k]);
                reads[k] = pipeline.QueueReader(read);
            }

            await pipeline.SendAsync(ct).ConfigureAwait(false);
            double readMs = Elapsed(ref ts);

            for (int k = 0; k < rowIndexes.Length; k++)
            {
                long balance;
                using (CamusDataReader reader = await reads[k].ConfigureAwait(false))
                {
                    if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                        throw new InvalidOperationException("write target row missing: " + ids[k]);
                    balance = reader.GetInt64(0);
                }

                CamusCommand update = conn.CreateCamusCommand($"UPDATE {tables[k]} SET balance = @b, version = version + 1 WHERE id = @id");
                update.Parameters.Add("@b", ColumnType.Integer64, balance + BoundedDelta(rowIndexes[k]));
                update.Parameters.Add("@id", ColumnType.Id, ids[k]);
                _ = pipeline.QueueNonQuery(update);
            }

            commitSubmitted = true;
            await pipeline.CommitAsync(ct).ConfigureAwait(false);
            double commitMs = Elapsed(ref ts);
            System.Threading.Interlocked.Add(ref _committedRows, rowIndexes.Length);
            return new OperationResult(OperationKind.Write, OperationStatus.Ok, null, 0, readMs, 0, commitMs, Exchanges: pipeline.Exchanges);
        }
        catch (Exception ex)
        {
            return await FailedAsync(tx, ex, commitSubmitted, ct).ConfigureAwait(false);
        }
    }

    /// <summary>Classifies a failed transaction and rolls it back when the outcome is definite; shared by both wire shapes.</summary>
    private async Task<OperationResult> FailedAsync(DbTransaction tx, Exception ex, bool commitSubmitted, CancellationToken ct)
    {
        (OperationStatus status, string code) = ErrorClassifier.Classify(ex, commitSubmitted);
        if (status == OperationStatus.Indeterminate)
        {
            // The commit may already have durably applied; a rollback attempt would either be
            // rejected or race the in-flight commit, so the transaction is left for the server's
            // reaper/finalizer and the ambiguity is carried into reconciliation instead.
            System.Threading.Interlocked.Increment(ref _indeterminateTxns);
            return OperationResult.Failure(OperationKind.Write, status, code, ErrorClassifier.MessageOf(ex));
        }

        try
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            // A rollback failure does not change the operation's classification; the transaction
            // is abandoned and the server's reaper/finalizer resolves it.
        }
        return OperationResult.Failure(OperationKind.Write, status, code, ErrorClassifier.MessageOf(ex));
    }

    /// <summary>A deterministic, bounded balance change that keeps balances from drifting unboundedly.</summary>
    private static long BoundedDelta(long rowIndex) => (rowIndex % 200) - 100;

    private static double Elapsed(ref long ts)
    {
        long now = Stopwatch.GetTimestamp();
        double ms = Stopwatch.GetElapsedTime(ts, now).TotalMilliseconds;
        ts = now;
        return ms;
    }
}
