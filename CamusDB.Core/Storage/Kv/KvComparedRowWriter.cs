/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using Kahuna.Shared.KeyValue;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// Updates one row of an optimistic transaction so that the statement can read the row again after it
/// waited for another transaction.
///
/// <para><b>The problem.</b> A read of an optimistic transaction is registered: Kahuna holds the
/// transaction to the revision of its first read of a key. An UPDATE that reads its row that way and then
/// waits for another writer keeps the row from before the wait. When the other writer commits, Kahuna
/// refuses the UPDATE, and the client must start again with a new, younger transaction. With several writers
/// of one row, each round lets one through and restarts the others.</para>
///
/// <para><b>The method.</b> The row is read with no registration
/// (<see cref="KvBranchReader.ProbeCommittedWithRevision"/>), the caller computes the new row from it, and
/// the batched set carries the revision of that read (<see cref="RowCompare"/>). When another transaction
/// committed the row in between, Kahuna stages nothing and answers that the row changed. The transaction
/// then holds nothing from the attempt, so the row is read and computed again in the same transaction.</para>
///
/// <para><b>The age.</b> At Serializable a write gives way to an older transaction that read the row, and
/// takes the row from a younger reader, whose commit then fails. A statement that repeats got older while it
/// waited, so it would make most readers of a hot row fail. Before each repeat it takes a new age
/// (<see cref="KvTransaction.TryRenewAgeAsync"/>), as a client that starts the transaction again does. A
/// transaction that already holds a lock or a write keeps its age: other transactions wait on it.</para>
///
/// <para><b>Safety.</b> A lost update is not possible. Kahuna compares the revision and stages the write in one
/// step on the key's leader, and the commit goes through only when the leader held that write without a break
/// from then on. The staged revision is also one above the compared one, so the commit of any other write of
/// the row collides with it.</para>
///
/// <para><b>Which rows.</b> The transaction must have no earlier view of the row, because an earlier read must
/// stay the one its result was computed from. <see cref="Applies"/> tests what the transaction records about
/// the row. A pin that it does not record, such as one of a scan, makes Kahuna abort the write, as it does
/// for a registered read. A row that the caller does not write needs a registered read too: no write proves
/// it, and the transaction decided on its value. Both cases answer null, and the caller takes the registered
/// path.</para>
///
/// <para><b>The end of the wait.</b> Each attempt waits at most one lock-wait deadline
/// (<see cref="CamusDBOptions.LockWaitDeadlineMs"/>), and the statement ends after
/// <see cref="MaxLockWaits"/> of them. A transaction that holds a lock or a write gets one deadline for all
/// attempts, because another transaction can be waiting for it. Past the limit the statement fails with
/// <see cref="CamusDBErrorCodes.TransactionMustRetry"/>. An attempt that finds the revision that was already
/// refused waits before it goes on. That can happen when the answer to an earlier set was lost after Kahuna
/// staged it: the committed row did not change, and the transaction's own staged row refuses the
/// compare.</para>
/// </summary>
internal sealed class KvComparedRowWriter
{
    /// <summary>
    /// How many lock-wait deadlines the attempts of one statement can use when its transaction holds nothing.
    /// On a hot row an attempt often loses the row to another writer after a full wait for the readers, so
    /// one deadline for all attempts would send most of these statements back to the client. An autocommit
    /// statement that is retried on the server has the same bound.
    /// </summary>
    private const int MaxLockWaits = 5;

    private readonly KvKeyBuilder keys;
    private readonly KvRangeLockManager locks;
    private readonly KvBranchReader branch;
    private readonly KvBatchWriter batch;
    private readonly KahunaRetryPolicy retry;

    private long readCalls;

    /// <summary>
    /// How many times this writer read a row. Each read is one Kahuna round trip. It is for tests that
    /// check how many reads a statement costs, beside <see cref="KvRowAccessor.BatchReadCalls"/>.
    /// </summary>
    internal long ReadCalls => Interlocked.Read(ref readCalls);

    internal KvComparedRowWriter(KvKeyBuilder keys, KvRangeLockManager locks, KvBranchReader branch, KvBatchWriter batch, KahunaRetryPolicy retry)
    {
        this.keys = keys;
        this.locks = locks;
        this.branch = branch;
        this.batch = batch;
        this.retry = retry;
    }

    /// <summary>
    /// True when <paramref name="tx"/> may write the row under a compare. The transaction must be the
    /// optimistic read-write kind that takes no lock for a row it reads, and it must hold no earlier read
    /// or write of the row. Read after the session started (<see cref="KvTransaction.FoldReads"/>).
    ///
    /// <para>At Serializable the transaction must also have registered no read of another row
    /// (<see cref="KvTransaction.HasRegisteredReads"/>). Kahuna holds the registered reads of such a
    /// transaction to one point in time, and an unregistered read is outside that rule. The UPDATE could
    /// return a row that was committed together with a change of a row the transaction read before, or fail
    /// a CHECK constraint on it, and only the commit would refuse the transaction. A row read after the UPDATE is
    /// safe: the write intent holds the updated row from the compare on.</para>
    ///
    /// <para>A transaction with an exclusive lock in the table's row space is left out: Kahuna answers an
    /// unregistered read as the read of another transaction, and it can wait for the lock that this
    /// transaction holds. A branch is left out because its row can live at an ancestor level.</para>
    /// </summary>
    private bool Applies(KvTransaction tx, string rowKey)
    {
        if (branch.IsBranch || tx.Locking != KeyValueTransactionLocking.Optimistic || tx.RefusesWrites || !tx.FoldReads)
            return false;

        if (KvRangeLockManager.IsSerializableReadWrite(tx) && (tx.HasRegisteredReads || !locks.ValidatesPointReadsAtCommit(tx)))
            return false;

        return !tx.HasModified(rowKey) && !tx.HasRememberedPointRead(rowKey) && !tx.HoldsExclusiveLockIn(keys.RowBucketPrefix);
    }

    /// <summary>
    /// Reads the row, asks <paramref name="compute"/> for its update and writes it, again and again until the
    /// row did not change in between. Returns the update that was written, or null when nothing was written:
    /// the method does not apply, the row is gone, <paramref name="compute"/> answered null, or a retryable
    /// abort was recorded in <paramref name="aborts"/>.
    ///
    /// <para><paramref name="compute"/> runs once per attempt, and only the result of the last call is
    /// written. It must have no effect that a second call would repeat, and it must answer null for a row
    /// that the statement does not write.</para>
    /// </summary>
    internal async Task<KvTableStore.RowUpdate?> TryUpdateAsync(
        KvTransaction tx,
        ObjectIdValue rowId,
        Func<ReadOnlyMemory<byte>, Task<KvTableStore.RowUpdate?>> compute,
        RetryableAbortSink? aborts,
        CancellationToken cancellationToken)
    {
        await tx.EnsureSessionStartedAsync(cancellationToken, keys.TableKeyPrefix).ConfigureAwait(false);

        string rowKey = keys.BuildRowKey(rowId);
        if (!Applies(tx, rowKey))
            return null;

        StatementDeadline? statementDeadline = StatementDeadline.Current;
        long started = Stopwatch.GetTimestamp();
        long lastDeadline = retry.LockWaitDeadlineTicks();
        if (tx.HoldsNoLocksOrWrites)
            lastDeadline = started + MaxLockWaits * (lastDeadline - started);

        long refusedRevision = -1;
        int unchangedRounds = 0;

        while (true)
        {
            Interlocked.Increment(ref readCalls);
            (BranchKvValue stored, long revision) = await branch.ProbeCommittedWithRevision(rowKey, cancellationToken, aborts).ConfigureAwait(false);
            if (!stored.HasPayload)
                return null;

            if (await compute(stored.Payload).ConfigureAwait(false) is not { } update)
                return null;

            RowCompare compare = new(rowKey, revision, Math.Min(lastDeadline, retry.LockWaitDeadlineTicks()));
            await batch.UpdateRowsBatch(tx, [update], cancellationToken, aborts, compare).ConfigureAwait(false);

            if (!compare.RowChanged)
                return aborts is { HasAbort: true } ? null : update;

            ServerDiagnostics.RecordUpdateRowReread();

            if (Stopwatch.GetTimestamp() >= lastDeadline)
            {
                RetryableAbortSink.Raise(aborts,
                    new CamusDBException(CamusDBErrorCodes.TransactionMustRetry,
                        $"Row {rowKey} changed each time the update read it, until the limit of its lock waits — retry the operation from BeginAsync"),
                    ServerDiagnostics.Tags.AbortSite.SetMany);
                return null;
            }

            statementDeadline?.ThrowIfExpired();

            if (revision == refusedRevision)
            {
                ServerDiagnostics.AddKvRetryWait("update_row_changed");
                await Task.Delay(KahunaRetryPolicy.RetryDelayMs(unchangedRounds++), cancellationToken).ConfigureAwait(false);
            }

            refusedRevision = revision;

            if (locks.ValidatesPointReadsAtCommit(tx))
                await tx.TryRenewAgeAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
