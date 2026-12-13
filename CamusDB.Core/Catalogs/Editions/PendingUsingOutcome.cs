/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>
/// A computation of a pending <c>USING</c> expression that failed in a write of another transaction: the column,
/// and the message of the failure.
/// </summary>
internal readonly record struct PendingUsingFailure(TableColumnSchema Column, string Message);

/// <summary>
/// Keeps an edition block that did not commit from failing the writes of other transactions.
///
/// <para><b>The problem.</b> <c>ADD COLUMN … USING</c> and <c>ALTER COLUMN … TYPE</c> in an edition block stage the
/// new column on the shared table at <c>WriteOnly</c> and fill it inside the block, so the edition can take requests
/// at the <c>COMMIT</c>. From the <c>WriteOnly</c> step every write of the table computes the expression. Without this
/// class, a value that the expression cannot compute (a division by zero, a failed cast, a NULL for a NOT NULL column)
/// failed the write of another client while the block could still roll back.</para>
///
/// <para><b>The rule.</b> While the block is open, a write of another transaction that cannot compute such a column
/// stores NULL in it and records the failure in the outcome key of the column
/// (<see cref="MetaKeys.UsingOutcomeKey"/>), in its own KV commit. The commit of the block reads the key and refuses
/// the block when it holds a failure (<see cref="SealAsync"/>). A row that the fill did not reach yet holds NULL, and
/// the fill computes it again and fails the block statement. So the failure always reaches the block, and never the
/// other client.</para>
///
/// <para><b>The seal.</b> A failure that a write records after the check of the block must not commit: its row would
/// hold NULL in a column of an active edition. The schema checks of its commit refuse such a write on every live
/// node, because the block commits in KV only after each of them stamped the table (see architecture doc §9.2).
/// The seal is a second check, in KV, that does not depend on the schema of the node of the write. The commit of the
/// block writes <c>sealed</c> to each key under its exclusive lock, in the same KV transaction as its decision key. A
/// write takes the same lock before it reads the key, and a write that finds <c>sealed</c> fails with the error of
/// the expression, as a write after the publish does, and not with a retryable conflict. Both sides lock one key, so
/// one of them always sees the other.</para>
///
/// <para><b>Which column is pending.</b> A column at <c>WriteOnly</c> with an <c>UP</c> expression
/// (<see cref="IsPending"/>). Only an edition block makes such a column, and the step to <c>Public</c> is part of the
/// change set of the block. A previous-edition view hides a committed new column by name, at <c>Public</c>, so a
/// write through it is never pending. The block itself writes no rows; the fill fails its own statement.</para>
///
/// <para><b>Cleanup.</b> A rollback of the block removes the column and then deletes its key
/// (<c>SchemaChangeCoordinator</c>). The completion and the rollback of a committed edition delete the seals of its
/// columns before they clear or drop them (<see cref="DeleteSealsAsync"/>). A key that a step could not delete names
/// a column id that is never used again; the schema load and every reader ignore it.</para>
/// </summary>
internal static class PendingUsingOutcome
{
    /// <summary>The value that the commit of the block writes.</summary>
    internal static readonly byte[] Sealed = "sealed"u8.ToArray();

    private const string FailedPrefix = "failed:";

    /// <summary>
    /// Attempts at the exclusive lock of a key. The commit of a block holds the lock from its prepare until its KV
    /// commit; about five seconds of backoff covers that wait in most cases, and a write that runs out of attempts
    /// gets the retryable <see cref="CamusDBErrorCodes.TransactionMustRetry"/>.
    /// </summary>
    private const int LockAttempts = 32;

    /// <summary>
    /// True for a column of an edition block that did not commit yet: <c>WriteOnly</c>, with an <c>UP</c> expression.
    /// </summary>
    internal static bool IsPending(TableColumnSchema column) =>
        column.State == SchemaElementState.WriteOnly && column.UsingExpression is { Direction: ColumnUsingDirection.Up };

    /// <summary>
    /// Records each failure of <paramref name="failures"/> in the outcome key of its column, in
    /// <paramref name="tx"/>, before the write stores its rows. One key for each column: a key that holds a failure
    /// already ends the block, so it is left as it is. A key that holds <c>sealed</c> means that the block committed,
    /// and the write fails with the error of its expression. The keys are locked in the order of the column ids, so two
    /// writes that fail on the same columns do not wait for each other in a cycle.
    /// </summary>
    internal static async Task RecordFailuresAsync(
        DatabaseDescriptor database, TableDescriptor table, KvTransaction tx, IReadOnlyList<PendingUsingFailure> failures)
    {
        // A transaction with an open private schema skips its catalog writes, and the failure would be lost. Such a
        // transaction holds the DDL lock, so no block can be open; the write fails as it did before.
        if (tx.SchemaChanges is TransactionSchemaOverlay { IsOpen: true } || table.Schema.Id is not { } tableId)
            throw Failed(failures[0]);

        await tx.EnsureSessionStartedAsync(CancellationToken.None, table.Store.PlacementGroup).ConfigureAwait(false);

        IKahuna kahuna = database.Kahuna.Kahuna;

        // The first failure of each column, in the order of the column ids.
        SortedDictionary<string, PendingUsingFailure> byColumn = new(StringComparer.Ordinal);
        foreach (PendingUsingFailure failure in failures)
            byColumn.TryAdd(failure.Column.Id, failure);

        foreach (PendingUsingFailure failure in byColumn.Values)
        {
            string key = MetaKeys.UsingOutcomeKey(database.Id, tableId, failure.Column.Id);

            await CatalogKeyLock.AcquireExclusiveAsync(kahuna, tx, key, LockAttempts, "meta").ConfigureAwait(false);

            byte[]? outcome = await ReadAsync(kahuna, tx.TransactionId, key).ConfigureAwait(false);

            if (outcome is null)
                await MetaKeyWriter.WriteMetaKey(kahuna, tx, key, Encoding.UTF8.GetBytes(FailedPrefix + failure.Message)).ConfigureAwait(false);
            else if (IsSealed(outcome))
                throw Failed(failure);
        }
    }

    /// <summary>
    /// Runs in the prepare of the commit of <paramref name="overlay"/>, in its KV transaction, with catalog writes
    /// allowed (<c>ChangeSetCommitter.PrepareAsync</c>). For each pending column that the transaction staged, it takes
    /// the exclusive lock of the outcome key with <paramref name="leaseMs"/>, refuses the commit when the key holds a
    /// failure, and writes <c>sealed</c>. The lock stays until the KV commit has an outcome, so a write that comes in
    /// that time waits, and then finds the seal or finds the key absent after an abort.
    ///
    /// <para>A failure here rolls the transaction back. So a lock that another transaction holds too long, or a key
    /// that cannot be read, is reported as <see cref="CamusDBErrorCodes.TransactionConflict"/>, which tells the client
    /// to run the block again from <c>BEGIN</c>. <see cref="CamusDBErrorCodes.TransactionMustRetry"/> would tell it to
    /// retry the same <c>COMMIT</c>.</para>
    /// </summary>
    internal static async Task SealAsync(DatabaseDescriptor database, TransactionSchemaOverlay overlay, KvTransaction tx, int leaseMs)
    {
        List<(string TableId, TableColumnSchema Column)>? pending = null;

        foreach ((string tableId, string elementName) in overlay.OwnedJobs)
        {
            if (FindColumn(database.SharedSchema, tableId, elementName) is { } column && IsPending(column))
                (pending ??= []).Add((tableId, column));
        }

        if (pending is null)
            return;

        IKahuna kahuna = database.Kahuna.Kahuna;

        foreach ((string tableId, TableColumnSchema column) in pending)
        {
            string key = MetaKeys.UsingOutcomeKey(database.Id, tableId, column.Id);
            byte[]? outcome;

            try
            {
                await CatalogKeyLock.AcquireExclusiveAsync(kahuna, tx, key, LockAttempts, "meta", leaseMs).ConfigureAwait(false);

                outcome = await ReadAsync(kahuna, tx.TransactionId, key).ConfigureAwait(false);
            }
            catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.TransactionMustRetry)
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionConflict,
                    $"Transaction {tx.UniqueId} did not commit: {ex.Message}. Nothing was committed; run the transaction again from BEGIN",
                    ex);
            }

            if (outcome is not null && !IsSealed(outcome))
                throw new CamusDBException(
                    CamusDBErrorCodes.ComputedColumnValueInvalid,
                    $"Transaction {tx.UniqueId} did not commit, because a write of another transaction failed while it was open: " +
                    $"{FailureMessage(outcome)}. That write stored NULL in the column, which the uncommitted block added; nothing " +
                    "of the block was committed. Change the expression or the rows that it cannot compute, then run the block again");

            await MetaKeyWriter.WriteMetaKey(kahuna, tx, key, Sealed, leaseMs).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Deletes the outcome key of each column with an <c>UP</c> expression, in a transaction of its own. A database has
    /// one migration at a time, so each such column belongs to the edition that completes or rolls back. The completion
    /// and the rollback call it before they clear or drop those columns, so a run that stops after this call finds the
    /// same columns again.
    ///
    /// <para>First it waits until every live node applied the schema version of this node, and until no commit that
    /// was planned at an earlier version waits on those tables (<see cref="SchemaAckScopeKind.Tables"/>, with no quorum
    /// backstop). A lifecycle step waits for this node only, and a <c>COMMIT</c> of the block can report
    /// <c>TransactionFinalizeUnresolved</c> before every node applied the publish. After the wait, a write that was
    /// planned with the pending column fails the schema pin check of its own commit, so no write can commit a failure
    /// after the seal is gone. A wait that times out fails the statement, which can run again.</para>
    /// </summary>
    internal static async Task DeleteSealsAsync(DatabaseDescriptor database)
    {
        List<string>? keys = null;
        List<string>? tableIds = null;

        foreach (TableSchema table in database.SharedSchema.Tables.Values)
        {
            if (table.Id is not { } tableId || table.Columns is null)
                continue;

            bool any = false;

            foreach (TableColumnSchema column in table.Columns)
            {
                if (column.UsingExpression is { Direction: ColumnUsingDirection.Up })
                {
                    (keys ??= []).Add(MetaKeys.UsingOutcomeKey(database.Id, tableId, column.Id));
                    any = true;
                }
            }

            if (any)
                (tableIds ??= []).Add(tableId);
        }

        if (keys is null || tableIds is null)
            return;

        long version = database.Schema.SchemaVersion;

        bool settled = await database.Kahuna.WaitForSchemaAcksAsync(
            database.Id,
            version,
            database.Kahuna.SchemaAckWaitTimeout,
            liveNodeLease: null,
            enforceFullConvergence: true,
            cancellationToken: CancellationToken.None,
            scope: SchemaAckScope.ForTables(tableIds)
        ).ConfigureAwait(false);

        if (!settled)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Timed out waiting for every live node to apply schema version {version} of database '{database.Name}' " +
                "before the outcome keys of the USING expressions of the edition could be deleted; run the statement again");

        await DeleteKeysAsync(database, keys).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes the outcome key of one column, in a transaction of its own. The removal of a pending column calls it
    /// after the column left the schema. Never throws: a key that stays names a column id that is never used again.
    /// </summary>
    internal static async Task DeleteAfterRemovalAsync(DatabaseDescriptor database, string tableId, string columnId, ILogger? logger)
    {
        try
        {
            await DeleteKeysAsync(database, [MetaKeys.UsingOutcomeKey(database.Id, tableId, columnId)]).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex,
                "Could not delete the USING outcome key of the removed column {ColumnId} of table {TableId} in database {Database}",
                columnId, tableId, database.Name);
        }
    }

    private static Task DeleteKeysAsync(DatabaseDescriptor database, List<string> keys) =>
        SerializableRetryHelper.ExecuteAutocommitAsync(_ => DeleteKeysOnceAsync(database, keys));

    private static async Task DeleteKeysOnceAsync(DatabaseDescriptor database, List<string> keys)
    {
        IKahuna kahuna = database.Kahuna.Kahuna;

        KvTransaction tx = await database.Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite
        ).ConfigureAwait(false);

        try
        {
            foreach (string key in keys)
                await MetaKeyWriter.DeleteMetaKey(kahuna, tx, key).ConfigureAwait(false);

            await database.Transactions.CommitAsync(tx).ConfigureAwait(false);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
        }
    }

    private static TableColumnSchema? FindColumn(Schema schema, string tableId, string columnName)
    {
        foreach (TableSchema table in schema.Tables.Values)
        {
            if (!string.Equals(table.Id, tableId, StringComparison.Ordinal) || table.Columns is null)
                continue;

            foreach (TableColumnSchema column in table.Columns)
            {
                if (string.Equals(column.Name, columnName, StringComparison.OrdinalIgnoreCase))
                    return column;
            }

            return null;
        }

        return null;
    }

    private static async Task<byte[]?> ReadAsync(IKahuna kahuna, HLCTimestamp transactionId, string key)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await KahunaRetryPolicy.RetryOnMustRetry(
            () => kahuna.LocateAndTryGetValue(
                transactionId, key, -1, HLCTimestamp.Zero,
                KeyValueDurability.Persistent, CancellationToken.None).AsTask(),
            CancellationToken.None).ConfigureAwait(false);

        if (type == KeyValueResponseType.Get)
            return entry?.Value;

        if (type == KeyValueResponseType.DoesNotExist)
            return null;

        throw new CamusDBException(
            CamusDBErrorCodes.TransactionMustRetry,
            $"The USING outcome key '{key}' could not be read ({type}); retry");
    }

    private static bool IsSealed(byte[] outcome) => outcome.AsSpan().SequenceEqual(Sealed);

    private static string FailureMessage(byte[] outcome)
    {
        string text = Encoding.UTF8.GetString(outcome);
        return text.StartsWith(FailedPrefix, StringComparison.Ordinal) ? text[FailedPrefix.Length..] : text;
    }

    private static CamusDBException Failed(PendingUsingFailure failure) =>
        new(CamusDBErrorCodes.ComputedColumnValueInvalid, failure.Message);
}
