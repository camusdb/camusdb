
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.Catalogs.Transactional;

/// <summary>
/// The wait of a statement for the change set of a committing transaction that changes a table the statement
/// uses. Between the transaction's KV commit and the publish, the rows of the transaction are committed and
/// the shared schema does not describe them yet, so a statement that opens one of its tables waits for the
/// publish or the abort (<see cref="PendingSchemaChangeSet.AffectedTableIds"/>). The wait is normally one KV
/// commit and one schema-log round trip. After a crash of the committing node it lasts until the resolver
/// ends the change set, and it gives up with the retryable <see cref="CamusDBErrorCodes.TransactionMustRetry"/>
/// a little after the resolver delay.
///
/// <para><b>Never with the DDL gate held.</b> The publish and the abort of a change set take the DDL gate
/// semaphore of the node that decides and of the schema leader, which proposes every entry, a forwarded one
/// included (<see cref="ChangeSetCommitter.DecideAsync"/>, <c>CatalogsManager.PublishForwardedSchemaDeltaAsync</c>).
/// The resolver decides on the schema leader, under the same semaphore. A flow that waited for a change set
/// while it held the semaphore would stop the publish it waits for, and the resolver behind it, until its
/// own deadline. So a DDL statement that names a table waits before it takes the semaphore
/// (<see cref="SchemaDdlGate.EnterAsync(IReadOnlyList{string}, Microsoft.Extensions.Logging.ILogger?)"/>), and a
/// flow that meets a pending change set while it holds the semaphore is refused at once with
/// <see cref="Refusal"/>. On the schema leader no change set can be announced while a flow holds the
/// semaphore, so after the wait at the gate that refusal is rare.</para>
/// </summary>
internal static class PendingChangeSetWait
{
    /// <summary>How long a wait lasts beyond the resolver delay (<see cref="CamusDBOptions.TransactionalDdlResolveAfterMs"/>).</summary>
    private const int ResolverMarginMs = 15_000;

    /// <summary>
    /// The pending change set that changes one of <paramref name="tableNames"/>, and the name it changes, or
    /// null. Read as the current flow sees the schema: inside a transaction with a private schema there is
    /// none, as in <c>TableOpener</c>. A name that is not a table, such as the new name of a rename, is
    /// skipped.
    /// </summary>
    internal static (PendingSchemaChangeSet Pending, string TableName)? FindAffecting(DatabaseDescriptor database, IReadOnlyList<string> tableNames)
    {
        Schema schema = database.Schema;

        if (schema.PendingChangeSet is not { } pending)
            return null;

        foreach (string tableName in tableNames)
        {
            if (schema.Tables.TryGetValue(tableName, out TableSchema? table) && pending.Affects(table.Id))
                return (pending, tableName);
        }

        return null;
    }

    /// <summary>
    /// Waits until <paramref name="pending"/> is no longer pending: published or aborted. The caller must not
    /// hold the DDL gate semaphore; see the class summary. Throws <see cref="Refusal"/> once the resolver
    /// had its time and a margin.
    /// </summary>
    internal static async Task WaitForEndAsync(DatabaseDescriptor database, PendingSchemaChangeSet pending, string tableName)
    {
        long deadline = Environment.TickCount64 + database.Options.TransactionalDdlResolveAfterMs + ResolverMarginMs;
        int delayMs = 2;

        while (database.SharedSchema.PendingChangeSet is { } current
               && string.Equals(current.ChangeSetId, pending.ChangeSetId, StringComparison.Ordinal))
        {
            if (Environment.TickCount64 >= deadline)
                throw Refusal(database, pending, tableName);

            await Task.Delay(delayMs).ConfigureAwait(false);
            delayMs = Math.Min(delayMs * 2, 100);
        }
    }

    /// <summary>
    /// The retryable refusal of a statement that meets <paramref name="pending"/> on <paramref name="tableName"/>
    /// and does not wait for it any longer. The statement has changed nothing when it gets this.
    /// </summary>
    internal static CamusDBException Refusal(DatabaseDescriptor database, PendingSchemaChangeSet pending, string tableName) =>
        new(
            CamusDBErrorCodes.TransactionMustRetry,
            $"Table '{tableName}' of database '{database.Name}' is part of the schema changes of a committing " +
            $"transaction (change set {pending.ChangeSetId}) that are not published yet; retry the statement");
}
