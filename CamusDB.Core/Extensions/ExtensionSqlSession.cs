/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Auth;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;
using CamusDB.Extensions;

namespace CamusDB.Core.Extensions;

/// <summary>
/// The SQL session a trigger or a procedure receives: it runs SELECT, INSERT, UPDATE and DELETE inside
/// the transaction of the statement that called the extension. It runs them as the principal it is given:
/// the user who ran that statement for an extension from a file, and the owner for an inline body.
///
/// <para><b>Same entry points as a client.</b> A nested statement goes through
/// <see cref="CommandExecutor.ExecuteNonSQLQuery"/> or <see cref="CommandExecutor.ExecuteSQLQuery"/>
/// with a ticket that carries the caller's <see cref="KvTransaction"/> and principal. It therefore
/// meets the same validation, privilege checks, write pins, constraint checks and
/// triggers as any statement, and its writes are tracked mutations of the caller's transaction:
/// they commit or roll back with it and count against its mutation limit. The authorization scope a
/// nested statement sets is undone when it returns, because it is set inside an awaited method.</para>
///
/// <para><b>Refused statements.</b> DDL and transaction control are refused before they run
/// (<see cref="CamusDBErrorCodes.ExtensionStatementRefused"/>): DDL inside a write has no
/// schema-fence design, and a nested COMMIT would end the caller's transaction under it.</para>
///
/// <para><b>A failure ends the calling statement.</b> There are no savepoints, and a failed statement
/// can leave part of its writes staged (a foreign-key check runs after the row writes). So when a call of
/// this session fails, the session marks the transaction rollback-only and records the failure. That
/// includes a text that does not parse and a statement the session refuses. Neither ran, but the writes
/// that the extension made before it belong to work that did not complete. The caller of the extension
/// (<see cref="StatementTriggers"/>, <see cref="ProcedureRunner"/>) checks <see cref="Failure"/> after the
/// extension returns: an extension that caught the error and returned normally still fails its statement
/// with <see cref="CamusDBErrorCodes.ExtensionCaughtSqlError"/>, and a commit of the marked transaction is
/// refused.</para>
///
/// <para><b>The caller waits for every statement.</b> A trigger or a procedure can start a statement and return
/// without awaiting its task. That statement still runs in the transaction, and its failure is recorded only
/// when it ends. The session therefore counts the statements that run, and the caller awaits
/// <see cref="WaitForStatementsAsync"/> after the extension returns or throws, before it reads
/// <see cref="Failure"/>. A statement that fails after the extension returned then still fails the calling
/// statement, and no statement of the session writes after the caller decided the outcome.</para>
///
/// <para><b>A query result is bounded.</b> <see cref="QueryAsync"/> returns all rows in memory, so it stops
/// at the limits of a buffered response (<see cref="BufferedResultCap"/>). The budget of an inline body does
/// not count this memory, because it stands still while a statement runs.</para>
///
/// <para><b>The edition of the transaction.</b> During a schema migration the transaction of the calling statement is
/// bound to an edition (<see cref="KvTransaction.EditionBinding"/>), and a later statement for another edition is
/// refused. A statement of this session therefore names the edition of that binding
/// (<see cref="StatementDatabaseName"/>), so it resolves tables and columns as the calling statement does, and a
/// statement of the previous edition does not see a table that only the new edition has. A transaction with no
/// binding, or one bound with no edition named, runs the statement with the plain database name. The statement
/// counts in the use of that edition (<c>SHOW EDITIONS</c>), as the statement that called the extension does.</para>
///
/// <para><b>Schema fence.</b> The outer statement retries <see cref="CamusDBErrorCodes.SchemaCatchingUp"/>
/// in the same transaction, which is safe only because the fence fires before the outer statement's
/// first write. A nested statement opens its tables after the outer one wrote, so its fence error is
/// turned into <see cref="CamusDBErrorCodes.TransactionMustRetry"/>: the caller retries from a new
/// transaction instead of repeating writes in this one.</para>
///
/// <para><b>A refusing session.</b> A session made with a refusal text runs no statement: each call
/// throws that text with the code it was made with. It is the session of an inline trigger or procedure
/// whose SQL has no rights to run with (see <see cref="StatementTriggers.StatementSessions"/> and
/// <see cref="ProcedureRunner"/>). The refusal is recorded as a
/// <see cref="Failure"/>, so a body that catches it and returns still fails its statement: an audit
/// trigger cannot skip its write and let the statement commit.</para>
///
/// <para><b>An owner without the rights.</b> The user who reads the error of an owner's session
/// (<see cref="ForOwner"/>) is the one whose statement failed, and not the owner. A refusal for a missing
/// privilege therefore becomes an <see cref="CamusDBErrorCodes.InsufficientPrivilege"/> error that names the
/// trigger or the procedure, and its owner. The same applies when the database is hidden from the owner, as in
/// a new branch, where nobody has a grant. The owner's own answer is
/// <see cref="CamusDBErrorCodes.DatabaseDoesntExist"/>, which is false for a user whose statement runs in that
/// database. The error reveals no hidden database: it names only the one that the calling statement opened.</para>
/// </summary>
internal sealed class ExtensionSqlSession : ISqlSession
{
    private readonly CommandExecutor executor;

    private readonly string databaseName;

    private readonly KvTransaction transaction;

    private readonly Principal? principal;

    /// <summary>Whose rights this session uses, for its errors; null when it uses those of the calling statement.</summary>
    private readonly OwnerLabel? owner;

    private readonly string? refusal;

    private readonly string refusalCode = CamusDBErrorCodes.InsufficientPrivilege;

    private long affectedRows;

    private string? failure;

    /// <summary>Guards <see cref="running"/> and <see cref="idle"/>.</summary>
    private readonly Lock statementsLock = new();

    /// <summary>The statements of this session that started and have not ended.</summary>
    private int running;

    /// <summary>Completed when <see cref="running"/> drops to zero; null while nobody waits.</summary>
    private TaskCompletionSource? idle;

    /// <summary>The first error a statement of this session raised, or null. See the class summary.</summary>
    public string? Failure => Volatile.Read(ref failure);

    /// <summary>The rows the session's INSERT, UPDATE and DELETE statements changed, in total: what
    /// <c>CALL</c> reports as its own affected-row count.</summary>
    public long AffectedRows => Interlocked.Read(ref affectedRows);

    public ExtensionSqlSession(CommandExecutor executor, string databaseName, KvTransaction transaction, Principal? principal)
    {
        this.executor = executor;
        this.databaseName = databaseName;
        this.transaction = transaction;
        this.principal = principal;
    }

    private ExtensionSqlSession(CommandExecutor executor, string databaseName, KvTransaction transaction, string refusalCode, string refusal)
        : this(executor, databaseName, transaction, principal: null)
    {
        this.refusalCode = refusalCode;
        this.refusal = refusal;
    }

    private ExtensionSqlSession(CommandExecutor executor, KvTransaction transaction, Principal principal, OwnerLabel owner)
        : this(executor, owner.Database.Name, transaction, principal)
    {
        this.owner = owner;
    }

    /// <summary>
    /// A session that runs its SQL with the rights of <paramref name="principal"/>, the owner of an inline trigger
    /// or procedure, whoever the calling statement runs as. Its refusals name the owner; see the class summary.
    /// </summary>
    /// <param name="subject">What the owner owns, as it starts an error: <c>Trigger 'a' on table 't'</c>.</param>
    /// <param name="otherOwner">How to run the SQL as another user, as it ends an error after "or".</param>
    public static ExtensionSqlSession ForOwner(
        CommandExecutor executor, DatabaseDescriptor database, KvTransaction transaction, Principal principal, string subject, string otherOwner) =>
        new(executor, transaction, principal, new OwnerLabel(database, subject, otherOwner));

    /// <summary>
    /// A session that runs no statement: each call throws <paramref name="refusal"/> with
    /// <paramref name="refusalCode"/>. See the class summary.
    /// </summary>
    public static ExtensionSqlSession Refusing(
        CommandExecutor executor, string databaseName, KvTransaction transaction, string refusalCode, string refusal) =>
        new(executor, databaseName, transaction, refusalCode, refusal);

    public async Task<long> ExecuteAsync(string sql, IReadOnlyDictionary<string, object?>? parameters = null)
    {
        // Counted before the first await, so the statement is running by the time the call returns its task.
        StatementStarted();

        try
        {
            RefuseWithoutRights();

            try
            {
                if (Classify(sql) is not (NodeType.Insert or NodeType.InsertSelect or NodeType.Update or NodeType.Delete))
                    throw Refused(sql, "ExecuteAsync runs INSERT, UPDATE or DELETE");

                ExecuteNonSQLResult result = await executor.ExecuteNonSQLQuery(
                    new ExecuteSQLTicket(transaction, StatementDatabaseName(), sql, ToParameters(parameters), principal)).ConfigureAwait(false);

                Interlocked.Add(ref affectedRows, result.ModifiedRows);
                return result.ModifiedRows;
            }
            catch (Exception ex)
            {
                throw Fail(sql, ex);
            }
        }
        finally
        {
            // After Fail: a caller that the end of this statement releases reads its failure.
            StatementEnded();
        }
    }

    public async Task<IReadOnlyList<IRow>> QueryAsync(string sql, IReadOnlyDictionary<string, object?>? parameters = null)
    {
        StatementStarted();

        try
        {
            RefuseWithoutRights();

            try
            {
                if (Classify(sql) != NodeType.Select)
                    throw Refused(sql, "QueryAsync runs SELECT");

                (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                    new ExecuteSQLTicket(transaction, StatementDatabaseName(), sql, ToParameters(parameters), principal)).ConfigureAwait(false);

                BufferedResultCap cap = new(executor.Options, "the result of one query of a C# extension", "Read fewer rows: add a WHERE clause or LIMIT.");
                List<IRow> rows = [];

                // Copied: a cursor row may be backed by a buffer the next row reuses, and the contract
                // promises rows that outlive the call.
                await foreach (QueryResultRow row in cursor.ConfigureAwait(false))
                {
                    cap.Admit(row);
                    rows.Add(new TriggerRow(new Dictionary<string, ColumnValue>(row.Row, StringComparer.OrdinalIgnoreCase)));
                }

                return rows;
            }
            catch (Exception ex)
            {
                throw Fail(sql, ex);
            }
        }
        finally
        {
            StatementEnded();
        }
    }

    /// <summary>
    /// Completes when no statement of this session runs: at once when none does. The caller of the extension
    /// awaits it after the extension returned or threw, so a statement whose task the extension dropped
    /// ends before the caller reads <see cref="Failure"/> and decides the outcome of its statement. It never
    /// throws: the failure of a statement is recorded in <see cref="Failure"/>. See the class summary.
    /// </summary>
    public Task WaitForStatementsAsync()
    {
        lock (statementsLock)
        {
            if (running == 0)
                return Task.CompletedTask;

            return (idle ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
        }
    }

    private void StatementStarted()
    {
        lock (statementsLock)
            running++;
    }

    private void StatementEnded()
    {
        TaskCompletionSource? waiter = null;

        lock (statementsLock)
        {
            if (--running == 0)
            {
                waiter = idle;
                idle = null;
            }
        }

        waiter?.TrySetResult();
    }

    /// <summary>Throws the refusal of a refusing session, and records it as the session's failure.</summary>
    private void RefuseWithoutRights()
    {
        if (refusal is null)
            return;

        Interlocked.CompareExchange(ref failure, refusal, null);
        throw new CamusDBException(refusalCode, refusal);
    }

    /// <summary>
    /// The database name of a statement of this session: <c>database@edition</c> when the transaction is bound to an
    /// edition that its request named, else the plain name. Read at each statement, because the calling statement
    /// binds the transaction when it opens the database, which can be after this session was made. See the class
    /// summary.
    /// </summary>
    private string StatementDatabaseName() =>
        transaction.EditionBinding is { Requested: { } edition }
            ? string.Concat(databaseName, CamusDB.Core.Catalogs.Editions.EditionScope.Separator.ToString(), edition)
            : databaseName;

    private NodeType Classify(string sql)
    {
        if (string.IsNullOrWhiteSpace(sql))
            throw Refused(sql, "the statement is empty");

        return executor.ParseSql(sql).nodeType;
    }

    /// <summary>Converts the contract's parameter dictionary: <c>name</c> or <c>@name</c> becomes the
    /// <c>@name</c> key the evaluator looks up.</summary>
    private static Dictionary<string, ColumnValue>? ToParameters(IReadOnlyDictionary<string, object?>? parameters)
    {
        if (parameters is null || parameters.Count == 0)
            return null;

        Dictionary<string, ColumnValue> converted = new(parameters.Count);

        foreach (KeyValuePair<string, object?> entry in parameters)
        {
            string key = entry.Key.StartsWith('@') ? entry.Key : "@" + entry.Key;
            converted[key] = ExtensionValueMapping.FromObject(entry.Value);
        }

        return converted;
    }

    /// <summary>
    /// Records a failure of a statement this session was given and marks the transaction rollback-only, then
    /// returns the exception to throw: the original one, except a schema fence error, which becomes
    /// <see cref="CamusDBErrorCodes.TransactionMustRetry"/>, and a refusal for the rights of the owner, which
    /// becomes an error that names the owner (see the class summary).
    /// </summary>
    private Exception Fail(string sql, Exception ex)
    {
        // First, so that the recorded reasons name the owner too: a body that catches the error ends with them.
        ex = OwnerRefusal(ex) ?? ex;

        string reason = $"a statement run by a C# extension failed ({ex.Message}): {sql}";
        Interlocked.CompareExchange(ref failure, reason, null);
        transaction.MarkRollbackOnly(reason);

        return ex is CamusDBException { Code: CamusDBErrorCodes.SchemaCatchingUp } fence ? MustRetry(fence) : ex;
    }

    /// <summary>
    /// The error that names the owner when <paramref name="ex"/> refused a statement of an owner's session for the
    /// owner's rights, else null.
    /// </summary>
    /// <remarks>
    /// <see cref="CamusDBErrorCodes.DatabaseDoesntExist"/> is also the answer for a database that was dropped or
    /// renamed while the statement ran. It is a matter of rights only when the rule that hides the database from a
    /// user hides this one from the owner.
    /// </remarks>
    private CamusDBException? OwnerRefusal(Exception ex)
    {
        if (owner is null || principal is null || ex is not CamusDBException { NamesOwner: false } refused)
            return null;

        string? reason = refused.Code switch
        {
            // The text of the refusal stays: the privilege can be missing for the owner of a view that the SQL reads.
            CamusDBErrorCodes.InsufficientPrivilege => $", and that SQL was refused: {refused.Message.TrimEnd('.')}",

            CamusDBErrorCodes.DatabaseDoesntExist when DatabaseVisibility.IsHiddenFrom(principal, owner.Database.Id)
                || DatabaseVisibility.IsSeenOnlyThroughDroppedRoutines(principal, owner.Database) =>
                $", who has no privilege on database '{databaseName}'",

            _ => null,
        };

        return reason is null
            ? null
            : new CamusDBException(
                CamusDBErrorCodes.InsufficientPrivilege,
                $"{owner.Subject} runs its SQL as its owner '{principal.UserName}'{reason}. Grant the missing privilege, or {owner.OtherOwner}",
                refused) { NamesOwner = true };
    }

    /// <summary>What the errors of an owner's session say besides the owner's name; see <see cref="ForOwner"/>.</summary>
    private sealed record OwnerLabel(DatabaseDescriptor Database, string Subject, string OtherOwner);

    private static CamusDBException Refused(string sql, string rule) =>
        new(CamusDBErrorCodes.ExtensionStatementRefused, $"An extension's SQL session refused the statement ({rule}): {sql}");

    private static CamusDBException MustRetry(CamusDBException fence) =>
        new(CamusDBErrorCodes.TransactionMustRetry,
            "A statement run by an extension met a schema change in progress after the outer statement wrote; retry the transaction",
            fence);
}
