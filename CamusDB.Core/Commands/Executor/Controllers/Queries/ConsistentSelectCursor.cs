/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Runs one SELECT so that it sees a transaction that commits schema changes with rows as a whole or
/// not at all, and is the cursor of that SELECT.
///
/// <para><b>The two windows.</b> Such a commit announces its change set in the schema log, commits in
/// KV at a timestamp <c>C</c>, and then publishes the schema. Between the announcement and the publish
/// the shared schema is the one from before the transaction. A statement reads rows at its snapshot
/// <c>T</c>, so it must bind the schema from before the transaction when <c>T &lt; C</c> and the
/// published schema when <c>T ≥ C</c>. A statement that took <c>T</c> before the KV commit, waited at a
/// table of the change set and went on read the new schema at the old <c>T</c>: a renamed table with
/// its old row, a recreated table with no rows. A statement that took <c>T</c> after the KV commit read
/// the transaction's rows through a view body from before it.</para>
///
/// <para><b>How an attempt runs.</b> In this order:</para>
/// <list type="number">
/// <item>Read <see cref="DatabaseDescriptor.ChangeSetActivity"/>.</item>
/// <item>Bring the edition of the statement up to the edition records (<see cref="SelectEditionAsync"/>).</item>
/// <item>Take the snapshot, at or above <see cref="DatabaseDescriptor.SchemaSnapshotFloor"/>: the commit
/// of the last change set this node published. A snapshot the entry point took earlier is moved up to
/// it.</item>
/// <item>Expand the views. When a pending change set changes one of them, wait for it to end and start
/// again: a view is no table, so no table open would wait for it.</item>
/// <item>Bind and plan. A table of a pending change set makes its open wait for the publish or the
/// abort, as for every statement.</item>
/// <item>Read the counter again, after the plan and after the first row, because a subquery or an
/// operator can open a table when the first row is read. When it moved, an announcement, a publish or
/// an abort was applied while the statement bound its objects. When that change set changes a relation
/// the statement reads, what the statement bound can be from both sides: the attempt is dropped and made
/// again. A change set of other relations leaves the attempt alone, so a long scan of one table
/// finishes while transactions change the schema of other tables.</item>
/// </list>
///
/// <para><b>What a dropped attempt leaves.</b> Nothing of it reaches the caller. Its statement snapshot
/// is ended, the rows of a CTE that the statement computes once are dropped, and the schema versions it
/// pinned in the transaction are removed (<see cref="KvTransaction.RemoveSchemaPinsSince"/>), so the
/// next attempt can bind a table whose layout the change set moved.</para>
///
/// <para><b>Which relations a statement reads.</b> Every name in its tree after the views are expanded,
/// and the names of the expanded views (<see cref="BoundAcrossChangeSet"/>). The comparison takes every
/// name of the tree, a column or an alias too, so it can start a statement again without need and never
/// misses a relation the tree names.</para>
///
/// <para><b>An edition block.</b> The commit of an edition block is such a change set too, and it gives the
/// shared schema the names and the columns of the new edition. A statement that selected its edition before the
/// commit read the shared schema, so an attempt after the commit must select again: it reads the previous edition
/// when the statement names it, and the previous edition first when the statement names none. The attempt and the
/// pulls of its rows run with the edition that this class selected, because the flow that pulls can hold none.</para>
///
/// <para><b>A rename outside a transaction.</b> <c>RENAME COLUMN</c> is no change set and does not move the counter. The
/// planner compares the names of the tables with the ones the statement bound and raises
/// <see cref="ColumnRenamedWhilePlanningException"/>, which also starts an attempt again while no row was returned. A
/// rename after the plan needs nothing: the plan reads the rest of its rows with the names it bound.</para>
///
/// <para><b>Why this is enough.</b> A statement that bound every object before this node applied the
/// announcement took its snapshot before the KV commit, which follows the announcement on every live
/// node, and reads the old rows through the old schema. One that starts after the publish takes its
/// snapshot above the commit and binds the published schema. Every statement between the two either
/// waits for a view or sees the counter move. This holds while the clock of this node is not ahead of
/// the clock that stamps the commit by more than the time the commit takes after the announcement; a
/// node whose clock is further ahead can take a snapshot above <c>C</c> before it applies the
/// announcement. A change set of relations the statement does not read changes nothing the statement
/// binds, and the rows its transaction wrote to the statement's tables are visible or not by the
/// snapshot alone.</para>
///
/// <para><b>Limits.</b> After the first row the statement is not checked again, so a table that an
/// operator opens only for a later row is bound as before this class. A statement that reads the latest
/// committed value has no snapshot: it binds one schema, and each of its reads sees the rows of its own
/// moment. Only views and tables are covered; a function that a change set replaces is not.</para>
///
/// <para><b>Who runs through it.</b> A SELECT whose snapshot the server picks for that statement: the
/// autocommit SELECT (<see cref="KvTransaction.SnapshotIsStatementLocal"/>), a statement of a Read
/// Committed transaction that reads at a statement timestamp, and a statement that reads the latest
/// committed value. Not a statement that must keep its snapshot: a transaction pinned to one snapshot,
/// and <c>AS OF SYSTEM TIME</c>, which reads old rows through the current schema by design. Writes and
/// schema statements do not either; the schema-version pin judges them at commit.</para>
///
/// <para><b>Cost.</b> With no change set in sight an attempt adds two reads of the counter, one
/// comparison of timestamps and a check of the edition records, the statement allocates this one object for it, and the cursor forwards
/// each row after the first with no state machine of its own. Only a statement that saw the counter
/// move walks its tree for names. One instance serves one statement and one enumeration.</para>
/// </summary>
internal sealed class ConsistentSelectCursor : IAsyncEnumerable<QueryResultRow>, IAsyncEnumerator<QueryResultRow>
{
    /// <summary>How many times one statement starts again before it reports the retryable error.</summary>
    private const int MaxRestarts = 8;

    private readonly SelectStatementExecutor executor;

    private readonly DatabaseDescriptor database;

    private readonly KvTransaction tx;

    private readonly SelectStatementExecutor.SelectAttempt attempt;

    /// <summary>True when the statement reads at the fixed snapshot of an autocommit read, which this class may move.</summary>
    private readonly bool ownsFixedSnapshot;

    /// <summary>Drops what the statement keeps across its attempts, before an attempt is made again; or null.</summary>
    private readonly Func<ValueTask>? beforeStartAgain;

    // The edition of the statement. Null while the statement reads the shared schema with no selection: work of the
    // engine, or a statement that started before the first migration of the process.
    private EditionSelection? edition;

    private long activityAtStart;

    // The group of the schema pins the current attempt takes in the transaction.
    private int pinGroup;

    private object? statementSnapshot;

    private IAsyncEnumerable<QueryResultRow>? planned;

    private IAsyncEnumerator<QueryResultRow>? rows;

    private bool firstRowRead;

    private bool enumerated;

    private int restarts;

    private CancellationToken cancellationToken;

    private ConsistentSelectCursor(
        SelectStatementExecutor executor, DatabaseDescriptor database, KvTransaction tx, SelectStatementExecutor.SelectAttempt attempt,
        bool ownsFixedSnapshot, Func<ValueTask>? beforeStartAgain)
    {
        this.executor = executor;
        this.database = database;
        this.tx = tx;
        this.attempt = attempt;
        this.ownsFixedSnapshot = ownsFixedSnapshot;
        this.beforeStartAgain = beforeStartAgain;
        edition = EditionScope.Current is { } selection && string.Equals(selection.DatabaseId, database.Id, StringComparison.Ordinal)
            ? selection
            : null;
    }

    // The views the current attempt expanded; null until it expands one.
    private List<string>? expandedViews;

    // The tree of the current attempt after its views were expanded; null until then.
    private NodeAst? expandedStatement;

    /// <summary>Records that the current attempt expanded the view <paramref name="viewName"/>.</summary>
    internal void NoteExpandedView(string viewName) => (expandedViews ??= []).Add(viewName);

    /// <summary>Records the tree of the current attempt after its views were expanded: the tree it binds.</summary>
    internal void NoteExpandedStatement(NodeAst statement) => expandedStatement = statement;

    /// <summary>
    /// True when this node applied, since the current attempt began, the announcement, the publish or the
    /// abort of a change set that changes a relation the attempt reads. The attempt then bound its
    /// objects across that change set and is made again.
    ///
    /// <para>The common answer is one read of the counter. When the counter moved, the names of the
    /// changed relations are compared with every name in the tree of the attempt and with the views it
    /// expanded. An attempt that failed before its views were expanded has no such tree; its parsed
    /// statement stands in, which names the views it reads but not the tables under them, so every
    /// change set counts for it.</para>
    /// </summary>
    private bool BoundAcrossChangeSet()
    {
        if (database.ChangeSetActivity == activityAtStart)
            return false;

        HashSet<string> changed = new(StringComparer.OrdinalIgnoreCase);

        if (expandedStatement is not { } statement || !database.TryCollectChangeSetRelationsSince(activityAtStart, changed))
            return true;

        if (changed.Count == 0)
            return false;

        if (expandedViews is { } views)
        {
            foreach (string view in views)
            {
                if (changed.Contains(view))
                    return true;
            }
        }

        return NodeAstWalk.Any(statement, node => node.yytext is { } text && changed.Contains(text));
    }

    /// <summary>
    /// True when a SELECT of <paramref name="tx"/> on <paramref name="database"/> runs through this class;
    /// see the class summary.
    /// </summary>
    /// <param name="firstStatement">True when no statement ran in <paramref name="tx"/> before this one.</param>
    /// <param name="timeTravel">True when the statement has an <c>AS OF SYSTEM TIME</c> clause.</param>
    internal static bool AppliesTo(DatabaseDescriptor database, KvTransaction? tx, bool firstStatement, bool timeTravel)
    {
        if (tx is null || timeTravel || !database.Options.TransactionalDdlEnabled)
            return false;

        // A fixed snapshot: only the one the server picked for this single statement may move.
        return tx.ReadTimestamp.IsNull() || (firstStatement && tx.SnapshotIsStatementLocal);
    }

    /// <summary>
    /// Plans the statement, starting again as the class summary describes, and returns its cursor.
    /// </summary>
    /// <param name="beforeStartAgain">
    /// Called before an attempt is made again, to drop what the statement keeps across attempts: the rows
    /// of a CTE that it computes once were read at the snapshot of the dropped attempt. Null when the
    /// statement keeps nothing.
    /// </param>
    internal static ValueTask<IAsyncEnumerable<QueryResultRow>> RunAsync(
        SelectStatementExecutor executor, DatabaseDescriptor database, KvTransaction tx, Func<ValueTask>? beforeStartAgain,
        SelectStatementExecutor.SelectAttempt attempt)
    {
        ConsistentSelectCursor cursor = new(executor, database, tx, attempt, ownsFixedSnapshot: !tx.ReadTimestamp.IsNull(), beforeStartAgain);

        // A plan that binds from the caches ends at once, and then nothing is allocated for the wait.
        ValueTask planning = cursor.PlanAsync();

        return planning.IsCompletedSuccessfully
            ? new ValueTask<IAsyncEnumerable<QueryResultRow>>(cursor)
            : AfterPlanAsync(planning, cursor);

        static async ValueTask<IAsyncEnumerable<QueryResultRow>> AfterPlanAsync(ValueTask planning, ConsistentSelectCursor cursor)
        {
            await planning.ConfigureAwait(false);
            return cursor;
        }
    }

    /// <summary>
    /// True when the statement still reads the shared schema as it selected it before a migration, and the migration
    /// is live now: the attempt could have bound the names of the new edition. The publish installs the schema before
    /// it moves the counter, so this is checked beside <see cref="BoundAcrossChangeSet"/>.
    /// </summary>
    private bool EditionIsBehind() =>
        EditionScope.AnyMigration
        && database.SharedSchema.Editions?.Migration is not null
        && (edition is null ? tx.StatementEnteredNoEdition : edition.SelectedWithNoMigration);

    /// <summary>
    /// True when the current attempt met a change that can have mixed two schemas in it. The result cache asks too,
    /// before it stores the rows of the attempt (<see cref="Cache.CachedStatementRunner.AttemptIsDropped"/>).
    /// </summary>
    internal bool MustStartAgain() => BoundAcrossChangeSet() || EditionIsBehind();

    /// <summary>
    /// Brings the edition of the statement up to the edition records before an attempt, and returns it. The caller puts
    /// it into its own flow: an attempt that the pull of the first row makes again runs in a flow that has no edition.
    /// </summary>
    private async ValueTask<EditionSelection?> SelectEditionAsync()
    {
        if (edition is not null)
            await edition.RefreshAsync(database).ConfigureAwait(false);
        else if (EditionIsBehind())
        {
            edition = await EditionSelection.SelectLateAsync(database, tx).ConfigureAwait(false);
            tx.StatementEnteredNoEdition = false;
        }

        return edition;
    }

    /// <summary>Makes attempts until one binds and plans with no change set applied meanwhile.</summary>
    private async ValueTask PlanAsync()
    {
        while (true)
        {
            activityAtStart = database.ChangeSetActivity;
            pinGroup = tx.BeginSchemaPinGroup();

            if (edition is not null || EditionScope.AnyMigration)
                EditionScope.Swap(await SelectEditionAsync().ConfigureAwait(false));

            TakeSnapshot();

            expandedViews?.Clear();
            expandedStatement = null;

            try
            {
                planned = await executor.PlanSelectAttemptAsync(database, attempt, this).ConfigureAwait(false);

                // The views are known only after the plan started to bind them, and a wait here is rare.
                if (expandedViews is { Count: > 0 } views && await WaitForChangedViewAsync(views).ConfigureAwait(false))
                {
                    await StartAgainAsync(failure: null).ConfigureAwait(false);
                    continue;
                }
            }
            catch (Exception failure) when (failure is ColumnRenamedWhilePlanningException || (failure is not OperationCanceledException && MustStartAgain()))
            {
                // The statement bound across a change set, so the failure can come from the mix: a name
                // between two renames, a column that only one side has.
                await StartAgainAsync(failure).ConfigureAwait(false);
                continue;
            }
            catch
            {
                await DropPlannedAsync().ConfigureAwait(false);
                throw;
            }

            if (MustStartAgain())
            {
                await StartAgainAsync(failure: null).ConfigureAwait(false);
                continue;
            }

            return;
        }
    }

    /// <summary>
    /// Takes the snapshot of one attempt, at or above the floor of the database, before the attempt binds
    /// anything.
    /// </summary>
    private void TakeSnapshot()
    {
        HLCTimestamp floor = database.SchemaSnapshotFloor;

        if (ownsFixedSnapshot)
        {
            if (tx.ReadTimestamp < floor)
                database.Transactions.RefreshStatementLocalSnapshot(tx, floor);

            return;
        }

        if (database.Transactions.TryMintStatementTimestamp(tx, out HLCTimestamp timestamp, floor))
            statementSnapshot = tx.BeginStatementSnapshot(timestamp);
    }

    /// <summary>
    /// When a pending change set changes one of <paramref name="views"/>, waits for the change set to end
    /// and returns true.
    /// </summary>
    private async ValueTask<bool> WaitForChangedViewAsync(List<string> views)
    {
        if (database.SharedSchema.PendingChangeSet is not { } pending || pending.AffectedViewNames.Count == 0)
            return false;

        foreach (string view in views)
        {
            if (!pending.AffectsView(view))
                continue;

            await WaitForChangeSetToEndAsync(database, pending, $"View '{view}'").ConfigureAwait(false);
            return true;
        }

        return false;
    }

    /// <summary>
    /// Drops the current attempt. Throws when the statement started again too often:
    /// <paramref name="failure"/> when the attempt failed, and the retryable error otherwise.
    /// </summary>
    private async ValueTask StartAgainAsync(Exception? failure)
    {
        if (Interlocked.Exchange(ref statementSnapshot, null) is { } token)
            tx.EndStatementSnapshot(token);

        await DropPlannedAsync().ConfigureAwait(false);

        // The next attempt can meet a table at another layout version than this one pinned.
        tx.RemoveSchemaPinsSince(pinGroup);

        if (restarts < MaxRestarts)
        {
            restarts++;

            if (beforeStartAgain is not null)
                await beforeStartAgain().ConfigureAwait(false);

            return;
        }

        if (failure is not null)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(failure);

        throw new CamusDBException(
            CamusDBErrorCodes.TransactionMustRetry,
            $"The statement met the schema changes of committing transactions in database '{database.Name}' {MaxRestarts} times " +
            "in a row; retry the statement");
    }

    public IAsyncEnumerator<QueryResultRow> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        if (enumerated)
            throw new InvalidOperationException("The cursor of a statement is read once");

        enumerated = true;
        this.cancellationToken = cancellationToken;
        return this;
    }

    public QueryResultRow Current => rows!.Current;

    public ValueTask<bool> MoveNextAsync() => firstRowRead ? rows!.MoveNextAsync() : FirstRowAsync();

    /// <summary>
    /// Reads the first row, and plans the statement again when a change set was applied since the attempt
    /// began: the row is not returned yet, so nothing of the dropped attempt reaches the caller.
    /// </summary>
    private async ValueTask<bool> FirstRowAsync()
    {
        while (true)
        {
            rows = InEdition(planned!).GetAsyncEnumerator(cancellationToken);

            bool more;

            try
            {
                more = await rows.MoveNextAsync().ConfigureAwait(false);
            }
            catch (Exception failure) when (failure is ColumnRenamedWhilePlanningException || (failure is not OperationCanceledException && MustStartAgain()))
            {
                await DropRowsAsync().ConfigureAwait(false);
                await StartAgainAsync(failure).ConfigureAwait(false);
                await PlanAsync().ConfigureAwait(false);
                continue;
            }

            if (!MustStartAgain())
            {
                firstRowRead = true;
                planned = null;
                return more;
            }

            await DropRowsAsync().ConfigureAwait(false);
            await StartAgainAsync(failure: null).ConfigureAwait(false);
            await PlanAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Binds the rows of an attempt to the edition that the attempt used, when the flow that pulls them does not hold
    /// it. The entry point binds the cursor of a statement that read the view of an edition when the statement
    /// returned; it cannot know an edition that this class selected later.
    /// </summary>
    private IAsyncEnumerable<QueryResultRow> InEdition(IAsyncEnumerable<QueryResultRow> rowsOfAttempt) =>
        edition is null || ReferenceEquals(EditionScope.Current, edition)
            ? rowsOfAttempt
            : EditionScopedCursor.Bind(rowsOfAttempt, edition);

    /// <summary>
    /// Drops the rows of an attempt that were not read yet. The rows of a cached statement hold a single flight from
    /// the moment the statement is planned, so they are closed here; other rows hold nothing before they are read.
    /// </summary>
    private async ValueTask DropPlannedAsync()
    {
        IAsyncEnumerable<QueryResultRow>? dropped = planned;
        planned = null;

        if (dropped is IAsyncDisposable unread)
            await unread.DisposeAsync().ConfigureAwait(false);
    }

    private async ValueTask DropRowsAsync()
    {
        IAsyncEnumerator<QueryResultRow>? dropped = rows;
        rows = null;

        if (dropped is not null)
            await dropped.DisposeAsync().ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        await DropRowsAsync().ConfigureAwait(false);
        await DropPlannedAsync().ConfigureAwait(false);

        // The statement snapshot of an attempt whose cursor was never read to its end.
        if (Interlocked.Exchange(ref statementSnapshot, null) is { } token)
            tx.EndStatementSnapshot(token);
    }

    /// <summary>
    /// Waits until the pending change set <paramref name="pending"/> of <paramref name="database"/> is
    /// published or aborted. The wait is normally one KV commit and one schema-log round trip; after a
    /// crash of the committing node it lasts until the resolver ends the change set. Gives up with the
    /// retryable <see cref="CamusDBErrorCodes.TransactionMustRetry"/> a little after the resolver delay.
    /// </summary>
    private static async Task WaitForChangeSetToEndAsync(DatabaseDescriptor database, PendingSchemaChangeSet pending, string what)
    {
        long deadline = Environment.TickCount64 + database.Options.TransactionalDdlResolveAfterMs + 15_000;
        int delayMs = 2;

        while (database.SharedSchema.PendingChangeSet is { } current
               && string.Equals(current.ChangeSetId, pending.ChangeSetId, StringComparison.Ordinal))
        {
            if (Environment.TickCount64 >= deadline)
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionMustRetry,
                    $"{what} of database '{database.Name}' is part of the schema changes of a committing " +
                    $"transaction (change set {pending.ChangeSetId}) that are not published yet; retry the statement");

            await Task.Delay(delayMs).ConfigureAwait(false);
            delayMs = Math.Min(delayMs * 2, 100);
        }
    }
}
