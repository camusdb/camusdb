/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>How a statement sees the catalog of its database.</summary>
internal enum EditionBindingKind
{
    /// <summary>The shared schema: the current edition, or the new edition of a live migration.</summary>
    Shared = 0,

    /// <summary>The previous edition of a live migration, and nothing of the new one.</summary>
    Previous = 1,

    /// <summary>A request with no edition during a live migration: the previous edition, then the new one on a miss.</summary>
    Implicit = 2,
}

/// <summary>
/// The edition a transaction bound to at its first statement: its later statements keep the same edition
/// number, whatever the default edition becomes meanwhile. <see cref="Requested"/> is the name the request
/// gave, or null for a request with no edition.
/// </summary>
internal sealed record EditionBinding(string? Requested, long Number);

/// <summary>
/// Carries the edition of a statement from the request boundary to every catalog lookup of the statement.
/// The SQL entry points of <see cref="CommandsExecutor.CommandExecutor"/> enter an <see cref="EditionSelection"/>
/// by database name (<see cref="EnterFrame"/>). The statement's own open of the database resolves it
/// (<see cref="AttachAsync"/>); <see cref="DatabaseDescriptor.Schema"/> and the caches next to it then answer
/// from the <see cref="EditionView"/> of that edition. The scope is async-local, as
/// <see cref="Transactional.TransactionSchemaScope"/> is, so a lookup on a statement path needs no parameter.
///
/// <para><b>Resolved at the open, not at the entry point.</b> The open runs after the authorization check of
/// the statement and refuses a caller who may not see the database before it loads it. A resolution at the
/// entry point would open the database first, so a refused request would load it.</para>
///
/// <para><b>Selected again once.</b> A statement that waits for a pending change set resolves its names again after
/// the publish. When the publish started a migration, a selection made before it read the shared schema of no
/// migration, and the statement selects again (<see cref="ReselectAfterMigrationStartAsync"/>).</para>
///
/// <para><b>Refreshed after a reload.</b> A statement keeps one view until its end. When the node finds during the
/// statement that it missed schema changes and reloads the shared schema, the view is older than the reload, and the
/// names that the statement looks for can be in the reload only. The caller then refreshes the view
/// (<see cref="RefreshAsync"/>).</para>
///
/// <para><b>Who is outside the scope.</b> Schema DDL binds to the newest edition and suppresses the scope
/// (<see cref="Suppress"/>). Background work (the schema-log apply, a coordinator job, TTL expiry, a
/// materialized-view refresh, a checkpoint) does not run under a statement entry point, so it never enters
/// the scope and reads the shared schema.</para>
///
/// <para><b>Binding.</b> A transaction binds to the edition of its first statement and keeps it
/// (<see cref="EditionBinding"/>). A first statement that entered no selection binds through
/// <see cref="BindAtFirstStatement"/>, so a transaction that started before the first migration of the
/// process is bound too.</para>
///
/// <para><b>Cost.</b> Until the process sees its first migration (<see cref="NoteMigration"/>), a request enters a
/// selection only when it names an edition or can be the request that loads its database: the load installs
/// the edition records, so only the open can resolve them. No catalog lookup reads the async-local value until a
/// selection resolves to a view (<see cref="NoteView"/>). The first statement of a transaction writes one shared
/// binding object. After the first migration each request enters a selection, because only the open can tell
/// whether its database has a live migration or its transaction is bound to an edition that a completion
/// retired. A query cursor is wrapped only when its statement reads a view (<see cref="EditionScopedCursor"/>).</para>
/// </summary>
internal static class EditionScope
{
    private static readonly AsyncLocal<EditionSelection?> current = new();

    // Becomes 1 the first time a request enters a selection, and stays 1. While it is 0, no open and no cursor
    // reads the async-local value.
    private static int entered;

    // Becomes 1 the first time a selection resolves to a view, and stays 1. While it is 0, no catalog lookup
    // reads the async-local value. A request that loads its database enters a selection in every process,
    // and the selection resolves to the shared schema when the database has no live migration, so this flag
    // keeps the lookups free until a statement reads the view of an edition.
    private static int viewed;

    // Becomes 1 the first time any schema in the process holds a live migration, and stays 1.
    private static int anyMigration;

    /// <summary>The edition separator in a database name: <c>shop@v42</c>.</summary>
    internal const char Separator = '@';

    /// <summary>True once any database of the process had a live migration.</summary>
    internal static bool AnyMigration => Volatile.Read(ref anyMigration) != 0;

    /// <summary>Called when a schema installs edition records with a live migration.</summary>
    internal static void NoteMigration()
    {
        if (Volatile.Read(ref anyMigration) == 0)
            Interlocked.Exchange(ref anyMigration, 1);
    }

    /// <summary>
    /// Test-only: makes the process forget that it saw a migration, so the next request enters no selection, as it
    /// does before the first migration of a process. The next schema that installs a live migration sets it again.
    /// </summary>
    internal static void TestForgetMigrations() => Interlocked.Exchange(ref anyMigration, 0);

    /// <summary>
    /// Splits <c>database@edition</c> with the rules of <see cref="EditionNames.Split"/>: one separator, a
    /// non-empty database name, and a valid edition name of at most <paramref name="maxLength"/> characters.
    /// Returns the database name, and the edition name in <paramref name="edition"/>, or null when the name has
    /// no edition. Any other form is refused with <see cref="CamusDBErrorCodes.InvalidInput"/>, so an entry
    /// point that ignores the edition still refuses a malformed one.
    /// </summary>
    internal static string SplitDatabaseName(string name, int maxLength, out string? edition)
    {
        (string database, string? named) = EditionNames.Split(name, maxLength);
        edition = named;
        return database;
    }

    /// <summary>
    /// Enters a selection for the statement on <paramref name="databaseName"/>, for the rest of the calling
    /// async frame. It reads nothing yet: the first open of that database in the statement resolves it
    /// (<see cref="AttachAsync"/>). Until then, and when the statement reads the shared schema, lookups answer
    /// from the shared schema.
    /// </summary>
    internal static void EnterFrame(string databaseName, string? requested, KvTransaction? tx, EditionUseRegistry? use = null)
    {
        NoteEntered();
        current.Value = new EditionSelection(databaseName, requested, tx, use);
    }

    /// <summary>Called before a selection is put into a flow, so the lookups read the async-local value.</summary>
    internal static void NoteEntered()
    {
        if (Volatile.Read(ref entered) == 0)
            Interlocked.Exchange(ref entered, 1);
    }

    /// <summary>
    /// Called by the database open when it hands out <paramref name="database"/>: resolves the selection that the
    /// statement entered for that name. Selects the edition (<see cref="Select"/>, which can refuse it) and builds
    /// the view of the previous edition when the statement reads it. While the database has a live migration, the
    /// statement is counted in the <see cref="EditionUseRegistry"/> that the entry point gave. Only the first open of the statement
    /// resolves; the others find the selection resolved.
    /// </summary>
    internal static ValueTask AttachAsync(string databaseName, DatabaseDescriptor database) =>
        Volatile.Read(ref entered) != 0 && current.Value is { } selection
            ? selection.AttachAsync(databaseName, database)
            : default;

    /// <summary>
    /// Selects the edition of the current statement again after a migration of <paramref name="database"/> started
    /// while the statement waited for a pending change set (<see cref="CommandsExecutor.Controllers.TableOpener"/>).
    /// A statement that selected the shared schema before the publish named the relations of the previous edition.
    /// The published edition block gave the shared schema the new names, so the statement must now read the
    /// previous edition when it names the current edition, or the previous-first view when it names none.
    /// Returns false when the flow holds no selection of the database, as for a request that entered none before
    /// the first migration of the process: the lookups of that statement read the shared schema, and this method
    /// cannot change what they read.
    /// </summary>
    internal static ValueTask<bool> ReselectAfterMigrationStartAsync(DatabaseDescriptor database) =>
        Volatile.Read(ref entered) != 0
        && current.Value is { } selection
        && string.Equals(selection.DatabaseId, database.Id, StringComparison.Ordinal)
            ? selection.ReselectAfterMigrationStartAsync(database)
            : new ValueTask<bool>(false);

    /// <summary>
    /// Brings the catalog that the current statement reads up to the shared schema of <paramref name="database"/>.
    /// Called by a statement after something showed that its catalog can be too old: a reload of the shared schema
    /// (the node took its schema lease again), a version behind the fence, or a name that the catalog does not have.
    /// Returns true when the statement reads another catalog now, so a lookup that failed can succeed.
    ///
    /// <para>The edition of the statement does not change. When the editions of the database moved and the edition
    /// that the statement selected is no longer served, the statement is refused with the retryable
    /// <see cref="CamusDBErrorCodes.TransactionMustRetry"/>; a retry selects again and gets the answer of the new
    /// state. Returns false when the flow holds no selection of the database: it reads the shared schema.</para>
    /// </summary>
    internal static ValueTask<bool> RefreshAsync(DatabaseDescriptor database) =>
        Volatile.Read(ref entered) != 0
        && current.Value is { } selection
        && string.Equals(selection.DatabaseId, database.Id, StringComparison.Ordinal)
            ? selection.RefreshAsync(database)
            : new ValueTask<bool>(false);

    /// <summary>
    /// Refuses a statement that started before a migration of <paramref name="database"/> and opened
    /// <paramref name="table"/> after it. Such a statement read the shared schema of the current edition. The commit
    /// of the edition block gives the shared schema the names and the columns of the new edition, so the statement
    /// would read, or write, as an edition that it did not select. Called for each table that a statement binds
    /// (<c>SelectStatementExecutor.PinSchemaVersion</c>).
    ///
    /// <para>Two kinds of statement start before a migration: one that selected its edition while the database had no
    /// migration, and one that entered no selection because the process had seen none
    /// (<see cref="KvTransaction.StatementEnteredNoEdition"/>). Only a table that the migration changed is refused, and
    /// only when the statement holds the object that the migration put into the shared schema: a statement that bound
    /// the earlier object goes on, and the schema-version pin judges it at the commit. The refusal is the retryable
    /// <see cref="CamusDBErrorCodes.TransactionMustRetry"/>; a retry selects its edition from the start.</para>
    ///
    /// <para>Costs one static read until the process sees its first migration.</para>
    /// </summary>
    internal static void RequireEditionOfStatement(DatabaseDescriptor database, TableDescriptor table, KvTransaction tx)
    {
        if (!AnyMigration)
            return;

        if (!tx.StatementEnteredNoEdition
            && !(Current is { SelectedWithNoMigration: true } selection && string.Equals(selection.DatabaseId, database.Id, StringComparison.Ordinal)))
            return;

        SchemaEditions editions = database.SharedSchema.Editions ?? SchemaEditions.Baseline;

        if (editions.Migration is null)
        {
            // The migration started and completed while the statement ran.
            if (tx.EditionBinding is { } bound && bound.Number != editions.Current.Number)
                throw StartedBeforeMigration(database.Name, null);

            return;
        }

        if (!editions.Touches(table.Id) || editions.IsIntroduced(table.Id))
            return;

        if (table.Schema.Name is { } name
            && database.SharedSchema.Tables.TryGetValue(name, out TableSchema? shared)
            && ReferenceEquals(shared, table.Schema))
            throw StartedBeforeMigration(database.Name, null);
    }

    /// <summary>
    /// True when a statement of <paramref name="tx"/> failed on a name, and the catalog that it reads moved to another
    /// edition while it ran: the first migration of the process committed after the statement started, or the statement
    /// selected its edition again. The name can belong to the edition that the statement selected at its start, so the
    /// error says nothing about the request. The statement boundary turns it into a retryable one
    /// (<see cref="RetryAfterMigrationStart"/>).
    /// </summary>
    internal static bool IsMissAcrossMigrationStart(KvTransaction? tx, CamusDBException failure) =>
        tx is not null
        && AnyMigration
        && failure.Code is CamusDBErrorCodes.TableDoesntExist or CamusDBErrorCodes.ViewDoesntExist or CamusDBErrorCodes.SequenceDoesntExist
            or CamusDBErrorCodes.IndexDoesntExist or CamusDBErrorCodes.UnknownColumn or CamusDBErrorCodes.UnknownKey
        && (tx.StatementEnteredNoEdition || Current is { SelectedAgain: true });

    /// <summary>
    /// The error of a statement for which <see cref="IsMissAcrossMigrationStart"/> is true. It marks
    /// <paramref name="tx"/> rollback-only, as the statement boundary does for each failed statement.
    /// </summary>
    internal static CamusDBException RetryAfterMigrationStart(KvTransaction? tx, CamusDBException miss)
    {
        CamusDBException retry = StartedBeforeMigration(databaseName: null, miss);
        tx?.MarkRollbackOnly(retry);
        return retry;
    }

    private static CamusDBException StartedBeforeMigration(string? databaseName, CamusDBException? cause)
    {
        string message = $"A migration of {(databaseName is null ? "the database" : $"database '{databaseName}'")} started while the statement ran, " +
            "and the statement would read the new edition, which it did not select; retry the transaction from BEGIN";

        return cause is null
            ? new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, message)
            : new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, $"{message} ({cause.Message})", cause);
    }

    /// <summary>
    /// Clears the scope for the rest of the calling async frame: the flow reads the shared schema.
    /// <see cref="Transactional.TransactionSchemaScope.Suppress"/> calls it too.
    /// </summary>
    internal static void Suppress()
    {
        if (Volatile.Read(ref entered) != 0 && current.Value is not null)
            current.Value = null;
    }

    /// <summary>The selection of the current flow, to enter again in a flow that pulls a cursor later.</summary>
    internal static EditionSelection? Current => Volatile.Read(ref entered) == 0 ? null : current.Value;

    /// <summary>Enters a selection that <see cref="Current"/> returned, or clears the scope for null.</summary>
    internal static EditionSelection? Swap(EditionSelection? selection)
    {
        if (Volatile.Read(ref entered) == 0 && selection is null)
            return null;

        EditionSelection? previous = current.Value;
        if (!ReferenceEquals(previous, selection))
            current.Value = selection;
        return previous;
    }

    /// <summary>Called when a selection resolves to a view, before the view is visible to the lookups.</summary>
    internal static void NoteView()
    {
        if (Volatile.Read(ref viewed) == 0)
            Interlocked.Exchange(ref viewed, 1);
    }

    /// <summary>The view the current statement reads for <paramref name="database"/>, or null for the shared schema.</summary>
    internal static EditionView? ViewFor(DatabaseDescriptor database)
    {
        if (Volatile.Read(ref viewed) == 0)
            return null;

        return current.Value is { View: { } view } selection && string.Equals(selection.DatabaseId, database.Id, StringComparison.Ordinal)
            ? view
            : null;
    }

    /// <summary>
    /// Selects how a statement sees the catalog. <paramref name="requested"/> is the edition the request
    /// names, or null. <paramref name="tx"/> keeps the edition of its first statement: a later statement that
    /// names another edition is refused, and one that names none keeps the edition number of the first.
    /// <paramref name="editions"/> are the edition records of the shared schema that the caller read once; the
    /// view build checks that they did not change (<see cref="DatabaseDescriptor.EditionViewAsync"/>).
    /// </summary>
    internal static (EditionBindingKind Kind, long Number) Select(DatabaseDescriptor database, string? requested, KvTransaction? tx, SchemaEditions editions)
    {
        if (tx?.EditionBinding is { } bound)
            return SelectBound(database, requested, bound, tx.UniqueId, editions);

        (EditionBindingKind Kind, long Number) selected = requested is null
            ? SelectDefault(editions)
            : SelectNamed(database, editions, requested);

        if (tx is not null)
            tx.EditionBinding = requested is null && editions.Migration is null
                ? editions.NoMigrationBinding
                : new EditionBinding(requested, selected.Number);

        return selected;
    }

    /// <summary>
    /// <see cref="Select"/> for a transaction bound to <paramref name="bound"/>: reads the binding and changes
    /// nothing. The selection again after a migration started (<see cref="EditionSelection"/>) calls it with the
    /// binding that the first selection left, so it needs no reference to the transaction.
    /// </summary>
    internal static (EditionBindingKind Kind, long Number) SelectBound(
        DatabaseDescriptor database, string? requested, EditionBinding bound, string transactionId, SchemaEditions editions)
    {
        EditionRecord record = editions.Find(bound.Number) ?? throw NotSelectable(database, editions, $"number {bound.Number}", null);
        EditionBindingKind kind = KindOf(database, editions, record, implicitRequest: bound.Requested is null);

        // A statement that names the edition in another way is refused, unless it reads the same catalog
        // now: with no live migration, a request with no edition and one for the current edition agree.
        if (!string.Equals(bound.Requested, requested, StringComparison.OrdinalIgnoreCase)
            && (requested is null ? SelectDefault(editions) : SelectNamed(database, editions, requested)) != (kind, record.Number))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Transaction {transactionId} runs in edition '{bound.Requested ?? "(default)"}' since its first statement; " +
                $"a statement for edition '{requested ?? "(default)"}' needs its own transaction");

        return (kind, record.Number);
    }

    /// <summary>
    /// Binds <paramref name="tx"/> to the edition that its first statement that reads the catalog reads, when the
    /// statement entered no selection: the entry point enters one only after the process saw a migration, or for a
    /// request that names an edition. Called by the SQL statement paths before they mark the statement. A
    /// transaction that started before the first migration must keep its edition too: when that migration
    /// completes, its edition is retired and its next statement is refused, and it does not move to the new
    /// names halfway. A statement that does not read the catalog of an edition, such as <c>SHOW EDITION</c> or a
    /// <c>GRANT</c> to PUBLIC, does not bind, so a later statement binds the transaction. Costs a field read and a
    /// field write: the binding of a database with no live migration is one shared object.
    /// </summary>
    internal static void BindAtFirstStatement(DatabaseDescriptor database, KvTransaction tx)
    {
        if (tx.EditionBinding is not null)
            return;

        SchemaEditions editions = database.SharedSchema.Editions ?? SchemaEditions.Baseline;

        tx.EditionBinding = editions.Migration is null
            ? editions.NoMigrationBinding
            : new EditionBinding(null, SelectDefault(editions).Item2);
    }

    private static (EditionBindingKind, long) SelectDefault(SchemaEditions editions) => editions.Migrating switch
    {
        { State: EditionState.Active } => (EditionBindingKind.Implicit, editions.Current.Number),
        { State: EditionState.RollingBack } => (EditionBindingKind.Previous, editions.Current.Number),
        { State: EditionState.Completing } completing => (EditionBindingKind.Shared, completing.Number),
        _ => (EditionBindingKind.Shared, editions.Current.Number),
    };

    private static (EditionBindingKind, long) SelectNamed(DatabaseDescriptor database, SchemaEditions editions, string requested)
    {
        EditionRecord record = editions.Find(requested) ?? throw NotSelectable(database, editions, requested, null);
        return (KindOf(database, editions, record, implicitRequest: false), record.Number);
    }

    /// <summary>How a statement for <paramref name="record"/> sees the catalog now, or an error when the edition is closed.</summary>
    private static EditionBindingKind KindOf(DatabaseDescriptor database, SchemaEditions editions, EditionRecord record, bool implicitRequest)
    {
        EditionRecord? migrating = editions.Migrating;

        if (migrating is not null && record.Number == migrating.Number)
        {
            return migrating.State is EditionState.Active or EditionState.Completing
                ? EditionBindingKind.Shared
                : throw NotSelectable(database, editions, record.Name, record);
        }

        if (record.State != EditionState.Current)
            throw NotSelectable(database, editions, record.Name, record);

        if (migrating is null || migrating.State == EditionState.Completing)
            return EditionBindingKind.Shared;

        return implicitRequest && migrating.State == EditionState.Active ? EditionBindingKind.Implicit : EditionBindingKind.Previous;
    }

    /// <summary>
    /// The error of a request for the previous edition after the deadline of <paramref name="refusing"/> passed.
    /// The schema leader closed the previous edition with a delta, so every node gives the same answer once it
    /// applied the delta.
    /// </summary>
    internal static CamusDBException PreviousRefused(DatabaseDescriptor database, SchemaEditions editions, EditionRecord refusing, bool implicitRequest)
    {
        string previous = editions.Previous?.Name ?? editions.Current.Name;
        string deadline = DateTimeOffset.FromUnixTimeMilliseconds(refusing.Deadline.L).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture);
        string who = implicitRequest
            ? $"A request with no edition uses edition '{previous}' until the completion, and edition '{previous}'"
            : $"Edition '{previous}'";

        return new CamusDBException(
            CamusDBErrorCodes.EditionPreviousRefused,
            $"{who} of database '{database.Name}' takes no requests: the deadline of edition '{refusing.Name}' passed at {deadline}. " +
            $"Select edition '{refusing.Name}' ({database.Name}@{refusing.Name}), or run ALTER DATABASE {database.Name} ALTER EDITION '{refusing.Name}' " +
            "SET (DEADLINE = '…') to take requests again, or complete or roll back the edition");
    }

    private static CamusDBException NotSelectable(DatabaseDescriptor database, SchemaEditions editions, string requested, EditionRecord? record)
    {
        string current = editions.Migrating is { State: EditionState.Completing } completing ? completing.Name : editions.Current.Name;

        if (record is null)
            return new CamusDBException(
                CamusDBErrorCodes.EditionNotSelectable,
                $"Edition '{requested}' does not exist in database '{database.Name}'; the current edition is '{current}'");

        string since = DateTimeOffset.FromUnixTimeMilliseconds(record.StateChangedAt.L).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture);

        return new CamusDBException(
            CamusDBErrorCodes.EditionNotSelectable,
            $"Edition '{record.Name}' of database '{database.Name}' is {record.State} since {since} and takes no requests; the current edition is '{current}'");
    }
}

/// <summary>
/// The edition of one statement on one database. The entry point creates it with the database name, the
/// requested edition and the transaction; the statement's first open of that database resolves it and sets
/// <see cref="DatabaseId"/> and <see cref="View"/>. The object is shared by the whole flow of the
/// statement, including the flow that pulls its cursor later, so the write at the open reaches them, and so does a
/// later change (<see cref="ReselectAfterMigrationStartAsync"/>, <see cref="RefreshAsync"/>).
///
/// <para><b>It keeps no transaction after the open.</b> A flow forked from the statement, such as a cursor or a
/// task that a background loop started, can keep the selection after the statement ends. A transaction can
/// reach its database descriptor through its schema pins, so a selection that held it would keep an evicted
/// database on the heap. The open takes the transaction and clears the field. The selection again after a
/// migration started keeps the binding that the open left on the transaction and the id of the transaction,
/// which reach nothing.</para>
/// </summary>
internal sealed class EditionSelection
{
    private readonly string databaseName;

    private readonly string? requested;

    private KvTransaction? transaction;

    private readonly EditionUseRegistry? use;

    private bool counted;

    private string? noticeDatabase;

    private SchemaEditions? noticeEditions;

    private int resolving;

    // Set when the open selected the shared schema of a database with no live migration: the only selection
    // that ReselectAfterMigrationStartAsync makes again.
    private bool selectedWithNoMigration;

    // The number of the edition that the last selection chose.
    private long selectedNumber;

    // The binding that the open left on the transaction of the statement, and the id of that transaction, for
    // the selection again. Null binding: the statement has no transaction.
    private EditionBinding? boundAtOpen;

    private string? transactionIdAtOpen;

    private string? databaseId;

    private EditionView? view;

    internal EditionSelection(string databaseName, string? requested, KvTransaction? transaction, EditionUseRegistry? use = null)
    {
        this.databaseName = databaseName;
        this.requested = requested;
        this.transaction = transaction;
        this.use = use;
    }

    /// <summary>The id of the database once the statement opened it; null before.</summary>
    internal string? DatabaseId => Volatile.Read(ref databaseId);

    /// <summary>The view the statement reads, or null for the shared schema.</summary>
    internal EditionView? View => Volatile.Read(ref view);

    /// <summary>True when the last selection chose the shared schema while the database had no live migration.</summary>
    internal bool SelectedWithNoMigration => selectedWithNoMigration;

    /// <summary>True when the statement got another catalog after its first selection.</summary>
    internal bool SelectedAgain { get; private set; }

    /// <summary>
    /// Selects the edition of a statement that entered no selection, after a migration of <paramref name="database"/>
    /// started (<see cref="KvTransaction.StatementEnteredNoEdition"/>). The statement named no edition, because a name
    /// with an edition always enters a selection. It reads the edition that <paramref name="tx"/> is bound to. The
    /// caller puts the selection into the flow that plans the statement and into the flow that pulls its rows.
    /// </summary>
    internal static async ValueTask<EditionSelection> SelectLateAsync(DatabaseDescriptor database, KvTransaction tx)
    {
        EditionScope.NoteEntered();

        EditionSelection selection = new(database.Name, requested: null, transaction: null)
        {
            resolving = 1,
            boundAtOpen = tx.EditionBinding,
            transactionIdAtOpen = tx.UniqueId,
            SelectedAgain = true,
        };

        await selection.ResolveAsync(database, tx: null, selection.boundAtOpen).ConfigureAwait(false);
        return selection;
    }

    /// <summary>
    /// A note for the response of a statement that used the previous edition while the new edition has a deadline:
    /// the time after which the previous edition takes no requests. Null for any other statement. A response with a
    /// warning field carries it (the no-rows statements); a query result has no such field.
    /// </summary>
    internal string? DeadlineNoticeText
    {
        get
        {
            if (Volatile.Read(ref noticeEditions) is not { Migrating: { } migrating } editions)
                return null;

            string previous = (editions.Previous ?? editions.Current).Name;
            string due = DateTimeOffset.FromUnixTimeMilliseconds(migrating.Deadline.L).UtcDateTime
                .ToString("yyyy-MM-ddTHH:mm:ss.fffZ", System.Globalization.CultureInfo.InvariantCulture);
            return $"Edition '{previous}' of database '{noticeDatabase}' is the previous edition. After the deadline of edition "
                + $"'{migrating.Name}' at {due}, it takes no requests";
        }
    }

    /// <summary>
    /// <see cref="EditionScope.Select"/>, with a refusal of a closed edition counted in the metrics. With
    /// <paramref name="rebound"/>, the selection again after a migration started: it reads that binding instead
    /// of the transaction's.
    /// </summary>
    private (EditionBindingKind Kind, long Number) SelectCounting(
        DatabaseDescriptor database, KvTransaction? tx, EditionBinding? rebound, SchemaEditions editions)
    {
        try
        {
            return rebound is not null
                ? EditionScope.SelectBound(database, requested, rebound, transactionIdAtOpen ?? "", editions)
                : EditionScope.Select(database, requested, tx, editions);
        }
        catch (CamusDBException refused) when (refused.Code == CamusDBErrorCodes.EditionNotSelectable)
        {
            Diagnostics.ServerDiagnostics.RecordEditionRefused(Diagnostics.ServerDiagnostics.Tags.EditionRefusal.NotSelectable);
            throw;
        }
    }

    /// <summary>
    /// Counts the statement in the use of its edition, and in the metrics by the role of the edition: the previous
    /// edition, the new one, or none named. Runs only while the database has a live migration.
    /// </summary>
    private void Count(DatabaseDescriptor database, SchemaEditions editions, long number)
    {
        string role = requested is null
            ? Diagnostics.ServerDiagnostics.Tags.EditionRole.None
            : number == editions.Migrating?.Number
                ? Diagnostics.ServerDiagnostics.Tags.EditionRole.New
                : Diagnostics.ServerDiagnostics.Tags.EditionRole.Previous;

        Diagnostics.ServerDiagnostics.RecordEditionRequest(role);

        if (use is null)
            return;

        long atMs = database.Kahuna.Raft.HybridLogicalClock.SendOrLocalEvent(database.Kahuna.Raft.GetLocalNodeId()).L;
        long migrationNumber = editions.Migrating?.Number ?? 0;

        if (requested is not null)
        {
            use.Record(database.Id, number, migrationNumber, atMs, editions);
            return;
        }

        use.RecordUnnamed(
            database.Id,
            database.Name,
            migrationNumber,
            (editions.Previous ?? editions.Current).Name,
            editions.Migrating?.Name ?? "",
            Diagnostics.StatementOrigin.Current?.ClientAddress,
            atMs,
            editions);
    }

    /// <summary>
    /// Counts the statement for the edition it selected and keeps the facts of the deadline warning. Called once the
    /// selection is final: a selection that a lifecycle step overtook selects again, and can end in a refusal, which is
    /// not use. Only the facts are kept here; the text of the warning is built when a write result asks for it.
    /// </summary>
    private void Accept(DatabaseDescriptor database, SchemaEditions editions, EditionBindingKind kind, long number)
    {
        if (editions.Migration is not null && !counted)
        {
            counted = true;
            Count(database, editions, number);
        }

        if (kind != EditionBindingKind.Shared && editions.Migrating is { Deadline: var due } && !due.IsNull())
        {
            noticeDatabase = database.Name;
            Volatile.Write(ref noticeEditions, editions);
        }
    }

    internal async ValueTask AttachAsync(string openedName, DatabaseDescriptor database)
    {
        if (!string.Equals(databaseName, openedName, StringComparison.OrdinalIgnoreCase))
            return;

        // The first open decides. A refusal fails that open and with it the statement.
        if (Interlocked.CompareExchange(ref resolving, 1, 0) != 0)
            return;

        KvTransaction? tx = transaction;
        transaction = null;

        await ResolveAsync(database, tx, rebound: null).ConfigureAwait(false);

        boundAtOpen = tx?.EditionBinding;
        transactionIdAtOpen = tx?.UniqueId;
    }

    /// <summary>
    /// Selects the edition of the statement and builds its view. <paramref name="tx"/> is the transaction at the
    /// open; <paramref name="rebound"/> is the binding that the open left on it, for the selection again after a
    /// migration started, which has no transaction. A transaction is bound after the open, so the selection again
    /// only reads the binding: it reads the same edition number, and changes nothing on the transaction.
    /// </summary>
    private async ValueTask ResolveAsync(DatabaseDescriptor database, KvTransaction? tx, EditionBinding? rebound)
    {
        // A binding that a failed attempt records is taken back: the statement has not run yet.
        EditionBinding? bindingBefore = tx?.EditionBinding;

        for (int attempt = 0; ; attempt++)
        {
            SchemaEditions editions = database.SharedSchema.Editions ?? SchemaEditions.Baseline;
            EditionBinding? binding = tx?.EditionBinding ?? rebound;

            if (editions.Migration is null)
            {
                database.ReleaseEditionViews();

                // The common case: no edition named, no live migration, and the transaction is new or bound to
                // the current edition while no migration was live. The statement reads the shared schema.
                if (requested is null && (binding is null || ReferenceEquals(binding, editions.NoMigrationBinding)))
                {
                    if (tx is not null)
                        EditionScope.BindAtFirstStatement(database, tx);

                    selectedWithNoMigration = true;
                    selectedNumber = editions.Current.Number;
                    Volatile.Write(ref databaseId, database.Id);
                    return;
                }
            }

            (EditionBindingKind kind, long number) = SelectCounting(database, tx, rebound, editions);

            if (kind != EditionBindingKind.Shared && editions.Migrating is { RefusesPrevious: true } refusing)
            {
                if (tx is not null)
                    tx.EditionBinding = bindingBefore;

                Diagnostics.ServerDiagnostics.RecordEditionRefused(Diagnostics.ServerDiagnostics.Tags.EditionRefusal.Deadline);
                throw EditionScope.PreviousRefused(database, editions, refusing, implicitRequest: kind == EditionBindingKind.Implicit);
            }

            if (kind == EditionBindingKind.Shared)
            {
                Accept(database, editions, kind, number);
                selectedWithNoMigration = editions.Migration is null;
                selectedNumber = number;
                Volatile.Write(ref databaseId, database.Id);
                return;
            }

            EditionView? selected = await database.EditionViewAsync(kind == EditionBindingKind.Implicit, editions).ConfigureAwait(false);

            if (selected is not null)
            {
                Accept(database, editions, kind, number);
                EditionScope.NoteView();
                selectedWithNoMigration = false;
                selectedNumber = number;
                Volatile.Write(ref view, selected);
                Volatile.Write(ref databaseId, database.Id);
                return;
            }

            // A lifecycle step changed the edition records between the selection and the build. Select again
            // from the new records: the step can retire the selected edition, and the statement is then refused.
            if (tx is not null)
                tx.EditionBinding = bindingBefore;

            if (attempt >= 4)
                throw new CamusDBException(
                    CamusDBErrorCodes.ConcurrentSchemaChange,
                    $"The editions of database '{database.Name}' changed during the start of the statement; retry it");
        }
    }

    /// <summary>
    /// See <see cref="EditionScope.ReselectAfterMigrationStartAsync"/>. Selects again only when this statement read
    /// the shared schema of <paramref name="database"/> while it had no live migration, and the database has one now.
    /// The transaction keeps the binding that the open gave it. A binding to the current edition with no edition
    /// named selects the previous-first view while the new edition is active, as a transaction that starts in the
    /// migration does, and a binding to a named edition selects that edition. Runs on the flow of the statement,
    /// before the statement resolves a name again, as the first selection does.
    /// </summary>
    internal async ValueTask<bool> ReselectAfterMigrationStartAsync(DatabaseDescriptor database)
    {
        if (View is not null || !selectedWithNoMigration)
            return true;

        if ((database.SharedSchema.Editions ?? SchemaEditions.Baseline).Migration is null)
            return true;

        Volatile.Write(ref databaseId, null);
        SelectedAgain = true;
        await ResolveAsync(database, tx: null, boundAtOpen).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// See <see cref="EditionScope.RefreshAsync"/>. A statement that reads a view gets the view of the same edition
    /// built from the shared schema as it is now. A statement that reads the shared schema sees a reload already, so
    /// only its edition is checked; when it selected before a migration started, it selects again.
    ///
    /// <para>A deadline that passed does not refuse here: the statement was accepted before the deadline, and an
    /// accepted statement runs to its end.</para>
    /// </summary>
    internal async ValueTask<bool> RefreshAsync(DatabaseDescriptor database)
    {
        for (int attempt = 0; attempt < 5; attempt++)
        {
            SchemaEditions editions = database.SharedSchema.Editions ?? SchemaEditions.Baseline;
            EditionView? held = View;

            if (held is null && selectedWithNoMigration && editions.Migration is not null)
                return await ReselectAfterMigrationStartAsync(database).ConfigureAwait(false);

            if (!IsStillServed(editions, held))
                throw EditionsMoved(database);

            if (held is null || (held.BuiltAtVersion == database.SharedSchema.SchemaVersion && ReferenceEquals(held.BuiltFrom, editions)))
                return false;

            // Null when a lifecycle step changed the edition records meanwhile: read them again.
            if (await database.EditionViewAsync(held.IsImplicit, editions).ConfigureAwait(false) is { } rebuilt)
            {
                SelectedAgain = true;
                Volatile.Write(ref view, rebuilt);
                return true;
            }
        }

        throw EditionsMoved(database);
    }

    /// <summary>
    /// True when <paramref name="editions"/> still serve the edition of this statement in the form that the statement
    /// reads: the view <paramref name="held"/>, or the shared schema for null. The view of a request with no edition
    /// answers a miss from the new edition, which a rollback in progress no longer serves.
    /// </summary>
    private bool IsStillServed(SchemaEditions editions, EditionView? held)
    {
        if (held is null)
            return editions.Migrating is { } migrating
                ? migrating.Number == selectedNumber && migrating.State is (EditionState.Active or EditionState.Completing)
                : editions.Current.Number == selectedNumber;

        return editions.Migrating is { } live
            && live.Number == held.BuiltFrom.Migrating?.Number
            && (live.State == EditionState.Active || (live.State == EditionState.RollingBack && !held.IsImplicit));
    }

    private static CamusDBException EditionsMoved(DatabaseDescriptor database) => new(
        CamusDBErrorCodes.TransactionMustRetry,
        $"The editions of database '{database.Name}' changed while the statement ran, and the edition that it selected " +
        "is no longer served in the same form; retry the transaction from BEGIN");
}
