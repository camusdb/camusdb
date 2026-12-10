/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Extensions;

/// <summary>
/// Ambient (per-async-flow) carrier of the <see cref="ExtensionScopeFrame"/> of the statement this
/// flow runs: the engine's loaded extensions and the database whose installed extensions the
/// statement may call. It is how extension functions reach the expression evaluator, which is static
/// and takes no context: <c>ScalarFunctionEvaluator</c> reads the built-in table first and this scope
/// on a miss. The same pattern as <c>AuthorizationContext</c>.
///
/// <para><b>Why not a static registry.</b> Several engines run in one process (tests, the in-process
/// cluster), each built with its own <see cref="CamusDBOptions"/>, and one engine serves many
/// databases, each with its own installed extensions. A static table could answer neither question,
/// and the configuration rule forbids a static setting.</para>
///
/// <para><b>Where it is set.</b> The <c>CommandExecutor</c> calls <see cref="Enter"/> at the start of
/// every entry point that can evaluate an expression, with the frame of the database the ticket names,
/// and at the start of each background job that evaluates one (column backfills, constraint
/// validation, materialized-view refresh). The call is made in the synchronous part of the entry
/// method, so the value also reaches the caller's flow: a query returns a lazy cursor, and the caller
/// later pulls rows from it in its own flow. An <see cref="AsyncLocal{T}"/> value set inside an awaited
/// async method does not flow back out, so a set placed after the first await would be lost for that
/// cursor.</para>
///
/// <para><b>The database arrives later, by mutation.</b> At the synchronous entry the database is
/// only a name; it is opened later, inside awaited code. The database opener therefore attaches the
/// opened database to the frame already in the flow (<see cref="ExtensionScopeFrame.Attach"/>). That
/// is a write to the frame object, not to the <see cref="AsyncLocal{T}"/>, so every flow that holds the
/// frame, the caller's included, sees it. A frame attaches only the database it was entered for, so
/// a statement that opens a second database does not move its own scope.</para>
///
/// <para><b>Cursors.</b> Entering the scope in the entry method is not enough for a cursor that the
/// caller pulls later: by then the caller may be in another flow, or inside another engine. The query
/// entry points therefore also wrap the cursor (<see cref="ExtensionScopedCursor"/>), so each row is
/// evaluated in the frame of the statement that created the cursor.</para>
///
/// <para><b>Failure is closed.</b> A flow that never entered a scope, or whose frame has no database,
/// resolves built-ins only, and a call to an extension function fails as "Function not found". It
/// never resolves to another engine's or another database's function.</para>
///
/// <para><b>Cost.</b> Each engine keeps one frame per opened database name and reuses it, so the
/// <see cref="AsyncLocal{T}"/> write is skipped when the flow already holds that frame. Built-in
/// function lookups never read the scope.</para>
/// </summary>
internal static class ExtensionFunctionScope
{
    private static readonly AsyncLocal<ExtensionScopeFrame?> current = new();

    /// <summary>The frame of the statement this flow runs for, or <c>null</c>.</summary>
    public static ExtensionScopeFrame? Current => current.Value;

    /// <summary>The installed extensions the current statement may call, or <c>null</c> with no frame.</summary>
    public static InstalledExtensionSet? CurrentInstalled => current.Value?.Installed;

    /// <summary>
    /// The inline SQL functions of the database the current statement runs in, or <c>null</c> with no
    /// frame. A flow with no frame, or a frame with no database, resolves no inline function, so a
    /// missing scope fails closed here too.
    /// </summary>
    public static Inline.InlineFunctionSet? CurrentInline => current.Value?.Inline;

    /// <summary>
    /// Makes <paramref name="frame"/> the scope of this flow. Skips the write when the flow already
    /// holds the same frame, so repeated entries from one request cost nothing.
    /// </summary>
    public static void Enter(ExtensionScopeFrame? frame)
    {
        if (!ReferenceEquals(current.Value, frame))
            current.Value = frame;
    }
}

/// <summary>
/// The function scope of a statement: the engine's <see cref="ExtensionRegistry"/> and, once the
/// database is open, that database's <see cref="InstalledExtensionCatalog"/> and its
/// <see cref="Inline.InlineFunctionCatalog"/>. Created by <see cref="ExtensionScopeFrames"/>; see
/// <see cref="ExtensionFunctionScope"/> for how it travels.
///
/// <para>Holds the small catalog objects, not the database descriptor, so a frame that outlives its
/// database pins no tables or storage.</para>
///
/// <para><b>A transaction with schema changes calls its own functions.</b> The frame is shared by every
/// statement of the database, so it always holds the shared catalogs. A lookup made in the flow of a
/// transaction with a private schema answers from that schema instead, decided at the lookup
/// (<see cref="Catalogs.Transactional.TransactionSchemaScope"/>).</para>
///
/// <para><b>A frame for one statement.</b> The evaluator resolves a call again at each row, from the catalogs as
/// they are then. A statement that runs while a function is replaced therefore calls the new code for its later
/// rows, but its <c>EXECUTE</c> check looked at the old function. A statement whose calls are checked gets its own
/// frame (<see cref="ExtensionScopeFrames.ForStatement"/>). The check records in it the version of the routines
/// that it read (<see cref="NoteChecked"/>), and each later lookup through the frame compares the version. When
/// it changed, the statement stops with <see cref="CamusDBErrorCodes.TransactionMustRetry"/>. The server runs an
/// autocommit statement again, and that run checks the new routines. The code of a replaced function cannot be
/// kept for the statement instead, because the catalog retires it at once.</para>
/// </summary>
internal sealed class ExtensionScopeFrame
{
    private readonly ExtensionScopeFrames? owner;

    private readonly Inline.InlineFunctionRuntime? inlineRuntime;

    /// <summary>True for the frame of one statement (see <see cref="ExtensionScopeFrames.ForStatement"/>).</summary>
    private readonly bool forStatement;

    /// <summary>
    /// For the frame of one statement, the version of the callable routines (<c>Schema.CallableStamp</c>) that the
    /// <c>EXECUTE</c> check of the statement read, or -1 before a check. Written once.
    /// </summary>
    private long checkedStamp = -1;

    private volatile string? databaseId;

    private volatile InstalledExtensionCatalog? catalog;

    private volatile Inline.InlineFunctionCatalog? functions;

    internal ExtensionScopeFrame(
        ExtensionScopeFrames? owner, ExtensionRegistry registry, Inline.InlineFunctionRuntime? inlineRuntime, string? databaseName, ILogger? logger,
        bool forStatement = false)
    {
        this.owner = owner;
        this.inlineRuntime = inlineRuntime;
        this.forStatement = forStatement;
        Registry = registry;
        DatabaseName = databaseName;
        Logger = logger;
    }

    /// <summary>The loaded extensions of the engine.</summary>
    public ExtensionRegistry Registry { get; }

    /// <summary>The database the statement names, or null for a statement that names none.</summary>
    public string? DatabaseName { get; }

    internal ILogger? Logger { get; }

    /// <summary>The installed extensions of the attached database, resolved for this engine.</summary>
    public InstalledExtensionSet Installed
    {
        get
        {
            RequireCheckedRoutines();
            return (PrivateSchema?.ExtensionCatalog ?? catalog)?.Resolve(Registry, DatabaseName, Logger) ?? InstalledExtensionSet.Empty;
        }
    }

    /// <summary>
    /// The inline functions of the attached database, bound for this engine. Empty before a database
    /// is attached and for an engine built without an inline-function runtime.
    /// </summary>
    public Inline.InlineFunctionSet Inline
    {
        get
        {
            RequireCheckedRoutines();

            return inlineRuntime is { } runtime && (PrivateSchema?.FunctionCatalog ?? functions) is { } attached
                ? attached.Resolve(runtime, DatabaseName)
                : CamusDB.Core.Extensions.Inline.InlineFunctionSet.Empty;
        }
    }

    /// <summary>The private schema of the transaction that the current flow runs a statement of, when it changed this database.</summary>
    private CommandsExecutor.Models.Schema? PrivateSchema =>
        Catalogs.Transactional.TransactionSchemaScope.AnyOpen
            ? Catalogs.Transactional.TransactionSchemaScope.OverlayFor(databaseId)?.Schema
            : null;

    /// <summary>
    /// Records that the <c>EXECUTE</c> check of this statement read the routines of <paramref name="database"/> at
    /// <paramref name="stamp"/>, a value of <c>Schema.CallableStamp</c> that the caller read before the records.
    /// Does nothing for a shared frame, for another database, and in a transaction with a private schema, which
    /// only its own statements change. A second check of the statement at another version stops it.
    /// </summary>
    public void NoteChecked(CommandsExecutor.Models.DatabaseDescriptor database, long stamp)
    {
        if (!forStatement || !string.Equals(DatabaseName, database.Name, StringComparison.OrdinalIgnoreCase) ||
            Catalogs.Transactional.TransactionSchemaScope.OverlayFor(database) is not null)
            return;

        long recorded = Interlocked.CompareExchange(ref checkedStamp, stamp, -1);

        if (recorded != -1 && recorded != stamp)
            throw RoutinesChanged();
    }

    /// <summary>
    /// Throws when the routines of the database changed after the <c>EXECUTE</c> check of this statement: a call
    /// could then run a routine that the check did not see. One comparison on the path of each lookup.
    /// </summary>
    private void RequireCheckedRoutines()
    {
        long recorded = Interlocked.Read(ref checkedStamp);

        if (recorded == -1 || PrivateSchema is not null || catalog is not { } extensions || functions is not { } inline)
            return;

        long current = extensions.Stamp == 0 && inline.Stamp == 0 ? 0 : Math.Max(extensions.LastPublished, inline.LastPublished);

        if (current != recorded)
            throw RoutinesChanged();
    }

    private CamusDBException RoutinesChanged() =>
        new(CamusDBErrorCodes.TransactionMustRetry,
            $"The functions of database '{DatabaseName}' changed while the statement ran, after its EXECUTE check. Run the statement again");

    /// <summary>
    /// Attaches the opened database. A no-op unless <paramref name="databaseName"/>, the name it was opened
    /// by, is the name this frame was entered for, so opening another database inside a statement does not
    /// change the statement's scope. Attaches the shared catalogs, also when a transaction with a private schema opens the
    /// database: every other statement of the database uses this frame too. The first attach also keeps
    /// the frame for reuse by later statements.
    /// </summary>
    public void Attach(string databaseName, CommandsExecutor.Models.DatabaseDescriptor database)
    {
        if (!string.Equals(DatabaseName, databaseName, StringComparison.OrdinalIgnoreCase))
            return;

        CommandsExecutor.Models.Schema shared = database.SharedSchema;

        if (!string.Equals(databaseId, database.Id, StringComparison.Ordinal))
            databaseId = database.Id;

        if (!ReferenceEquals(catalog, shared.ExtensionCatalog))
            catalog = shared.ExtensionCatalog;

        if (!ReferenceEquals(functions, shared.FunctionCatalog))
            functions = shared.FunctionCatalog;

        owner?.Keep(this);
    }
}

/// <summary>
/// The engine's reusable <see cref="ExtensionScopeFrame"/> objects, one per database name. A frame is
/// kept only after a database of that name opened, so names that never resolve to a database leave
/// nothing behind.
/// </summary>
internal sealed class ExtensionScopeFrames
{
    private readonly ConcurrentDictionary<string, ExtensionScopeFrame> frames = new(StringComparer.OrdinalIgnoreCase);

    private readonly ExtensionRegistry registry;

    private readonly ILogger? logger;

    private readonly ExtensionScopeFrame noDatabase;

    public ExtensionScopeFrames(ExtensionRegistry registry, Inline.InlineFunctionRuntime? inlineFunctions, ILogger? logger)
    {
        this.registry = registry;
        this.logger = logger;
        InlineFunctions = inlineFunctions;
        noDatabase = new ExtensionScopeFrame(null, registry, inlineFunctions, null, logger);
    }

    /// <summary>
    /// The engine's runtime for inline SQL functions: its compiler, its compiled units and the limits
    /// it was built with. Null only for a frame set built without one (a test of extensions alone).
    /// </summary>
    public Inline.InlineFunctionRuntime? InlineFunctions { get; }

    /// <summary>
    /// A new frame for one statement on <paramref name="databaseName"/>, which stops the statement when the routines
    /// change after its <c>EXECUTE</c> check (see <see cref="ExtensionScopeFrame"/>). It costs an allocation, so
    /// only a statement whose calls are checked gets one. It is not kept for reuse.
    /// </summary>
    public ExtensionScopeFrame ForStatement(string? databaseName) =>
        string.IsNullOrEmpty(databaseName)
            ? noDatabase
            : new ExtensionScopeFrame(owner: null, registry, InlineFunctions, databaseName, logger, forStatement: true);

    /// <summary>The frame for a statement on <paramref name="databaseName"/>; a new, not yet kept frame for a name not seen before.</summary>
    public ExtensionScopeFrame For(string? databaseName)
    {
        if (string.IsNullOrEmpty(databaseName))
            return noDatabase;

        return frames.TryGetValue(databaseName, out ExtensionScopeFrame? frame)
            ? frame
            : new ExtensionScopeFrame(this, registry, InlineFunctions, databaseName, logger);
    }

    /// <summary>
    /// The inline functions of <paramref name="database"/> bound for this engine, for code that holds
    /// the database and needs no ambient scope (function DDL, <c>SHOW FUNCTIONS</c>).
    /// </summary>
    public Inline.InlineFunctionSet ResolveInline(CommandsExecutor.Models.DatabaseDescriptor database) =>
        InlineFunctions is { } runtime
            ? database.Schema.FunctionCatalog.Resolve(runtime, database.Name)
            : CamusDB.Core.Extensions.Inline.InlineFunctionSet.Empty;


    /// <summary>
    /// The installed extensions of <paramref name="database"/> resolved for this engine, for code that
    /// holds the database and needs no ambient scope (trigger binding, <c>CALL</c>, extension DDL).
    /// </summary>
    public InstalledExtensionSet Resolve(CommandsExecutor.Models.DatabaseDescriptor database) =>
        database.Schema.ExtensionCatalog.Resolve(registry, database.Name, logger);

    internal void Keep(ExtensionScopeFrame frame)
    {
        if (frame.DatabaseName is { } name && !frames.ContainsKey(name))
            frames.TryAdd(name, frame);
    }
}
