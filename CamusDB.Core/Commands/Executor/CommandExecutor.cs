
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Linq;
using System.Runtime.CompilerServices;
using CamusDB.Core.Util.ObjectIds;
using CamusDB.Core.Auth;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Config;
using CamusDB.Core.CommandsValidator;
using Kahuna;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Controllers.Ttl;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using Microsoft.Extensions.Logging;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.Statistics;
using CamusDB.Core.Diagnostics;

namespace CamusDB.Core.CommandsExecutor;

/// <summary>
/// Facade for executing commands on the database and tables
/// </summary>
public sealed class CommandExecutor : IAsyncDisposable
{
    private readonly ILogger<ICamusDB> logger;

    private readonly CatalogsManager catalogs;

    private readonly DatabaseOpener databaseOpener;

    private readonly DatabaseCreator databaseCreator;

    private readonly DatabaseCloser databaseCloser;

    private readonly DatabaseEvictor databaseEvictor;

    private readonly SchemaFreshnessSweeper schemaFreshnessSweeper;

    private readonly CoordinatorJobSweeper coordinatorJobSweeper;

    /// <summary>Ends a pending change set left by a transaction that is gone; also driven by tests.</summary>
    private readonly CamusDB.Core.Catalogs.Transactional.PendingChangeSetResolver changeSetResolver;

    private readonly DatabaseDropper databaseDroper;

    private readonly DeferredPurgeRunner deferredPurges;

    private readonly DatabaseDescriptors databaseDescriptors;

    // Process-level Kahuna node shared across all databases. Used to route snapshot-floor hold
    // release/renew calls, which auto-forward to the system-partition leader from any node.
    private readonly EmbeddedKahuna? sharedNode;

    // The leader-owned background loops — snapshot-floor renewal, orphan reclamation, auto-analyze and
    // row-level TTL — with their start ordering and their teardown. Null when no shared node is present,
    // in which case none of them has anything to run against.
    private readonly Controllers.Maintenance.BackgroundSchedulerHost? backgroundSchedulers;

    // Reclaims what a crashed or dead run left behind: stale drop-intent markers, interrupted keyspace
    // purges, orphan branch namespaces, and abandoned materialized-view refreshes.
    private readonly Controllers.Maintenance.StartupRecoveryService startupRecovery;

    // Whole-database operations — create, branch, open, close, drop, relink, rename — and the fences
    // that keep them correct against each other.
    private readonly DatabaseLifecycleService databaseLifecycle;

    // Routes DDL that arrived on a follower to the database's schema leader, and waits until the
    // committed change is visible in this node's own schema before returning.
    private readonly Controllers.DDL.DdlForwardingCoordinator ddlForwarding;

    // Schema DDL against one database: create/drop/rename/relink table, columns, indexes,
    // constraints and comments, with the transaction and staging discipline each one needs.
    private readonly Controllers.DDL.SchemaDdlService schemaDdl;

    // Version-neutral ALTER TABLE SET/RESET storage parameters.
    private readonly Controllers.DDL.TableSettingsService tableSettings;

    // The statement-level authorization gate, and the ambient scope the per-table check reads.
    private readonly Controllers.Auth.StatementAuthorizer statementAuthorizer;

    // Server-level user/grant administration against the shared auth catalog.
    private readonly Controllers.Auth.UserAdminService userAdmin;

    // The read path: SELECT in all its forms, the SHOW family, and distributed query fragments.
    private readonly Controllers.Queries.SelectStatementExecutor selectExecutor;

    // CREATE TABLE ... AS SELECT, plus the relation-staging primitives a matview refresh builds on.
    private readonly Controllers.DDL.CreateTableAsSelectExecutor ctasExecutor;

    // Ticket-based row operations for callers that do not go through SQL.
    private readonly Controllers.DML.RowCommandService rowCommands;

    // The statements dispatched before any database is opened, shared by both SQL entry points.
    private readonly Controllers.ServerLevelStatementDispatcher serverLevelDispatcher;

    /// <summary>Runs the statements of the schema edition lifecycle; see <see cref="Controllers.DDL.EditionLifecycleService"/>.</summary>
    internal Controllers.DDL.EditionLifecycleService EditionLifecycle { get; }

    // Routes a parsed DDL statement to the service that executes it.
    private readonly Controllers.DDL.DdlStatementDispatcher ddlDispatcher;

    // Executes a SQL statement that returns no rows, and accepts schema DDL by forwarding it.
    private readonly Controllers.DML.NonQueryStatementDispatcher nonQueryDispatcher;

    /// <summary>The only binding to Kahuna's sequencer for user sequences.</summary>
    private readonly Storage.Kv.SequenceAllocator sequenceAllocator;

    /// <summary>Reserves the sequence values a statement will draw, before the statement runs.</summary>
    private readonly Controllers.Functions.SequenceStatementBinder sequenceBinder;

    /// <summary>Executes the sequence DDL statements.</summary>
    private readonly Controllers.DDL.SequenceDdlService sequenceDdl;

    // Server-level backup / point-in-time-recovery controller over the shared node. Null only when this
    // executor was constructed without a shared node (no backup surface is reachable).
    private readonly BackupManager? backupManager;

    /// <summary>
    /// Optional probe returning the number of foreground requests in progress on this node, wired by the
    /// host so background work (auto-analyze, row-level TTL) can back off under load. Null in contexts
    /// (tests, standalone) that don't track foreground load — treated as zero load.
    /// </summary>
    public Func<int>? ForegroundLoadProbe { get; set; }

    private readonly TableOpener tableOpener;

    private readonly TableCreator tableCreator;

    private readonly TableColumnAlterer tableColumnAlterer;

    private readonly TableIndexAlterer tableIndexAlterer;

    private readonly TableConstraintAlterer tableConstraintAlterer;

    private readonly CommentSetter commentSetter = new();

    private readonly TableDropper tableDropper;

    private readonly RowInserter rowInserter;

    private readonly RowInsertSelector rowInsertSelector = new();

    private readonly Controllers.DDL.ViewCreator viewCreator = new();

    private readonly Controllers.DDL.MaterializedViewCreator matViewCreator = new();

    /// <summary>
    /// Owned by the executor rather than created per statement because it carries the in-flight
    /// refresh set: a gate that was rebuilt for every statement would gate nothing.
    /// </summary>
    private readonly Controllers.DDL.MaterializedViewRefresher matViewRefresher = new();

    private readonly RowUpdater rowUpdater;

    private readonly RowDeleter rowDeleter;

    private readonly StatisticsManager statisticsManager;

    public StatisticsManager Statistics => statisticsManager;

    internal PlanCache PlanCache => queryExecutor.PlanCache;

    private readonly QueryExecutor queryExecutor;

    private readonly SqlExecutor sqlExecutor;

    private readonly SchemaQuerier schemaQuerier;

    private readonly QueryBinder queryBinder;

    private readonly SubqueryRewriter subqueryRewriter;

    private readonly ExistsSubqueryPreparer existsSubqueryPreparer;

    private readonly ExplainExecutor explainExecutor;

    private readonly TableAnalyzer tableAnalyzer;

    private readonly SelectQueryCreator selectQueryCreator = new();

    private readonly CommandValidator validator;

    /// <summary>
    /// Configuration for this engine. Held here and handed to everything this executor constructs, so
    /// a component never reaches for a process-wide value and two executors can be configured
    /// independently in one process.
    ///
    /// <para>When the engine was built with a <see cref="CamusDBOptionsHolder"/>, a published swap
    /// replaces this reference and fans out to the controllers, open databases, and table stores via
    /// <see cref="ApplyOptions"/>; each read site pins the field once per operation, so an in-flight
    /// statement keeps the snapshot it started with. Without a holder the field never changes and the
    /// engine is configured for life — the behavior every existing test relies on.</para>
    /// </summary>
    private CamusDBOptions options;

    /// <summary>Configuration for this engine, for the controllers and stores it owns.</summary>
    internal CamusDBOptions Options => options;

    /// <summary>
    /// The node's query result cache, or null when the feature is off. The host builds it once from
    /// the boot options, before this engine, and does not own its configuration afterwards: this
    /// engine forwards each published snapshot to it from <see cref="ApplyOptions"/>, which is how a
    /// live <c>SET CLUSTER SETTING query_result_cache_*</c> reaches the TTL, the caps and the sweep.
    /// </summary>
    private readonly IQueryResultCache? resultCache;

    /// <summary>
    /// The watches that evict the cached results of this node when another node commits a write. Null in standalone
    /// mode, with no cache, and with <see cref="CamusDBOptions.QueryResultCacheClusterEvictionEnabled"/> off.
    /// </summary>
    private readonly Cache.Cluster.WatchEvictionSubscriber? cacheWatches;

    /// <summary>
    /// The node's data-volume monitor: the one cache behind every opened database's write-admission
    /// gate and behind the node stats call. Sharing it is what makes the stats call's
    /// <c>below_watermark</c> the gate's own answer instead of a second probe that can disagree near
    /// the threshold. Watches <see cref="CamusDBOptions.DataDirectory"/>, which is restart-class, so it
    /// is built once with the engine.
    /// </summary>
    public Storage.DiskSpaceMonitor DiskSpace { get; }

    /// <summary>Unhooks this executor from the options holder on dispose; null when none was given.</summary>
    private readonly IDisposable? optionsSubscription;

    /// <summary>
    /// The runtime cluster-settings pipeline behind <c>SET/RESET CLUSTER SETTING</c> and
    /// <c>SHOW CLUSTER SETTINGS</c>. Null on engines composed without one (most tests), where the
    /// statements are rejected with a clear error rather than silently applying to nothing.
    /// </summary>
    private readonly ClusterSettingsService? clusterSettings;

    /// <summary>
    /// Parses SQL through this executor's shared parser cache. Exists for transports (HTTP/gRPC)
    /// that must inspect a statement's root node to route it before building a ticket: without
    /// this, an inline request pays a full, uncached lex+parse per request just to read the root
    /// node type, and then the executor parses the same text again (cached) during execution.
    /// The returned AST is the same cached, immutable, share-safe instance execution will use.
    ///
    /// <para>Text longer than <see cref="CamusDBOptions.MaxStatementBytes"/> is refused before the
    /// parse (<see cref="StatementSizeGuard"/>): transports call this on raw request text, before any
    /// ticket validation runs.</para>
    /// </summary>
    public NodeAst ParseSql(string sql)
    {
        StatementSizeGuard.Check(sql, options.MaxStatementBytes);
        return SQLParserProcessor.Parse(sql, sqlParserCache);
    }

    /// <summary>
    /// The running statements and client connections of this node. The host feeds the connection
    /// side, because only the web server sees a connection open and close; the engine feeds the
    /// statement side.
    /// </summary>
    public Diagnostics.QueryActivityRegistry QueryActivity => queryActivity;

    /// <summary>
    /// The node-local side of the activity statements, for the host endpoint that answers a peer's
    /// <c>SHOW CLUSTER QUERIES</c>, <c>SHOW CLUSTER CONNECTIONS</c> or forwarded cancel. It also gathers
    /// every member's index counters and resources.
    /// </summary>
    public Diagnostics.QueryActivityService QueryActivityService => queryActivityService;

    /// <summary>The Raft endpoints of the other members of the cluster this node belongs to.</summary>
    private static List<string> PeerEndpoints(EmbeddedKahuna node)
    {
        List<string> endpoints = [];
        foreach (Kommander.RaftNode peer in node.Raft.GetNodes())
            endpoints.Add(peer.Endpoint);
        return endpoints;
    }

    private readonly SemiJoinAnalyzer semiJoinAnalyzer;

    private readonly ISchemaDdlForwarder? schemaDdlForwarder;

    private readonly SQLParser.SqlParserCache sqlParserCache;

    /// <summary>
    /// Backs <c>SHOW ENGINE STATS</c>. Null when <see cref="CamusDBOptions.EngineMetricsEnabled"/> is
    /// off, in which case the statement reports no rows rather than failing.
    /// </summary>
    private readonly Diagnostics.EngineMetricsCollector? engineMetrics;

    /// <summary>
    /// Times statements into the bounded slow query log and into statement statistics. Always present,
    /// so a live <c>SET CLUSTER SETTING slow_query_log_enabled = true</c> or
    /// <c>statement_stats_enabled = true</c> reaches it through <see cref="ApplyOptions"/> even when the
    /// engine started with both off. The recorder builds each store only when its feature is first
    /// enabled, so an engine that never enables them holds neither; while both are off, a statement
    /// pays one options read here.
    ///
    /// <para>Turning either off at runtime stops recording without discarding what was already
    /// recorded. The ring's capacity is the boot value of
    /// <see cref="CamusDBOptions.SlowQueryLogMaxEntries"/> whenever the ring is created, which is what
    /// that setting being restart-class means in practice. The statistics table follows
    /// <see cref="CamusDBOptions.StatementStatsMaxShapes"/> live.</para>
    /// </summary>
    private readonly Diagnostics.StatementRecorder statementRecorder;

    /// <summary>
    /// The node's per-index read and write counters, read by <c>SHOW [CLUSTER] INDEX USAGE</c>. Always built;
    /// <see cref="CamusDBOptions.IndexUsageEnabled"/> only decides whether statements count. Handed to
    /// the table opener, which gives each table's store its counters.
    /// </summary>
    private readonly Diagnostics.IndexUsageRegistry indexUsage;

    /// <summary>
    /// The statements that run on this node now, and the client connections the host reports. Always
    /// built, so <see cref="CamusDBOptions.QueryActivityEnabled"/> can be turned on at runtime; the
    /// flag only decides whether a statement registers.
    /// </summary>
    private readonly Diagnostics.QueryActivityRegistry queryActivity;

    /// <summary>Answers the activity statements on this node and, through peers, on the cluster.</summary>
    private readonly Diagnostics.QueryActivityService queryActivityService;

    /// <summary>
    /// Initializes the commands executor
    /// </summary>
    private readonly Task<DatabaseRegistry> registryTask;

    // Server-level user/grant catalog, opened against the shared node like the database registry. Null
    // only when this executor was constructed without a shared node (no auth surface is reachable).
    private readonly Task<AuthCatalog>? authCatalogTask;

    // Authentication orchestration (login/token/principal). Non-null exactly when authCatalogTask is.
    private readonly AuthService? authService;
    
    private readonly bool ownsRegistry;
    
    private readonly bool isClusterMode;

    /// <summary>
    /// The engine-level collaborators handed to components extracted out of this facade. Built near
    /// the end of the constructor, once every controller it names exists.
    /// </summary>
    private readonly ExecutorContext executorContext;

    /// <summary>
    /// Finds the databases and tables background maintenance has work to do on, by reading
    /// authoritative KV metadata. Owned here because it holds the discovery memos that keep a
    /// steady-state tick from re-scanning every database's metadata bucket.
    /// </summary>
    private readonly Controllers.Maintenance.MetadataDiscoveryService metadataDiscovery;

    /// <summary>
    /// How many database descriptors this engine currently holds open. A read-only count, exposed so a
    /// test can assert that background work left the set alone: the background schedulers must open a
    /// database only when its metadata has already shown there is work to do there, and the only way to
    /// pin that down is to watch the count across a sweep.
    /// </summary>
    internal int OpenDatabaseCount => databaseDescriptors.Descriptors.Count;

    /// <summary>
    /// Releases, across every database this node holds open, the key mirrors of abandoned transactions
    /// that have reached the age at which no coordinator session can still own their holdings.
    /// Returns how many keys were released.
    ///
    /// <para>A rollback that met the coordinator-unknown outcome while its transaction was still too
    /// young to release parks the transaction's key mirror instead of dropping it — see
    /// <see cref="Transactions.KvTransactionsManager.ReleaseDueMirroredHoldingsAsync"/>. Nothing else
    /// will ever come back for those keys: the transaction is terminal and untracked, and the mirror is
    /// the only remaining record of what it planted. This is the sweep that finishes the job, driven by
    /// the abandoned-transaction reaper on its ordinary tick.</para>
    ///
    /// <para>Only databases that are already open are visited, and a descriptor still opening is
    /// skipped: a background sweep must never be the thing that opens a database (or blocks on one
    /// opening), and a database that is not open holds no mirrors.</para>
    /// </summary>
    public async Task<int> ReleaseDueMirroredHoldingsAsync(CancellationToken cancellationToken = default)
    {
        int released = 0;

        foreach (KeyValuePair<string, Nito.AsyncEx.AsyncLazy<DatabaseDescriptor>> database in databaseDescriptors.Descriptors)
        {
            if (cancellationToken.IsCancellationRequested)
                break;

            if (!database.Value.IsStarted || !database.Value.Task.IsCompletedSuccessfully)
                continue;

            released += await database.Value.Task.Result.Transactions
                .ReleaseDueMirroredHoldingsAsync(cancellationToken)
                .ConfigureAwait(false);
        }

        return released;
    }

    /// <summary>
    /// Whether this node currently holds an open descriptor for <paramref name="databaseId"/>.
    ///
    /// <para>The key is the database <b>id</b>, not its name: the descriptor cache is keyed by id so
    /// a rename cannot orphan an entry. It is a plain lookup that opens nothing, which is the whole
    /// point — a caller reporting on residency must not create the residency it reports.</para>
    /// </summary>
    internal bool IsDatabaseResident(string databaseId) =>
        databaseDescriptors.Descriptors.ContainsKey(databaseId);

    /// <summary>
    /// How many times background discovery has range-scanned a database's metadata bucket. The count a
    /// test needs to tell "the memo was used" from "the memo happened to produce the same answer" —
    /// the two are indistinguishable from the discovery result alone.
    /// </summary>
    internal int MetaDiscoveryScanCount => metadataDiscovery.MetaDiscoveryScanCount;

    /// <param name="sharedNode">Process-level Kahuna node shared across all databases; non-null in both standalone and cluster modes.</param>
    /// <param name="schemaDdlForwarder">DDL forwarder for cluster mode; null in standalone.</param>
    /// <param name="registry">Optional pre-created registry; if supplied the executor does not own it and will not dispose it.</param>
    /// <param name="isClusterMode">True when this process is a Raft cluster node; false for standalone.</param>
    /// <param name="cache">Optional query result cache. When non-null, DML commits drive the publish-gate invalidation
    /// protocol and DDL operations call <see cref="IQueryResultCache.InvalidateByTableId"/> after each successful commit.</param>
    /// <param name="optionsHolder">Optional swappable source of configuration snapshots. When
    /// supplied, its current snapshot overrides <paramref name="options"/> and every subsequent
    /// <see cref="CamusDBOptionsHolder.Publish"/> is fanned out to this engine's controllers, open
    /// databases, and table stores. When null the engine keeps <paramref name="options"/> for life.</param>
    /// <param name="diskSpace">Optional data-volume monitor (a test seam for an injected free-space
    /// probe). When null the engine watches <see cref="CamusDBOptions.DataDirectory"/>.</param>
    /// <summary>
    /// The C# extensions this engine loaded from <see cref="CamusDBOptions.ExtensionAssemblies"/> and
    /// <see cref="CamusDBOptions.UnsafeExtensionAssemblies"/>. Built once in the constructor and never
    /// changed (the options are restart-class). These extensions are only available: a statement
    /// reaches the members of the ones installed in its database through
    /// <see cref="CamusDB.Core.Extensions.ExtensionFunctionScope"/>, which
    /// <see cref="EnterExtensionScope(string?)"/> sets.
    /// </summary>
    internal CamusDB.Core.Extensions.ExtensionRegistry Extensions { get; }

    /// <summary>
    /// The extension builds this engine loaded, as the extension peer probe reports them to a node that
    /// is about to install or update an extension.
    /// </summary>
    internal List<LoadedExtensionProbeEntry> DescribeLoadedExtensions()
    {
        List<LoadedExtensionProbeEntry> entries = new(Extensions.Extensions.Count);

        foreach (CamusDB.Core.Extensions.LoadedExtension extension in Extensions.Extensions)
            entries.Add(new() { Name = extension.Name, Version = extension.Version, Sha256 = extension.Sha256, DependenciesSha256 = extension.DependenciesSha256 });

        return entries;
    }

    /// <summary>The reusable function-scope frames of this engine, one per opened database name.</summary>
    internal CamusDB.Core.Extensions.ExtensionScopeFrames ExtensionScopes { get; }

    /// <summary>
    /// What this engine needs to run inline SQL functions (<c>CREATE FUNCTION ... LANGUAGE csharp</c>):
    /// the compiler, the compiled code, and the per-call budgets it was built with. Built once in the
    /// constructor from restart-class options, and disposed with the engine, which unloads the code.
    /// </summary>
    internal CamusDB.Core.Extensions.Inline.InlineFunctionRuntime InlineFunctions { get; }

    /// <summary>
    /// Loads the principal of a stored object's owner by name and immutable id, or returns null when
    /// that owner is gone (see <see cref="AuthService.TryLoadOwnerPrincipalAsync"/>). The view binder
    /// and the inline trigger runtime use it to run a body with its owner's rights. Null when the
    /// engine has no auth service (no shared node): there is then no principal to switch to.
    /// </summary>
    internal Func<string, string, Task<Principal?>>? OwnerPrincipalResolver { get; }

    /// <summary>
    /// Makes the frame of <paramref name="databaseName"/> on this engine the function scope of the
    /// current flow, and returns it. Called first thing in each entry point that can evaluate an
    /// expression, in the method's synchronous part, so the scope also reaches the caller that later
    /// pulls rows from a returned cursor. The database opener attaches the database to the frame once
    /// it is open (see <see cref="CamusDB.Core.Extensions.ExtensionFunctionScope"/>).
    /// </summary>
    internal CamusDB.Core.Extensions.ExtensionScopeFrame EnterExtensionScope(string? databaseName)
    {
        CamusDB.Core.Extensions.ExtensionScopeFrame frame = ExtensionScopes.For(databaseName);
        CamusDB.Core.Extensions.ExtensionFunctionScope.Enter(frame);
        return frame;
    }

    /// <summary>
    /// True when a request must resolve its schema edition before it runs: its database name names an edition, a
    /// database of the process had a live migration, or the request can be the one that loads its database.
    ///
    /// <para><b>The load.</b> The process notes a migration when a schema installs its edition records
    /// (<see cref="CamusDB.Core.Catalogs.Editions.EditionScope.NoteMigration"/>), and a database that is not open
    /// yet has not installed them. A request that opens such a database on demand decides here, before the
    /// open, so it enters a selection, and the open resolves it against the records that it loads. Without the
    /// selection, the first request after a restart reads the shared schema of a live migration in place of the
    /// previous edition.</para>
    ///
    /// <para><b>The first migration.</b> A migration can commit right after this answered false. The answer is
    /// recorded in <paramref name="tx"/> (<see cref="KvTransaction.StatementEnteredNoEdition"/>), so the statement is
    /// not run on the names of an edition that it did not select.</para>
    ///
    /// <para><b>Cost.</b> Before the first migration of the process, a request on an open database costs two
    /// dictionary reads and a field write here, and resolves nothing.</para>
    /// </summary>
    private bool NeedsEdition(string? databaseName, KvTransaction? tx)
    {
        bool needed = CamusDB.Core.Catalogs.Editions.EditionScope.AnyMigration
            || (databaseName is { } name && (name.Contains(CamusDB.Core.Catalogs.Editions.EditionScope.Separator) || !IsLoaded(name)));

        if (tx is not null)
            tx.StatementEnteredNoEdition = !needed;

        return needed;
    }

    /// <summary>
    /// True when this engine holds the loaded descriptor of the database <paramref name="name"/>, so its edition
    /// records are installed. A name that the registry cache does not hold, or a load that has not ended, gives
    /// false.
    /// </summary>
    private bool IsLoaded(string name) =>
        registryTask.IsCompletedSuccessfully
        && registryTask.Result.TryResolveId(name, out string id)
        && databaseDescriptors.Descriptors.TryGetValue(id, out Nito.AsyncEx.AsyncLazy<DatabaseDescriptor>? lazy)
        && lazy.IsStarted
        && lazy.Task.IsCompletedSuccessfully;

    /// <summary>
    /// Enters the schema edition of a SQL statement in the calling flow: takes the edition off a
    /// <c>database@edition</c> name and enters a selection for the database
    /// (<see cref="CamusDB.Core.Catalogs.Editions.EditionScope.EnterFrame"/>). Returns the ticket without the
    /// edition. Opens nothing: the statement's own open of the database, after its authorization check,
    /// resolves the selection.
    /// </summary>
    private ExecuteSQLTicket EnterEdition(ExecuteSQLTicket ticket)
    {
        if (string.IsNullOrEmpty(ticket.DatabaseName))
            return ticket;

        string name = EnterEdition(ticket.DatabaseName, ticket.TxnState);
        return ReferenceEquals(name, ticket.DatabaseName) ? ticket : ticket.WithDatabaseName(name);
    }

    /// <summary>
    /// Enters the schema edition of a request on <paramref name="databaseName"/> in the calling flow, and returns the
    /// database name without the edition (the same instance when it names none). The SQL statements and the typed
    /// row requests use the same selection, so a transaction that one of them bound to an edition reads the same
    /// catalog in the other, and a request for another edition is refused before it resolves a name.
    /// </summary>
    private string EnterEdition(string databaseName, KvTransaction? tx)
    {
        string name = CamusDB.Core.Catalogs.Editions.EditionScope.SplitDatabaseName(databaseName, options.MaxIdentifierLength, out string? edition);

        CamusDB.Core.Catalogs.Editions.EditionScope.EnterFrame(name, edition, tx, queryActivityService.EditionUse);
        return edition is null ? databaseName : name;
    }

    /// <summary>
    /// The same as <see cref="EnterExtensionScope(string?)"/> for a SQL statement. A statement whose function calls
    /// are checked for <c>EXECUTE</c> gets a frame of its own, which stops the statement when the routines change
    /// after the check (see <see cref="CamusDB.Core.Extensions.ExtensionScopeFrame"/>). Engine work, a superuser,
    /// and an engine with authentication off use the shared frame.
    /// </summary>
    private CamusDB.Core.Extensions.ExtensionScopeFrame EnterStatementExtensionScope(ExecuteSQLTicket ticket)
    {
        if (!options.AuthenticationEnabled || ticket.Principal is not { IsSuperuser: false })
            return EnterExtensionScope(ticket.DatabaseName);

        CamusDB.Core.Extensions.ExtensionScopeFrame frame = ExtensionScopes.ForStatement(ticket.DatabaseName);
        CamusDB.Core.Extensions.ExtensionFunctionScope.Enter(frame);
        return frame;
    }

    /// <summary>
    /// The same as <see cref="EnterExtensionScope(string?)"/> for work that already holds the open
    /// database (background jobs and internal entry points), which attaches it at once.
    /// </summary>
    internal CamusDB.Core.Extensions.ExtensionScopeFrame EnterExtensionScope(DatabaseDescriptor database)
    {
        CamusDB.Core.Extensions.ExtensionScopeFrame frame = ExtensionScopes.For(database.Name);
        frame.Attach(database.Name, database);
        CamusDB.Core.Extensions.ExtensionFunctionScope.Enter(frame);
        return frame;
    }

    public CommandExecutor(
        CommandValidator validator,
        CatalogsManager catalogs,
        ILogger<ICamusDB> logger,
        CamusDBOptions options,
        EmbeddedKahuna? sharedNode = null,
        ISchemaDdlForwarder? schemaDdlForwarder = null,
        DatabaseRegistry? registry = null,
        bool isClusterMode = false,
        IQueryResultCache? cache = null,
        CamusDBOptionsHolder? optionsHolder = null,
        ClusterSettingsService? clusterSettings = null,
        IQueryFragmentTransport? fragmentTransport = null,
        Diagnostics.IClusterActivityTransport? activityTransport = null,
        Storage.DiskSpaceMonitor? diskSpace = null,
        ILogger<KvTransactionsManager>? transactionLogger = null)
    {
        this.validator = validator;
        this.catalogs = catalogs;
        this.logger = logger;
        this.options = optionsHolder?.Current ?? options;
        options = this.options;

        // First, before any background work starts: a node told to load extensions refuses to start
        // without them, and a refusal here leaves nothing half-running.
        Extensions = CamusDB.Core.Extensions.ExtensionLoader.Load(options, logger);
        InlineFunctions = new CamusDB.Core.Extensions.Inline.InlineFunctionRuntime(options, logger);
        ExtensionScopes = new CamusDB.Core.Extensions.ExtensionScopeFrames(Extensions, InlineFunctions, logger);
        this.schemaDdlForwarder = schemaDdlForwarder;
        this.isClusterMode = isClusterMode;
        this.sharedNode = sharedNode;
        this.clusterSettings = clusterSettings;
        resultCache = cache;

        // A node of a cluster sees the writes of the other nodes only through a watch. A standalone node commits every
        // write itself, and its publish gate knows them all.
        if (isClusterMode && cache is Cache.QueryResultCache shared && sharedNode is not null)
        {
            if (options.QueryResultCacheClusterEvictionEnabled)
                cacheWatches = new(shared, new Cache.Cluster.KahunaCacheWatchSource(sharedNode), options, logger);

            shared.JoinCluster(cacheWatches);
        }

        // The host builds the cache before the persisted cluster-settings overlay is published, so
        // its snapshot can be older than the one this engine starts from. Bring it level here; later
        // publishes reach it through ApplyOptions.
        if (optionsHolder is not null)
            cache?.ApplyOptions(options);

        if (registry is not null)
        {
            registryTask = Task.FromResult(registry);
            ownsRegistry = false;
        }
        else
        {
            registryTask = DatabaseRegistry.OpenAsync(sharedNode!, options, isClusterMode);
            ownsRegistry = true;
        }

        // The auth catalog rides the same shared node and _system/ keyspace as the registry.
        if (sharedNode is not null)
        {
            authCatalogTask = AuthCatalog.OpenAsync(sharedNode, options, isClusterMode);
            authService = new AuthService(authCatalogTask, options);
            backupManager = new BackupManager(sharedNode, logger);
        }

        DiskSpace = diskSpace ?? new Storage.DiskSpaceMonitor(options.DataDirectory, logger);

        databaseDescriptors = new();
        statisticsManager = new(logger);
        databaseOpener = new(
            this, 
            databaseDescriptors, 
            catalogs, 
            logger, 
            options, 
            sharedNode, 
            registryTask, 
            isClusterMode, 
            cache,
            statisticsManager.EvictTableStats,
            DiskSpace,
            transactionLogger
        );
        databaseCloser = new(databaseDescriptors, logger);
        databaseEvictor = new(databaseDescriptors, statisticsManager, logger, options.DatabaseIdleEvictionMs);

        // Started here rather than alongside the KV-backed schedulers: eviction reads nothing but this
        // engine's own descriptor cache, so it has no registry or partition-readiness to wait for.
        databaseEvictor.Start();

        // Repairs a node whose in-memory schema silently fell behind the durable checkpoint —
        // committed schema deltas are delivered exactly once, so one that commits while a database
        // is unopened (or inside the open-time load-to-register gap) never reaches this node's
        // catalog. Cluster mode only: a standalone node applies its own deltas in-process and
        // cannot fall behind its own checkpoint.
        schemaFreshnessSweeper = new(
            databaseDescriptors, catalogs, logger,
            options.SchemaFreshnessCheckIntervalMs,
            options.UnhostedControlLogProbeIntervalMs);
        if (isClusterMode)
            schemaFreshnessSweeper.Start();

        // Finishes a staged schema change whose driver died and whose record the leader election did
        // not reach: the election fired before this node opened the database, or before the record
        // was visible here, or the resume failed on a transient. Runs in both modes; a standalone
        // node is its own schema leader.
        // The same sweep ends a transactional change set whose committing transaction left it pending.
        changeSetResolver = new CamusDB.Core.Catalogs.Transactional.PendingChangeSetResolver(
            new CamusDB.Core.Catalogs.Transactional.ChangeSetCommitter(catalogs, logger), logger);
        // The allocator is the single binding to Kahuna's sequencer. Built here, ahead of every component
        // that captures it.
        sequenceAllocator = new Storage.Kv.SequenceAllocator(options);
        // The same sweep also does the work of published change sets that a crash left behind.
        databaseDroper = new(databaseDescriptors, logger, options);
        deferredPurges = new(databaseDroper, sequenceAllocator, logger);
        // The same sweep repairs the schema checkpoint of a node that could not write it and ends its
        // degraded state, so the node accepts schema changes again without a restart.
        coordinatorJobSweeper = new(databaseDescriptors, databaseOpener.ResumeCoordinator, logger, options.CoordinatorJobSweepIntervalMs, changeSetResolver, deferredPurges, catalogs);
        coordinatorJobSweeper.Start();
        databaseCreator = new(logger);
        indexUsage = new Diagnostics.IndexUsageRegistry(options);
        tableOpener = new(catalogs, logger, indexUsage, statisticsManager);
        tableCreator = new(catalogs, logger, options);
        tableIndexAlterer = new(catalogs, logger);
        tableConstraintAlterer = new(logger);
        // The trigger runtime only keeps this reference; it reaches the executor's statement entry
        // points when a trigger runs SQL, long after construction ends.
        Extensions.TriggerRuntime triggerRuntime = new(this);
        rowInserter = new(logger, tableOpener, triggerRuntime);
        rowUpdater = new(logger, tableOpener, statisticsManager, triggerRuntime);
        tableDropper = new(catalogs, statisticsManager, logger, deferredPurges);
        rowDeleter = new(logger, tableOpener, statisticsManager, triggerRuntime);
        queryExecutor = new(logger, options, statisticsManager, fragmentTransport);
        // Reserves a statement's sequence values through the allocator before the statement runs. Built
        // here, ahead of every component that captures it.
        sequenceBinder = new Controllers.Functions.SequenceStatementBinder(sequenceAllocator);
        // Built after the binder: an added column's sequence default draws one value per existing row.
        tableColumnAlterer = new(catalogs, logger, sequenceBinder);
        sqlExecutor = new(sequenceBinder);
        schemaQuerier = new(catalogs, logger, options, sequenceAllocator);
        // The owner resolver is what turns a recorded owner into enforceable definer's rights. Null
        // when the engine has no auth service (no shared node), in which case there is no principal to
        // swap to and every view binds as the caller — the same as authentication being off.
        OwnerPrincipalResolver = authService is null
            ? null
            : (ownerName, ownerId) => authService.TryLoadOwnerPrincipalAsync(ownerName, ownerId);
        queryBinder = new QueryBinder(tableOpener, OwnerPrincipalResolver);
        SubqueryQueryExecutor subqueryQueryExecutor = new(queryExecutor);
        ExistsSubqueryExecutor existsSubqueryExecutor = new(subqueryQueryExecutor);
        SubqueryScopeAnalyzer subqueryScopeAnalyzer = new(queryBinder);
        subqueryRewriter = new SubqueryRewriter(
            new ScalarSubqueryExecutor(subqueryQueryExecutor),
            new InSubqueryExecutor(subqueryQueryExecutor, statisticsManager),
            existsSubqueryExecutor,
            subqueryScopeAnalyzer
        );
        existsSubqueryPreparer = new ExistsSubqueryPreparer(existsSubqueryExecutor, subqueryQueryExecutor, queryBinder, subqueryScopeAnalyzer);
        semiJoinAnalyzer = new SemiJoinAnalyzer(tableOpener);
        // The pipeline holds the rewriter and the rewriter's executors run nested SELECTs through the
        // pipeline, so the subquery executor receives it after both exist.
        SelectBindPipeline selectBindPipeline = new(semiJoinAnalyzer, subqueryRewriter, queryBinder, existsSubqueryPreparer);
        subqueryQueryExecutor.AttachBindPipeline(selectBindPipeline);
        explainExecutor = new ExplainExecutor(selectBindPipeline, queryExecutor, options, statisticsManager);
        tableAnalyzer = new TableAnalyzer(statisticsManager, options);

        // Observing the embedded Kommander/Kahuna meters costs nothing while no instrument fires, and
        // the listener replays instruments published before it started, so it can be built here
        // regardless of how far along the shared node is.
        if (options.EngineMetricsEnabled)
            engineMetrics = new Diagnostics.EngineMetricsCollector();

        statementRecorder = new Diagnostics.StatementRecorder(options);

        sqlParserCache = new SQLParser.SqlParserCache(
            logger,
            options.SqlParserCacheTtlSeconds,
            options.SqlParserCacheMaxEntries,
            options.SqlParserCacheSweepSeconds,
            options.SqlParserCacheMaxBytes);

        // The statement kind comes from the statement's own parse, so reading the list parses nothing.
        queryActivity = new Diagnostics.QueryActivityRegistry(
            options,
            () => sharedNode?.Raft.GetLocalEndpoint() ?? "");

        // Standalone Raft lists quorum witnesses as nodes; they serve no statements, so a standalone
        // engine has no peers to ask. A node that is not in cluster mode has only those phantom witnesses,
        // also under an executor in cluster mode.
        queryActivityService = new Diagnostics.QueryActivityService(
            queryActivity,
            activityTransport,
            () => isClusterMode && sharedNode is { IsClusterMode: true } ? PeerEndpoints(sharedNode) : [],
            indexUsage,
            options);

        // The storage sessions this node holds for transactions of a client node that is gone; the registry
        // names their database once it has loaded.
        if (sharedNode is not null)
            queryActivityService.AttachStorageSessions(
                sharedNode.Kahuna,
                id => registryTask.IsCompletedSuccessfully ? registryTask.Result.GetById(id)?.Name : null);

        // Built here rather than earlier because it names the openers, and DatabaseOpener is itself
        // constructed with a back-reference to this half-built executor — so the collaborators it
        // carries only all exist by this point.
        executorContext = new ExecutorContext(
            logger,
            sharedNode,
            registryTask,
            databaseOpener,
            tableOpener,
            statisticsManager,
            validator,
            isClusterMode,
            Extensions,
            ExtensionScopes,
            deferredPurges
        );

        metadataDiscovery = new Controllers.Maintenance.MetadataDiscoveryService(executorContext, options);
        startupRecovery = new Controllers.Maintenance.StartupRecoveryService(executorContext, catalogs, databaseDroper);
        // Constructed here, ahead of every component that captures it, even though its loops do not
        // start until the end of this constructor. A collaborator captured before it is assigned would
        // be captured as null and fail much later, far from the mistake.
        if (sharedNode is not null)
            backgroundSchedulers = new Controllers.Maintenance.BackgroundSchedulerHost(
                executorContext,
                options,
                tableAnalyzer,
                databaseDroper,
                rowDeleter,
                startupRecovery,
                metadataDiscovery,
                // Resolved per call, not captured: the host wires its probe onto this executor after
                // construction, so reading it now would freeze the answer at "no load forever".
                () => ForegroundLoadProbe?.Invoke() ?? 0,
                OpenDatabases
            );

        databaseLifecycle = new DatabaseLifecycleService(
            executorContext,
            options,
            catalogs,
            databaseCreator,
            databaseCloser,
            databaseDroper,
            databaseDescriptors,
            startupRecovery
        );
        ddlForwarding = new Controllers.DDL.DdlForwardingCoordinator(
            schemaDdlForwarder,
            isClusterMode,
            // The forwarding node's read-your-writes fallback when it does not host the schema
            // partition: the committed delta never reaches it through Raft, so it reloads the
            // checkpoint the leader persisted before answering. No cooldown: this probe runs once per
            // forwarded statement, not per miss.
            reconcileSchema: database => catalogs.ReconcileSchemaFreshnessAsync(database, cooldownMs: 0));

        // A change built by code with no statement-level forward (view DDL, a materialized view's
        // relations and refresh, table settings) goes to the schema leader through the same retries.
        if (isClusterMode)
        {
            Controllers.DDL.DdlForwardingCoordinator forwarding = ddlForwarding;
            catalogs.SetSchemaChangeForwarder((database, entry) => forwarding.TryForwardSchemaEntryAsync(database, entry));
        }
        sequenceDdl = new Controllers.DDL.SequenceDdlService(executorContext, catalogs, sequenceAllocator, deferredPurges);
        schemaDdl = new Controllers.DDL.SchemaDdlService(
            executorContext,
            options,
            catalogs,
            ddlForwarding,
            tableCreator,
            sequenceDdl,
            tableColumnAlterer,
            tableIndexAlterer,
            tableConstraintAlterer,
            commentSetter,
            tableDropper,
            queryExecutor,
            sqlParserCache
        );
        tableSettings = new Controllers.DDL.TableSettingsService(executorContext, options, catalogs);
        statementAuthorizer = new Controllers.Auth.StatementAuthorizer(executorContext, options);
        userAdmin = new Controllers.Auth.UserAdminService(executorContext, options, catalogs, authCatalogTask, authService);
        selectExecutor = new Controllers.Queries.SelectStatementExecutor(
            executorContext,
            options,
            catalogs,
            queryExecutor,
            schemaQuerier,
            queryBinder,
            subqueryRewriter,
            existsSubqueryPreparer,
            selectBindPipeline,
            explainExecutor,
            tableAnalyzer,
            semiJoinAnalyzer,
            selectQueryCreator,
            sqlExecutor,
            sqlParserCache,
            statementAuthorizer,
            userAdmin,
            backgroundSchedulers,
            clusterSettings,
            engineMetrics,
            sequenceBinder,
            statementRecorder,
            indexUsage,
            queryActivityService
        );
        ctasExecutor = new Controllers.DDL.CreateTableAsSelectExecutor(
            executorContext,
            catalogs,
            schemaDdl,
            ddlForwarding,
            selectExecutor,
            tableCreator,
            tableIndexAlterer,
            queryExecutor,
            rowInserter,
            rowInsertSelector,
            sequenceBinder
        );
        rowCommands = new Controllers.DML.RowCommandService(
            executorContext, rowInserter, rowUpdater, rowDeleter, queryExecutor, sequenceBinder);
        queryActivityService.EditionUse.AttachLogger(logger);
        EditionLifecycle = new Controllers.DDL.EditionLifecycleService(executorContext, catalogs, schemaDdl, sequenceDdl, sqlParserCache, queryActivityService, BuildViewSourceAsync);
        serverLevelDispatcher = new Controllers.ServerLevelStatementDispatcher(
            executorContext, sqlExecutor, databaseLifecycle, schemaDdl, userAdmin, clusterSettings,
            queryActivityService, statementAuthorizer, EditionLifecycle);
        ddlDispatcher = new Controllers.DDL.DdlStatementDispatcher(
            executorContext,
            catalogs,
            sqlExecutor,
            sqlParserCache,
            statementAuthorizer,
            userAdmin,
            serverLevelDispatcher,
            databaseLifecycle,
            schemaDdl,
            tableSettings,
            ddlForwarding,
            ctasExecutor,
            queryExecutor,
            tableCreator,
            tableColumnAlterer,
            tableIndexAlterer,
            tableDropper,
            rowDeleter,
            viewCreator,
            matViewCreator,
            matViewRefresher,
            sequenceDdl,
            authService,
            clusterSettings,
            EditionLifecycle
        );
        nonQueryDispatcher = new Controllers.DML.NonQueryStatementDispatcher(
            executorContext,
            catalogs,
            sqlExecutor,
            sqlParserCache,
            statementAuthorizer,
            ddlDispatcher,
            serverLevelDispatcher,
            selectExecutor,
            ctasExecutor,
            schemaDdl,
            databaseLifecycle,
            userAdmin,
            rowInserter,
            rowUpdater,
            rowDeleter,
            rowInsertSelector,
            queryExecutor,
            subqueryRewriter,
            selectBindPipeline,
            matViewRefresher,
            sequenceBinder
        );
        // The query entry point times the statement itself, so this calls the dispatcher directly
        // rather than ExecuteNonSQLQuery, which would record it in the slow query log a second time.
        // Routing advice is still recorded, as ExecuteNonSQLQuery records it.
        selectExecutor.WriteReturningHandler = async ticket =>
        {
            ExecuteNonSQLResult result = await nonQueryDispatcher.ExecuteNonSQLQuery(this, ticket).ConfigureAwait(false);
            if (ticket.RetryableAborts is not { HasAbort: true })
                RecordRoutingForNonQuery(ticket, result);
            return result;
        };

        // Keep every branch's snapshot-floor hold alive for as long as the branch exists. The
        // registry is opened asynchronously, so defer the start until it is ready; the loops
        // themselves elect a single sweeping node by registry-partition leadership.
        if (backgroundSchedulers is not null && sharedNode is not null)
        {
            backgroundSchedulers.Start(this, sharedNode);
        }

        // Subscribed last, after every component the fan-out touches exists. The callback runs
        // inline under the holder's publish lock, so it must stay cheap: swap references, nothing
        // more.
        if (optionsHolder is not null)
            optionsSubscription = optionsHolder.Subscribe(ApplyOptions);
    }

    /// <summary>
    /// Fans a newly published configuration snapshot out to this engine: the executor's own field,
    /// the controllers that captured the record at construction, and every open database (which
    /// forwards to its transactions manager and opened table stores). Reference assignment is
    /// atomic and each read site pins its snapshot once per operation, so an in-flight statement
    /// keeps the configuration it started with and the change takes effect at the next boundary.
    ///
    /// <para>Components deliberately not reached here hold restart-class settings only — their
    /// values are baked into something built once (the embedded node, the auth service's KDF
    /// throttle, the metrics collector) and honestly require a restart, which is what their
    /// <see cref="Config.ConfigSettingAttribute"/> classification declares. The background loops
    /// are fanned out through
    /// <see cref="Controllers.Maintenance.BackgroundSchedulerHost.ApplyOptions"/>, which documents
    /// the one loop it deliberately does not re-tune.</para>
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next)
    {
        options = next;

        validator.ApplyOptions(next);
        queryExecutor.ApplyOptions(next);
        schemaQuerier.ApplyOptions(next);
        tableCreator.ApplyOptions(next);
        tableAnalyzer.ApplyOptions(next);
        databaseOpener.ApplyOptions(next);
        databaseDroper.ApplyOptions(next);
        metadataDiscovery.ApplyOptions(next);
        databaseLifecycle.ApplyOptions(next);
        schemaDdl.ApplyOptions(next);
        tableSettings.ApplyOptions(next);
        statementAuthorizer.ApplyOptions(next);
        userAdmin.ApplyOptions(next);
        selectExecutor.ApplyOptions(next);
        statementRecorder.ApplyOptions(next);
        indexUsage.ApplyOptions(next);
        queryActivity.ApplyOptions(next);
        queryActivityService.ApplyOptions(next);
        sequenceAllocator.ApplyOptions(next);

        backgroundSchedulers?.ApplyOptions(next);

        // The result cache is built by the host from the boot options, so without this forward it
        // would keep the boot TTL, caps and sweep interval for life.
        resultCache?.ApplyOptions(next);

        // The parser cache latched its TTL/cap/sweep cadence at construction; retune swaps them and
        // trims an over-cap population immediately.
        sqlParserCache.Retune(
            next.SqlParserCacheTtlSeconds,
            next.SqlParserCacheMaxEntries,
            next.SqlParserCacheSweepSeconds,
            next.SqlParserCacheMaxBytes
        );

        // The compiled-regex cache keys entries by match timeout, so a timeout change strands the
        // old entries as unreachable garbage that still counts against the cap — drop them.
        RegexMatcher.EvictEntriesCompiledUnderOtherTimeouts(next.RegexMatchTimeoutMs);

        foreach (KeyValuePair<string, Nito.AsyncEx.AsyncLazy<DatabaseDescriptor>> database in databaseDescriptors.Descriptors)
        {
            // IsStarted first: reading AsyncLazy.Task starts the factory, and a configuration swap
            // must never force-open a database nothing has asked for.
            if (database.Value.IsStarted && database.Value.Task.IsCompletedSuccessfully)
                database.Value.Task.Result.ApplyOptions(next);
        }
    }



    /// <summary>
    /// Test-only seam: attempts to release every descriptor idle for at least
    /// <paramref name="idleWindowMs"/>, returning how many were released. Drives the eviction path
    /// deterministically; the periodic sweep that will call it on a timer is configuration-driven.
    /// </summary>
    internal int EvictIdleDatabasesForTests(long idleWindowMs) => databaseEvictor.EvictIdle(idleWindowMs);

    /// <summary>The UPDATE controller, so a test can install its interleaving hook.</summary>
    internal RowUpdater RowUpdaterForTests => rowUpdater;

    /// <summary>Test-only access to the authentication service, for its key-derivation slots.</summary>
    internal AuthService AuthServiceForTests => RequireAuthService();

    /// <summary>The DELETE controller, so a test can install its interleaving hook.</summary>
    internal RowDeleter RowDeleterForTests => rowDeleter;

    /// <summary>Test-only access to the query executor, for its row-locking interleaving hook.</summary>
    internal QueryExecutor QueryExecutorForTests => queryExecutor;

    /// <summary>The INSERT … SELECT controller, so a test can install its interleaving hook.</summary>
    internal RowInsertSelector RowInsertSelectorForTests => rowInsertSelector;

    /// <summary>
    /// Test-only seam: runs one schema freshness sweep over every open database and returns how
    /// many stale schemas were repaired. Drives the sweep deterministically instead of waiting out
    /// the configured timer tick.
    /// </summary>
    internal Task<int> SweepSchemaFreshnessForTests() => schemaFreshnessSweeper.SweepOnceAsync();

    /// <summary>
    /// Test-only seam: the engine's own freshness sweeper, so a test can watch its timer-driven sweeps
    /// and dispose it on its own. Disposing it twice is safe, so the engine's disposal still runs after.
    /// </summary>
    internal SchemaFreshnessSweeper SchemaFreshnessSweeperForTests => schemaFreshnessSweeper;

    /// <summary>
    /// Test-only seam: runs one coordinator job sweep over every open database this node leads and
    /// returns how many databases were swept, driving the sweep instead of waiting out its timer.
    /// </summary>
    internal Task<int> SweepCoordinatorJobsForTests() => coordinatorJobSweeper.SweepOnceAsync();

    /// <summary>
    /// Test-only seam: resolves the pending change set of <paramref name="database"/> at once, without the
    /// resolver's wait. Returns true for a publish, false for an abort, null when nothing was decided.
    /// </summary>
    internal Task<bool?> ResolvePendingChangeSetForTests(DatabaseDescriptor database)
        => changeSetResolver.ResolveAsync(database, force: true);

    /// <summary>
    /// Test-only seam: the runner that removes the data of published change sets, so a test can stop its
    /// run after a publish (<see cref="DeferredPurgeRunner.TestSkipRunsAfterPublish"/>) and drive a sweep
    /// run (<see cref="DeferredPurgeRunner.RunDueAsync"/>) by hand.
    /// </summary>
    internal DeferredPurgeRunner DeferredPurgesForTests => deferredPurges;

    /// <summary>
    /// Test-only seam: the coordinator that the sweep and the leader callback resume jobs with, so a test
    /// can deliver a job that was read earlier, as a sweep that was slow between its scan and its work does.
    /// </summary>
    internal SchemaChangeCoordinator ResumeCoordinatorForTests => databaseOpener.ResumeCoordinator;

    /// <summary>The engine's catalogs; tests look at the records they keep.</summary>
    internal CatalogsManager CatalogsForTests => catalogs;

    /// <summary>
    /// Test-only seam: attempts to release one database and reports why it was or was not released, so
    /// a test can assert on the reason a busy database was spared rather than only on the count.
    /// </summary>
    internal DatabaseEvictionOutcome TryEvictDatabaseForTests(string id, long idleWindowMs)
        => databaseEvictor.TryEvict(id, idleWindowMs);

    /// <summary>
    /// Test-only seam: forces one auto-analyze sweep (after the deferred renewer start completes) and
    /// returns the number of tables analyzed, so a test can drive it deterministically instead of
    /// waiting for the timer. Requires <see cref="CamusDBOptions.AutoAnalyzeEnabled"/> to be set.
    /// </summary>
    internal Task<int> RunAutoAnalyzeForTestsAsync()
        => backgroundSchedulers is null ? Task.FromResult(0) : backgroundSchedulers.RunAutoAnalyzeSweepAsync();

    /// <summary>
    /// Test-only seam: forces one row-level TTL sweep and returns the number of rows deleted, so a test
    /// can drive it deterministically instead of waiting out a tick and a table's cron cadence.
    /// Requires <see cref="CamusDBOptions.TtlEnabled"/> to be set.
    /// </summary>
    internal Task<long> RunTtlSweepForTestsAsync()
        => backgroundSchedulers is null ? Task.FromResult(0L) : backgroundSchedulers.RunTtlSweepAsync();

    /// <summary>
    /// Test-only seam: runs the TTL delete path against an explicit candidate list, so a test can
    /// present the exact state the sweep is in between its scan and its delete — including a candidate
    /// whose expiry was extended in that window — without depending on timing.
    /// </summary>
    internal async Task<(int deleted, int skipped)> DeleteExpiredRowsForTestsAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        IReadOnlyList<ObjectIdValue> rowIds,
        string expirationColumn,
        long cutoffEpochMs)
    {
        KvTransaction tx = await database.Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite).ConfigureAwait(false);

        try
        {
            Controllers.Queries.SelectStatementExecutor.PinForWrite(database, table, tx, database.WriteShape.Current);

            (int deleted, int skipped) = await rowDeleter.DeleteExpiredRowsAsync(
                table, tx, rowIds, expirationColumn, cutoffEpochMs).ConfigureAwait(false);

            await database.Transactions.CommitAsync(tx).ConfigureAwait(false);
            return (deleted, skipped);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Test-only seam: the table ids that currently have TTL run metadata in a database, so a test can
    /// assert that abandoned records are actually reclaimed rather than merely unreferenced.
    /// </summary>
    internal Task<IReadOnlyList<string>> ListTtlRunTableIdsForTestsAsync(string dbId)
        => backgroundSchedulers is null
            ? Task.FromResult<IReadOnlyList<string>>([])
            : backgroundSchedulers.ListTtlRunTableIdsAsync(dbId);

    /// <summary>Test-only seam: cumulative TTL counters for this node.</summary>
    internal (long expired, long skipped, long failed, long spans, long runs) TtlCountersForTests()
        => backgroundSchedulers?.TtlCounters() ?? (0, 0, 0, 0, 0);

    /// <summary>Test-only seam: the most TTL spans this node has had in flight at once.</summary>
    internal int TtlPeakConcurrentSpansForTests() => backgroundSchedulers?.TtlPeakConcurrentSpans() ?? 0;

    /// <summary>
    /// Test-only seam: fails the TTL delete for any chunk the predicate selects, so a test can observe
    /// what the checkpoint does when a delete does not commit. See
    /// <c>TtlSpanSweeper.DeleteChunkFaultInjector</c> for why this cannot be provoked any other way.
    /// </summary>
    internal Task SetTtlDeleteFaultInjectorForTestsAsync(Func<IReadOnlyList<ObjectIdValue>, bool>? injector)
        => backgroundSchedulers is null
            ? Task.CompletedTask
            : backgroundSchedulers.SetTtlDeleteFaultInjectorAsync(injector);

    /// <summary>
    /// Test-only seam: runs the throttled background analyzer directly against one table, with an
    /// optional pacer, so a test can drive the rate of the scan without going through leader election.
    /// </summary>
    internal Task RunBackgroundAnalyzeForTestsAsync(
        DatabaseDescriptor database, TableDescriptor table, Controllers.AutoAnalyzePacer? pacer, CancellationToken cancellationToken)
        => tableAnalyzer.AnalyzeBackgroundAsync(
            database, table, default, stillOwner: null, stillEnabled: null, pacer: pacer, cancellationToken: cancellationToken);

    /// <summary>
    /// Test-only seam: runs the background analyzer against a table with the <b>real</b> registry
    /// leadership ownership check wired in (the same one the scheduler uses), opening the database and
    /// table on this node first. Lets a cluster test start an analyze on the current owner, revoke its
    /// leadership mid-scan, and observe that it aborts without publishing.
    /// </summary>
    internal async Task RunBackgroundAnalyzeWithOwnershipForTestsAsync(
        string databaseName, string tableName, CancellationToken cancellationToken)
    {
        DatabaseDescriptor database = await databaseOpener.Open(databaseName).ConfigureAwait(false);
        TableDescriptor table = await tableOpener.Open(database, tableName).ConfigureAwait(false);
        DatabaseRegistry registry = await registryTask.ConfigureAwait(false);

        await tableAnalyzer.AnalyzeBackgroundAsync(
            database, table, default,
            stillOwner: c => sharedNode!.AmILeaderForKeyAsync(registry.RegistryBucket, c),
            stillEnabled: null,
            pacer: null,
            cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Test-only seam: voluntarily steps this node down from leadership of the registry-bucket
    /// partition (the key that gates auto-analyze ownership), so an in-flight owned analyze observes
    /// the loss and aborts. The node stays online as a follower, so snapshot reads keep working.
    /// </summary>
    internal async Task StepDownAutoAnalyzeLeadershipForTestsAsync()
    {
        DatabaseRegistry registry = await registryTask.ConfigureAwait(false);
        await sharedNode!.StepDownForKeyAsync(registry.RegistryBucket).ConfigureAwait(false);
    }

    /// <summary>
    /// Test-only seam: forces one orphan-reclamation sweep after the deferred renewer/reclaimer start
    /// completes, and returns the number of orphans reclaimed. Lets a test drive the GC deterministically
    /// (with a tiny <see cref="CamusDBOptions.OrphanRetentionMs"/>) instead of waiting for the timer.
    /// </summary>
    /// <remarks>
    /// <para><b>Waits for the node to finish starting before sweeping.</b> The sweep is gated on this
    /// node leading the registry partition, and that check answers <c>false</c> <em>immediately</em>
    /// — without its usual wait for an election — while the Raft manager is still initializing. The
    /// sweep then returns 0, which a caller cannot tell apart from "nothing was due". Everything
    /// before this point is reachable without the node being started: the orphan record is written and
    /// read through ordinary KV paths.</para>
    ///
    /// <para>Nothing is needed for the election itself, which the leadership check already waits out.
    /// The background sweep needs neither, because it runs on an interval and tries again next tick.</para>
    /// </remarks>
    internal Task<int> RunOrphanReclaimForTestsAsync()
        => backgroundSchedulers is null ? Task.FromResult(0) : backgroundSchedulers.RunOrphanReclaimAsync();

    /// <summary>
    /// Forces one check of the edition deadlines (<see cref="Controllers.DDL.EditionDeadlineWatcher"/>) and returns
    /// the number of previous editions it closed. <paramref name="now"/> replaces the clock of each database. For
    /// tests.
    /// </summary>
    internal Task<int> RunEditionDeadlinePassAsync(Kommander.Time.HLCTimestamp? now = null, CancellationToken ct = default)
        => backgroundSchedulers is null ? Task.FromResult(0) : backgroundSchedulers.RunEditionDeadlinePassAsync(now, ct);

    /// <summary>
    /// Test hook: runs one removal pass of the database aliases whose deadline passed, and returns the number
    /// removed. Only the leader of the registry partition removes aliases. <paramref name="now"/> replaces the clock.
    /// </summary>
    internal Task<int> RunDatabaseAliasPassAsync(Kommander.Time.HLCTimestamp? now = null, CancellationToken ct = default)
        => backgroundSchedulers is null ? Task.FromResult(0) : backgroundSchedulers.RunDatabaseAliasPassAsync(now, ct);

    /// <summary>The databases whose load ended on this engine. A load that has not ended or that failed is left out.</summary>
    private IEnumerable<DatabaseDescriptor> OpenDatabases()
    {
        foreach (Nito.AsyncEx.AsyncLazy<DatabaseDescriptor> lazy in databaseDescriptors.Descriptors.Values)
        {
            if (lazy.IsStarted && lazy.Task.IsCompletedSuccessfully)
                yield return lazy.Task.Result;
        }
    }

    /// <summary>
    /// Clears this node's crash remnants: stale drop-intent markers, interrupted <c>DROP DATABASE</c>
    /// keyspace purges, and orphan branch metadata namespaces. Runs on startup ahead of the reclaimer;
    /// reachable here because tests invoke the production scrub path directly rather than
    /// reimplementing the same logic inline.
    /// </summary>
    internal Task ScrubOrphanBranchNamespacesAsync(EmbeddedKahuna node, DatabaseRegistry registry)
        => startupRecovery.ScrubOrphanBranchNamespacesAsync(node, registry);

    #region database

    public Task<DatabaseDescriptor> CreateDatabase(CreateDatabaseTicket ticket)
        => databaseLifecycle.CreateDatabase(ticket);

    public Task<DatabaseDescriptor> OpenDatabase(string database, bool recoveryMode = false)
        => databaseLifecycle.OpenDatabase(database, recoveryMode);


    public Task CloseDatabase(CloseDatabaseTicket ticket)
        => databaseLifecycle.CloseDatabase(ticket);

    public Task DropDatabase(DropDatabaseTicket ticket)
        => databaseLifecycle.DropDatabase(ticket);

    /// <summary>
    /// Recovers an orphaned (deferred-dropped) root database by re-attaching a name to its preserved
    /// id and opening it against the retained keyspace.
    /// </summary>
    public Task<DatabaseDescriptor> RelinkDatabase(RelinkDatabaseTicket ticket)
        => databaseLifecycle.RelinkDatabase(ticket);

    public Task RenameDatabase(RenameDatabaseTicket ticket)
        => databaseLifecycle.RenameDatabase(ticket);

    #endregion

    #region DDL

    /// <summary>
    /// Executes a parsed DDL statement, routing it to the service that owns it, and times it for the
    /// slow query log.
    ///
    /// <para>Unlike a query, a DDL statement returns no cursor and is finished when this call
    /// returns, so the whole call is the duration. Schema DDL is often the slowest thing a node
    /// does — a backfill, a replicated schema change waiting on acks — which is precisely why it is
    /// recorded.</para>
    /// </summary>
    public async Task<ExecuteDDLSQLResult> ExecuteDDLSQL(ExecuteSQLTicket ticket)
    {
        // Schema DDL binds to the newest edition, whatever edition the request names. A malformed name is
        // still refused.
        if (ticket.DatabaseName is { } named && named.Contains(CamusDB.Core.Catalogs.Editions.EditionScope.Separator))
            ticket = ticket.WithDatabaseName(CamusDB.Core.Catalogs.Editions.EditionScope.SplitDatabaseName(named, options.MaxIdentifierLength, out _));
        CamusDB.Core.Catalogs.Editions.EditionScope.Suppress();

        EnterStatementExtensionScope(ticket);

        // For the length of this statement, a transaction with schema changes reads its private schema.
        CamusDB.Core.Catalogs.Transactional.TransactionSchemaScope.EnterStatement(ticket.TxnState);

        // The time limit of the statement, which the DDL dispatcher takes off again for every schema
        // statement except CREATE TABLE … AS (see StatementDeadline.Suspend).
        StatementDeadline? deadline = StatementDeadline.Begin(options.StatementTimeoutMs, out bool ownsDeadline);

        try
        {
            // Listed for SHOW QUERIES, but not cancellable: schema DDL ignores the read token, so the
            // ticket keeps the transport's own.
            Diagnostics.QueryActivityEntry? activity = queryActivity.Begin(ticket, cancellable: false, executing: true);

            if (activity is null)
                return await ExecuteDDLSQLTimed(ticket, activity: null).ConfigureAwait(false);

            try
            {
                return await ExecuteDDLSQLTimed(ticket, activity).ConfigureAwait(false);
            }
            finally
            {
                activity.End();
            }
        }
        finally
        {
            if (ownsDeadline)
                deadline!.End();
        }
    }

    private async Task<ExecuteDDLSQLResult> ExecuteDDLSQLTimed(ExecuteSQLTicket ticket, Diagnostics.QueryActivityEntry? activity)
    {
        Diagnostics.StatementRecording? recording = statementRecorder.Begin(ticket.Sql, ticket.DatabaseName, ticket.Principal?.UserName);

        if (recording is null)
            return await ddlDispatcher.ExecuteDDLSQL(this, ticket, activity).ConfigureAwait(false);

        recording.Describe(SafeParse(ticket.Sql));

        try
        {
            ExecuteDDLSQLResult result = await ddlDispatcher
                .ExecuteDDLSQL(this, ticket.WithProbe(recording.Probe), activity).ConfigureAwait(false);

            recording.Finish(result.ModifiedRows, Diagnostics.SlowQueryOutcome.Completed);
            return result;
        }
        catch (Exception exception)
        {
            recording.FinishFailed(exception);
            throw;
        }
    }

    /// <summary>
    /// The statement's parsed root for the slow query log and statement statistics, or null when it
    /// cannot be parsed.
    ///
    /// <para>It re-parses through the same cache the dispatcher below will use, so the cost is a
    /// dictionary lookup rather than a second parse, and it returns the very tree the dispatcher will
    /// run — which is what lets statement statistics cache the statement's shape on that tree. A parse
    /// failure here is swallowed: the dispatcher is about to raise the real error with the real
    /// message, and a diagnostic that changed which exception a caller sees would be worse than an
    /// entry labelled <c>unknown</c>.</para>
    /// </summary>
    private NodeAst? SafeParse(string sql)
    {
        try
        {
            return ParseSql(sql);
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>
    /// Executes a SQL statement that returns no rows. Schema DDL is accepted here too and forwarded,
    /// so a client that routes every non-SELECT statement to this endpoint is never told a supported
    /// statement is unknown.
    ///
    /// <para>When <see cref="ExecuteSQLTicket.RetryableAborts"/> is set, a retryable Kahuna abort may
    /// come back recorded there instead of thrown. The result is then meaningless, and the caller that
    /// created the sink must test it before it reads the result or commits.</para>
    /// </summary>
    public async Task<ExecuteNonSQLResult> ExecuteNonSQLQuery(ExecuteSQLTicket ticket)
    {
        // A write reads the catalog of the edition its request names, in this frame and below.
        if (NeedsEdition(ticket.DatabaseName, ticket.TxnState))
            ticket = EnterEdition(ticket);

        EnterStatementExtensionScope(ticket);

        // For the length of this statement, a transaction with schema changes reads its private schema.
        CamusDB.Core.Catalogs.Transactional.TransactionSchemaScope.EnterStatement(ticket.TxnState);

        // The time limit of the statement. A write ignores the read token, so the deadline never fires
        // it: the write checks the deadline at each row and in each inline call it makes, and fails
        // like any other failed write. The SQL of a trigger or a procedure inherits the outer deadline.
        StatementDeadline? deadline = StatementDeadline.Begin(options.StatementTimeoutMs, out bool ownsDeadline);

        try
        {
            // Listed for SHOW QUERIES, but not cancellable: a write ignores the read token once its first
            // mutation lands, so the ticket keeps the transport's own.
            Diagnostics.QueryActivityEntry? activity = queryActivity.Begin(ticket, cancellable: false, executing: true);

            if (activity is null)
                return WithEditionNotice(await ExecuteNonSQLQueryTimed(ticket, activity: null).ConfigureAwait(false));

            try
            {
                return WithEditionNotice(await ExecuteNonSQLQueryTimed(ticket, activity).ConfigureAwait(false));
            }
            finally
            {
                activity.End();
            }
        }
        finally
        {
            if (ownsDeadline)
                deadline!.End();
        }
    }

    /// <summary>
    /// Adds to the warning of <paramref name="result"/> the deadline note of the edition selection of this statement
    /// (<see cref="CamusDB.Core.Catalogs.Editions.EditionSelection.DeadlineNoticeText"/>): a client that still uses the
    /// previous edition learns when that edition stops taking requests. The selection was entered in the frame of
    /// <see cref="ExecuteNonSQLQuery"/>, so it is still the current one here.
    /// </summary>
    private static ExecuteNonSQLResult WithEditionNotice(ExecuteNonSQLResult result)
    {
        if (CamusDB.Core.Catalogs.Editions.EditionScope.Current?.DeadlineNoticeText is not { } notice)
            return result;

        string warning = result.Warning is null ? notice : result.Warning + "; " + notice;
        return new ExecuteNonSQLResult(result.Database, result.Table, result.ModifiedRows, warning, result.ReturningColumns, result.ReturningRows);
    }

    private async Task<ExecuteNonSQLResult> ExecuteNonSQLQueryTimed(ExecuteSQLTicket ticket, Diagnostics.QueryActivityEntry? activity)
    {
        Diagnostics.StatementRecording? recording = statementRecorder.Begin(ticket.Sql, ticket.DatabaseName, ticket.Principal?.UserName);

        if (recording is null)
        {
            ExecuteNonSQLResult plain = await nonQueryDispatcher.ExecuteNonSQLQuery(this, ticket, activity).ConfigureAwait(false);
            if (ticket.RetryableAborts is not { HasAbort: true })
                RecordRoutingForNonQuery(ticket, plain);
            return plain;
        }

        recording.Describe(SafeParse(ticket.Sql));

        try
        {
            ExecuteNonSQLResult result = await nonQueryDispatcher
                .ExecuteNonSQLQuery(this, ticket.WithProbe(recording.Probe), activity).ConfigureAwait(false);

            // An abort carried as a value fails the statement exactly as the thrown one did.
            if (ticket.RetryableAborts is { Abort: { } abort })
            {
                recording.FinishFailed(abort);
                return result;
            }

            // Rows affected stands in for rows returned: the column means "rows this statement was
            // about", and for a mutation that is what it changed.
            recording.Finish(result.ModifiedRows, Diagnostics.SlowQueryOutcome.Completed);
            RecordRoutingForNonQuery(ticket, result);
            return result;
        }
        catch (Exception exception)
        {
            recording.FinishFailed(exception);
            throw;
        }
    }

    /// <summary>
    /// Classifies a finished mutation for advisory routing metadata. Runs only after the final
    /// successful attempt — the dispatcher's fence retries and the transport's serializable
    /// retries never reach it with a failed attempt's state — so the collector describes exactly
    /// the execution the caller is about to see succeed. Only plain INSERT, UPDATE and DELETE are
    /// candidates; every other statement kind leaves the collector untouched, which the resolver
    /// answers with no metadata. The parse goes through the statement cache, so its cost is a
    /// dictionary lookup.
    /// </summary>
    private void RecordRoutingForNonQuery(ExecuteSQLTicket ticket, ExecuteNonSQLResult result)
    {
        Routing.StatementRoutingCollector? routing = ticket.Routing;
        if (routing is null)
            return;

        NodeAst ast;
        try
        {
            ast = ParseSql(ticket.Sql);
        }
        catch (Exception)
        {
            // The statement executed, so the SQL parses; this guard only keeps a diagnostic-path
            // surprise from failing a mutation that already committed.
            return;
        }

        if (ast.nodeType is not (NodeType.Insert or NodeType.Update or NodeType.Delete))
            return;

        routing.RecordDml(result.Table, Routing.StatementRoutingCollector.ContainsSubqueryNodes(ast));
    }

    /// <summary>
    /// How many times a statement re-attempts a table open that failed the schema catch-up fence
    /// (<see cref="CamusDBErrorCodes.SchemaCatchingUp"/>). The fence fires before any write or
    /// schema pin, so the in-flight transaction is unmodified and safe to reuse on each attempt.
    /// </summary>
    private const int MaxFenceRetries = 3;

    public Task<CreateTableResult> CreateTable(CreateTableTicket ticket)
    {
        EnterExtensionScope(ticket.DatabaseName);
        return schemaDdl.CreateTable(ticket);
    }

    public Task<bool> AlterTable(AlterTableTicket ticket)
    {
        EnterExtensionScope(ticket.DatabaseName);
        return schemaDdl.AlterTable(ticket);
    }

    /// <summary>
    /// Re-encodes every existing row so a newly added column is stored with its default value.
    /// Reachable here because <see cref="Controllers.DatabaseOpener"/> wires it into the
    /// leader-change resume coordinator.
    /// </summary>
    internal Task BackfillColumnDefaultsAsync(DatabaseDescriptor database, string tableName, ColumnInfo column, CancellationToken cancellationToken)
    {
        EnterExtensionScope(database);
        return schemaDdl.BackfillColumnDefaultsAsync(database, tableName, column, cancellationToken);
    }

    /// <summary>
    /// Drops the sequence an identity column owned after a failed ADD COLUMN removed that column.
    /// Reachable here because <see cref="Controllers.DatabaseOpener"/> wires it into the resume
    /// coordinator.
    /// </summary>
    internal Task ReleaseOwnedSequenceAsync(DatabaseDescriptor database, string tableId, string sequenceId)
        => schemaDdl.ReleaseOwnedSequenceAsync(database, tableId, sequenceId);

    /// <summary>
    /// Test-only hook: invoked after the backfill of a new index wrote its last batch and before the step to
    /// <c>Public</c>. Null in production; a test clears it after use.
    /// </summary>
    internal Func<Task>? TestInterceptAfterIndexBackfill
    {
        get => schemaDdl.TestInterceptAfterIndexBackfill;
        set => schemaDdl.TestInterceptAfterIndexBackfill = value;
    }

    /// <summary>
    /// Test-only hook fired by <c>DROP INDEX</c> outside a transaction after each step of the index
    /// (<c>WriteOnly</c>, <c>DeleteOnly</c>, <c>Absent</c>), before the next one. Null in production; a test
    /// clears it after use.
    /// </summary>
    internal Func<SchemaElementState, Task>? TestInterceptAfterIndexDropStep
    {
        get => schemaDdl.TestInterceptAfterIndexDropStep;
        set => schemaDdl.TestInterceptAfterIndexDropStep = value;
    }

    /// <summary>Test-only hook: <c>DROP INDEX</c> after its job is written, before its first step. Null in production.</summary>
    internal Func<Task>? TestInterceptBeforeIndexDropFirstStep
    {
        get => schemaDdl.TestInterceptBeforeIndexDropFirstStep;
        set => schemaDdl.TestInterceptBeforeIndexDropFirstStep = value;
    }

    /// <summary>Test-only hook: <c>DROP INDEX</c> after the table is opened, before the DDL gate. Null in production.</summary>
    internal Func<Task>? TestInterceptBeforeIndexDropGate
    {
        get => schemaDdl.TestInterceptBeforeIndexDropGate;
        set => schemaDdl.TestInterceptBeforeIndexDropGate = value;
    }

    /// <summary>Test-only hook: before a dropped index's job is replaced by its purge record. Null in production.</summary>
    internal Func<Task>? TestInterceptBeforeIndexDropRecord
    {
        get => schemaDdl.TestInterceptBeforeIndexDropRecord;
        set => schemaDdl.TestInterceptBeforeIndexDropRecord = value;
    }

    /// <summary>
    /// Test-only hook fired after each backfill batch checkpoint, so a test can force a leader change
    /// between batches without depending on timing. Writes through to the service that owns the
    /// backfill loop; both test projects assign it directly on the executor.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    internal Func<Task>? TestInterceptAfterBackfillCheckpoint
    {
        get => schemaDdl.TestInterceptAfterBackfillCheckpoint;
        set => schemaDdl.TestInterceptAfterBackfillCheckpoint = value;
    }

    /// <summary>
    /// Test-only seam: awaited after the work of a DDL statement and before its DDL transaction commits,
    /// so a test can make that commit fail after the statement's schema delta was replicated. Null in
    /// production; a test clears it after use.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    internal Func<Task>? TestInterceptBeforeDdlCommit
    {
        get => schemaDdl.TestInterceptBeforeDdlCommit;
        set => schemaDdl.TestInterceptBeforeDdlCommit = value;
    }

    /// <summary>
    /// Test-only seam: awaited inside <c>DROP TABLE</c> after its rules ran and before its delta is
    /// proposed, so a test can commit a conflicting change that makes the delta's validation refuse the
    /// drop. Null in production; a test clears it after use.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    internal Func<Task>? TestInterceptBeforeTableDropDelta
    {
        get => tableDropper.TestInterceptBeforeDelta;
        set => tableDropper.TestInterceptBeforeDelta = value;
    }

    /// <summary>
    /// Test-only seam: runs inside <c>ALTER TABLE ... ADD COLUMN</c> after the empty-table check for a
    /// NOT NULL column without a value, and before the column is added. Null in production; a test
    /// clears it after use.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    internal Func<Task>? TestInterceptAfterAddColumnPrecheck
    {
        get => schemaDdl.TestInterceptAfterAddColumnPrecheck;
        set => schemaDdl.TestInterceptAfterAddColumnPrecheck = value;
    }

    /// <summary>
    /// Test-only seam: runs inside <c>ALTER TABLE ... ADD COLUMN</c> after each staged step of the column
    /// commits, with the state reached. Null in production; a test clears it after use.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    internal Func<Catalogs.Models.SchemaElementState, Task>? TestInterceptAfterAddColumnStep
    {
        get => schemaDdl.TestInterceptAfterAddColumnStep;
        set => schemaDdl.TestInterceptAfterAddColumnStep = value;
    }

    /// <summary>
    /// Test-only seam: runs inside a cluster <c>CREATE INDEX</c> after its early checks and before it
    /// enters the DDL gate. Null in production; a test clears it after use.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    internal Func<Task>? TestInterceptBeforeAddIndexGate
    {
        get => schemaDdl.TestInterceptBeforeAddIndexGate;
        set => schemaDdl.TestInterceptBeforeAddIndexGate = value;
    }

    /// <summary>
    /// Test-only seam: runs inside the fill of an added column, after a batch's row ids were scanned and
    /// before the batch locks them. Null in production; a test clears it after use.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    internal Func<Task>? TestInterceptBeforeFillBatchLock
    {
        get => tableColumnAlterer.TestInterceptBeforeFillBatchLock;
        set => tableColumnAlterer.TestInterceptBeforeFillBatchLock = value;
    }

    /// <summary>
    /// Test-only seam: runs inside <c>ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY</c> after the
    /// constraint is enforced in <c>WriteOnly</c> on every node and before the validation pass. Null in
    /// production; a test clears it after use.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    internal Func<Task>? TestInterceptBeforeForeignKeyValidation
    {
        get => schemaDdl.TestInterceptBeforeForeignKeyValidation;
        set => schemaDdl.TestInterceptBeforeForeignKeyValidation = value;
    }

    /// <summary>
    /// Test-only seam: runs inside <c>CREATE DATABASE</c> after the existence check and before the
    /// registration, so a test can make several creates of one name pass the check before any of them
    /// registers. Null in production; a test clears it after use.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    internal Func<Task>? TestInterceptAfterDatabaseExistenceCheck
    {
        get => databaseLifecycle.TestInterceptAfterExistenceCheck;
        set => databaseLifecycle.TestInterceptAfterExistenceCheck = value;
    }

    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    internal CatalogsManager Catalogs => catalogs;

    /// <summary>
    /// Scans every existing row and writes an index entry for each, in bounded batches with a resume
    /// checkpoint. Reachable here because <see cref="Controllers.DatabaseOpener"/> wires it into the
    /// leader-change resume coordinator.
    /// </summary>
    internal Task BackfillIndexEntriesAsync(
        DatabaseDescriptor database,
        string tableName,
        IndexBuildInfo indexInfo,
        string? startOffset,
        Func<string, Task>? onCheckpoint = null,
        CancellationToken cancellationToken = default
    ) => schemaDdl.BackfillIndexEntriesAsync(database, tableName, indexInfo, startOffset, onCheckpoint, cancellationToken);

    /// <summary>
    /// Runs the foreign-key validation pass for one constraint. Reachable here because
    /// <see cref="Controllers.DatabaseOpener"/> wires it into the leader-change resume coordinator, so
    /// a constraint left in <c>WriteOnly</c> by a failed leader is validated before it is published.
    /// </summary>
    internal Task ValidateForeignKeyRowsAsync(DatabaseDescriptor database, string tableName, string constraintName) =>
        schemaDdl.ValidateForeignKeyRowsAsync(database, tableName, constraintName);

    /// <summary>
    /// Reads every row of <paramref name="tableName"/> against one CHECK or NOT NULL constraint.
    /// Reachable here because <see cref="Controllers.DatabaseOpener"/> wires it into the leader-change
    /// resume coordinator, which validates a constraint that a previous leader enforced but did not
    /// validate.
    /// </summary>
    internal Task ValidateRowConstraintAsync(DatabaseDescriptor database, string tableName, Catalogs.Models.SchemaElementKind kind, string constraintName)
    {
        EnterExtensionScope(database);
        return schemaDdl.ValidateRowConstraintAsync(database, tableName, kind, constraintName);
    }

    /// <summary>
    /// Test-only hook, invoked by <c>ADD CONSTRAINT ... CHECK</c> and by <c>SET NOT NULL</c> after the
    /// constraint is enforced and the earlier writers settled, and before the existing rows are read.
    /// Null in production; a test clears it after use.
    /// </summary>
    internal Func<Task>? TestInterceptBeforeRowConstraintValidation
    {
        get => tableConstraintAlterer.TestInterceptBeforeRowValidation;
        set => tableConstraintAlterer.TestInterceptBeforeRowValidation = value;
    }

    /// <summary>
    /// Drops one index, entries and schema entry, without taking the DDL semaphore. Reachable here
    /// because <see cref="Controllers.DatabaseOpener"/> wires it into the leader-change resume
    /// coordinator, which drops the index a foreign key owned when that constraint fails validation.
    /// </summary>
    internal Task DropIndexForRemovedConstraintAsync(DatabaseDescriptor database, string tableName, string indexName) =>
        schemaDdl.DropIndexWithinGateAsync(database, tableName, indexName);

    /// <summary>
    /// Purges the entries of one index by storage id and stable index id. <see cref="Controllers.DatabaseOpener"/>
    /// wires it into the resume coordinator, which removes an index that a transaction staged on a shared
    /// table and never published.
    /// </summary>
    internal Task<bool> PurgeIndexEntriesAsync(DatabaseDescriptor database, string storageId, string indexId) =>
        deferredPurges.PurgeIndexKeySpaceAsync(database, storageId, indexId);

    /// <summary>
    /// Starts the run of one purge record in the background. <see cref="Controllers.DatabaseOpener"/> wires it
    /// into the resume coordinator, which writes the record of a dropped index when it finishes a
    /// <c>DROP INDEX</c> that a previous leader or a failed statement left.
    /// </summary>
    internal void ScheduleDeferredPurge(DatabaseDescriptor database, DeferredPurgeRecord record) =>
        deferredPurges.Schedule(database, record);

    public Task<bool> AlterIndex(AlterIndexTicket ticket) => schemaDdl.AlterIndex(ticket);

    public Task<bool> DropTable(DropTableTicket ticket) => schemaDdl.DropTable(ticket);

    /// <summary>
    /// Publishes a schema change a follower forwarded, when this node leads the database's schema log.
    /// Returns the version it was committed at, or null when this node does not lead, so the follower
    /// tries the leader again. See <see cref="ISchemaDdlForwarder.ForwardSchemaDeltaAsync"/>.
    /// </summary>
    public async Task<long?> ApplyForwardedSchemaDeltaAsync(SchemaDeltaForward delta)
    {
        DatabaseDescriptor database = await OpenDatabase(delta.DatabaseName).ConfigureAwait(false);
        using DatabaseUseHandle _ = database.Use();

        if (!await database.Kahuna.AmISchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false))
            return null;

        return await catalogs.PublishForwardedSchemaDeltaAsync(database, delta.Op, delta.Payload, delta.Ts).ConfigureAwait(false);
    }

    /// <summary>
    /// Empties a base table by replacing the key-space its rows live in. The relation keeps its
    /// identity, name and schema; only its contents generation moves.
    /// </summary>
    public Task<bool> TruncateTable(TruncateTableTicket ticket) => schemaDdl.TruncateTable(ticket);

    /// <summary>
    /// Recovers an orphaned (deferred-dropped) table by reattaching it to the schema under a new name,
    /// reusing its preserved id and retained row/index data.
    /// </summary>
    public Task<bool> RelinkTable(RelinkTableTicket ticket) => schemaDdl.RelinkTable(ticket);

    /// <param name="dependentViews">
    /// Rewritten bodies for views that read this relation, applied in the rename's own delta. When
    /// null they are computed here; a caller that already resolved them (the materialized-view rename
    /// path) passes them so the work is not repeated.
    /// </param>
    public Task<bool> RenameTable(
        RenameTableTicket ticket,
        Dictionary<string, Catalogs.Models.ViewDefinition>? dependentViews = null)
        => schemaDdl.RenameTable(ticket, dependentViews);

    /// <summary>
    /// Opens a table by <b>database name</b>, resolving the database through the registry first.
    ///
    /// <para>For request-scoped callers that only have a name. Code that already holds a
    /// <see cref="DatabaseDescriptor"/> must call <see cref="OpenTableWithDescriptor"/> instead —
    /// passing <c>descriptor.Name</c> back into this method re-resolves a cached display name, which
    /// after a RENAME DATABASE was the pre-rename name and made every INSERT fail with
    /// "Database '&lt;old&gt;' does not exist". It is also two redundant lookups on a hot path.</para>
    /// </summary>
    public Task<TableDescriptor> OpenTable(OpenTableTicket ticket) => schemaDdl.OpenTable(ticket);

    /// <summary>
    /// Opens a table against an already-resolved database. The preferred entry point whenever the
    /// caller holds a descriptor: it skips the registry round-trip and cannot be affected by a rename
    /// that happened after the descriptor was cached.
    /// </summary>
    public Task<TableDescriptor> OpenTableWithDescriptor(DatabaseDescriptor descriptor, OpenTableTicket ticket)
        => schemaDdl.OpenTableWithDescriptor(descriptor, ticket);

    /// <summary>
    /// Opens the table <paramref name="tableName"/> for a call that names the database and the table as a SQL
    /// statement does: an operator call, or a row request that needs the table before its statement runs. A <c>database@edition</c> name selects that edition, and a name with no edition during a
    /// migration reads the previous edition first. The table that it returns has the table, column and index names of
    /// that edition, so an index name in the call resolves as a <c>FORCE_INDEX</c> hint of the same request does.
    ///
    /// <para>The call does not count as a use of the edition (<c>SHOW EDITIONS</c>): the counters show the clients
    /// that still need an edition. An operator call is not one, and the statement of a row request counts itself. The
    /// edition rules still apply: a refused edition, or a previous edition after its deadline, refuses the open.</para>
    /// </summary>
    /// <param name="transaction">The explicit transaction of the request, whose edition then decides; or null.</param>
    public async Task<TableDescriptor> OpenTableInEdition(string databaseName, string tableName, KvTransaction? transaction = null)
    {
        string name = databaseName;

        if (NeedsEdition(databaseName, transaction))
        {
            name = CamusDB.Core.Catalogs.Editions.EditionScope.SplitDatabaseName(databaseName, options.MaxIdentifierLength, out string? edition);
            CamusDB.Core.Catalogs.Editions.EditionScope.EnterFrame(name, edition, transaction, use: null);
        }

        DatabaseDescriptor database = await OpenDatabase(name).ConfigureAwait(false);
        return await OpenTableWithDescriptor(database, new OpenTableTicket(name, tableName)).ConfigureAwait(false);
    }



    /// <summary>
    /// Applies <c>ALTER TABLE t SET (key = value)</c> table storage parameters version-neutrally
    /// (rides the table blob, no <see cref="TableSchema.Version"/> bump). Public so a ticket caller
    /// can invoke it without the SQL path.
    /// </summary>
    public Task<ExecuteDDLSQLResult> AlterTableSettings(AlterTableSettingsTicket ticket)
        => tableSettings.AlterTableSettings(ticket);

    private Task<ExecuteDDLSQLResult> AlterTableSettings(DatabaseDescriptor database, AlterTableSettingsTicket ticket)
        => tableSettings.AlterTableSettings(database, ticket);

    /// <summary>
    /// Applies <c>ALTER TABLE t RESET (key, ...)</c>, removing table storage parameters so each falls
    /// back to its engine default. Public so a ticket caller can invoke it without the SQL path.
    /// </summary>
    public Task<ExecuteDDLSQLResult> AlterTableResetSettings(AlterTableResetSettingsTicket ticket)
        => tableSettings.AlterTableResetSettings(ticket);

    private Task<ExecuteDDLSQLResult> AlterTableResetSettings(DatabaseDescriptor database, AlterTableResetSettingsTicket ticket)
        => tableSettings.AlterTableResetSettings(database, ticket);

    /// <summary>
    /// Adds or drops a CHECK (or named NOT NULL) constraint on an existing table. For ADD CHECK,
    /// scans all existing rows and rejects if any row violates the expression.
    /// </summary>
    public Task<ExecuteDDLSQLResult> AlterConstraint(AlterConstraintTicket ticket)
    {
        EnterExtensionScope(ticket.DatabaseName);
        return schemaDdl.AlterConstraint(ticket);
    }

    /// <summary>
    /// Attaches or removes a comment on a table, column, index, or database. Public so a ticket caller
    /// can invoke it without going through SQL.
    /// </summary>
    public Task<ExecuteDDLSQLResult> Comment(CommentTicket ticket) => schemaDdl.Comment(ticket);

    private Task<ExecuteDDLSQLResult> Comment(DatabaseDescriptor database, CommentTicket ticket)
        => schemaDdl.Comment(database, ticket);

    private Task CommentDatabase(CommentTicket ticket) => schemaDdl.CommentDatabase(ticket);


    /// <summary>
    /// The authorization gate: rejects an unauthenticated request and checks the statement against the
    /// caller's privileges before any lock or mutation. A no-op when authentication is off.
    /// </summary>
    private Task EnforceAsync(ExecuteSQLTicket ticket, NodeAst ast)
        => statementAuthorizer.EnforceAsync(ticket, ast);

    /// <summary>
    /// Publishes the principal and required privilege to the ambient authorization scope for the
    /// per-table check. Must stay a <b>synchronous</b> call from the entry method: the scope is an
    /// <see cref="AsyncLocal{T}"/>, and a write made inside an awaited method would not flow to the
    /// table-open callees.
    /// </summary>
    private void SetAuthorizationScope(ExecuteSQLTicket ticket, NodeAst ast)
        => statementAuthorizer.SetAuthorizationScope(ticket, ast);

    /// <summary>The principal whose grants filter a catalog listing, or null when no filtering applies.</summary>
    private Principal? VisibilityPrincipal(ExecuteSQLTicket ticket)
        => statementAuthorizer.VisibilityPrincipal(ticket);



    /// <summary>
    /// Requires that the caller may change who owns <paramref name="view"/>: a superuser, or its
    /// current owner.
    /// </summary>
    /// <remarks>
    /// Ownership decides whose privileges the view's body runs with, so transferring it is a transfer
    /// of authority — an <c>Alter</c> grant on the view is not enough, or anyone who could rename a
    /// view could also point its definer's rights at an account they control.
    /// </remarks>
    private Task RequireViewOwnershipAsync(
        DatabaseDescriptor database, string viewName, Catalogs.Models.ViewSchema view, ExecuteSQLTicket ticket)
        => statementAuthorizer.RequireViewOwnershipAsync(database, viewName, view, ticket);

    /// <summary>
    /// Test-only: runs the abandoned-refresh sweep for one database synchronously, so a test can drive
    /// it instead of waiting for the background reclaimer's interval.
    /// </summary>
    internal Task<int> ReclaimAbandonedRefreshesForTesting(string databaseName)
        => startupRecovery.ReclaimAbandonedRefreshesAsync(this, databaseName, CancellationToken.None);

    /// <summary>
    /// Test-only: the cross-database registry this engine uses, so a test can take the very fence a
    /// refresh takes and prove the gate is the cluster-visible one rather than process state.
    /// </summary>
    internal Task<DatabaseRegistry> GetDatabaseRegistryAsync() => registryTask;

    /// <summary>
    /// Test-only: this engine's catalog manager, so a test can inspect and write the durable records
    /// that own a refresh's staging storage.
    /// </summary>
    internal CatalogsManager GetCatalogsManagerForTesting() => catalogs;


    private AuthService RequireAuthService()
    {
        if (authService is null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "Authentication service is unavailable (no shared node was configured)");
        return authService;
    }

    /// <summary>Verifies credentials and returns the bearer token plus its absolute expiry
    /// (see <see cref="AuthService.LoginAsync"/>). <paramref name="source"/> is the caller's origin
    /// (e.g. remote IP) for per-source rate limiting.</summary>
    public Task<LoginResult> LoginAsync(string user, string password, string source = "") => RequireAuthService().LoginAsync(user, password, source);

    /// <summary>Resolves a bearer token to a <see cref="Principal"/>, or throws AuthenticationFailed.</summary>
    public Task<Principal> ResolvePrincipalAsync(string? bearer) => RequireAuthService().ResolvePrincipalAsync(bearer);

    /// <summary>Authenticates a long-lived stream from its opening token and returns the authority
    /// its operations resolve their principal from (see <see cref="AuthService.OpenStreamAuthorityAsync"/>).
    /// The caller disposes it when the stream closes.</summary>
    public Task<StreamAuthority> OpenStreamAuthorityAsync(string? bearer) => RequireAuthService().OpenStreamAuthorityAsync(bearer);

    /// <summary>The principal a stream's next operation runs as; a token that merely expired does not
    /// end the stream, a revoked one does (see <see cref="AuthService.ResolveStreamPrincipalAsync"/>).</summary>
    public ValueTask<Principal> ResolveStreamPrincipalAsync(StreamAuthority authority) => RequireAuthService().ResolveStreamPrincipalAsync(authority);

    /// <summary>Revokes the presented token (logout).</summary>
    public Task LogoutAsync(string? bearer) => RequireAuthService().LogoutAsync(bearer);

    /// <summary>
    /// The coherence generation of this engine's authentication catalog. Zero when the engine has no
    /// authentication service at all, and while the catalog is still opening.
    ///
    /// <para>A transport that keeps one resolved <see cref="Principal"/> for longer than a single
    /// request — a long-lived duplex stream — reads this per operation to tell, at the cost of one
    /// field read, that the catalog has changed and the principal must be resolved again. Without it a
    /// stream serves whatever authorization was true when it opened, for as long as it stays open.</para>
    ///
    /// <para>It is deliberately not a throwing accessor: a caller polls it on a hot path and must not
    /// have to know whether this engine was built with a shared node.</para>
    /// </summary>
    public long AuthorizationGeneration => authService?.AuthorizationGeneration ?? 0;

    private BackupManager RequireBackupManager()
    {
        if (backupManager is null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "Backup service is unavailable (no shared node was configured)");
        return backupManager;
    }

    /// <summary>
    /// Superuser + backup-configured gate for every backup/PITR admin operation. The null-manager
    /// check lives here because an engine built without a shared node has no backup surface at all;
    /// the authorization and configured-directory checks belong to the manager that owns them.
    /// </summary>
    private void EnsureBackupAllowed(Principal? principal)
        => RequireBackupManager().EnsureAllowed(principal, options.AuthenticationEnabled);

    /// <summary>
    /// Takes a node-wide backup (full/incremental/coordinated). Superuser-gated; requires a configured
    /// backup directory. Covers every database at once.
    /// </summary>
    public Task<BackupInfo> TakeBackup(TakeBackupTicket ticket, CancellationToken cancellationToken = default)
    {
        validator.Validate(ticket);
        EnsureBackupAllowed(ticket.Principal);
        return RequireBackupManager().TakeBackup(ticket, cancellationToken);
    }

    /// <summary>Lists every backup in the node's catalog. Superuser-gated; requires a configured backup directory.</summary>
    public Task<IReadOnlyList<BackupInfo>> ListBackups(ListBackupsTicket ticket, CancellationToken cancellationToken = default)
    {
        EnsureBackupAllowed(ticket.Principal);
        return RequireBackupManager().ListBackups(cancellationToken);
    }

    /// <summary>
    /// Resolves and validates the backup chain ending at the given leaf. Superuser-gated; requires a
    /// configured backup directory. Throws <see cref="CamusDBErrorCodes.BackupChainInvalid"/> if the
    /// chain is broken.
    /// </summary>
    public Task<IReadOnlyList<BackupInfo>> GetBackupChain(GetBackupChainTicket ticket, CancellationToken cancellationToken = default)
    {
        validator.Validate(ticket);
        EnsureBackupAllowed(ticket.Principal);
        return RequireBackupManager().GetBackupChain(ticket, cancellationToken);
    }

    /// <summary>
    /// Offline restore into a fresh data root (optionally to a point in time). Superuser-gated; requires
    /// a configured backup directory and that restore is enabled (a configured restore root). Non-
    /// destructive to the live node — the operator restarts a fresh node with
    /// <c>data_dir = </c><see cref="RestoreResult.DataRoot"/> afterwards.
    /// </summary>
    public Task<RestoreResult> RestoreBackup(RestoreBackupTicket ticket, CancellationToken cancellationToken = default)
    {
        validator.Validate(ticket);
        EnsureBackupAllowed(ticket.Principal);
        return RequireBackupManager().Restore(ticket, cancellationToken);
    }

    /// <summary>
    /// Runs (or, when <paramref name="dryRun"/> is true, previews) backup garbage collection: retention
    /// enforcement plus orphan-artifact sweep. Superuser-gated; requires a configured backup directory.
    /// GC also runs automatically after each backup and on the periodic tick — this is the on-demand
    /// operator entry point.
    /// </summary>
    public Task<BackupGcResult> RunBackupGarbageCollection(bool dryRun, Principal? principal, CancellationToken cancellationToken = default)
    {
        EnsureBackupAllowed(principal);
        return RequireBackupManager().RunGarbageCollection(dryRun, cancellationToken);
    }

    /// <summary>
    /// If <see cref="CamusDBOptions.AuthenticationEnabled"/> is on, ensures the catalog has a superuser by
    /// creating the configured bootstrap superuser when no account is one. Fails startup (fail-closed) when
    /// no account is a superuser and none can be created: no bootstrap values, or a bootstrap name that an
    /// ordinary account holds. A no-op when auth is disabled. When a superuser exists, configured bootstrap
    /// values are ignored with a warning.
    ///
    /// <para>The password is a parameter rather than a read of <c>options</c> on purpose: the injected
    /// <see cref="CamusDBOptions"/> is registered with <see cref="CamusDBOptions.BootstrapSuperuserPassword"/>
    /// blanked, so no long-lived component retains the one-shot startup secret. The caller — which still
    /// holds the unscrubbed copy resolved from the environment — passes it here and drops it immediately
    /// afterwards. Reading it off <c>options</c> would always see the empty string and make seeding
    /// impossible.</para>
    /// </summary>
    /// <param name="bootstrapUser">Bootstrap superuser name, from the unscrubbed startup configuration.</param>
    /// <param name="bootstrapPassword">Cleartext bootstrap password; hashed here and never persisted or logged.</param>
    public Task EnsureBootstrapSuperuserAsync(string bootstrapUser, string bootstrapPassword)
        => userAdmin.EnsureBootstrapSuperuserAsync(bootstrapUser, bootstrapPassword);

    /// <summary>
    /// Deletes session records whose absolute expiry has passed, and returns how many went. A no-op
    /// returning zero when authentication is off or this engine has no shared node. Safe to call
    /// concurrently from every node and safe to repeat — see <c>AuthCatalog.ReapExpiredSessionsAsync</c>.
    /// </summary>
    public Task<int> ReapExpiredSessionsAsync() => userAdmin.ReapExpiredSessionsAsync();

    /// <summary>
    /// Creates a server-level user in the shared auth catalog. The cleartext password (if any) is hashed
    /// here and never persisted or logged; the ticket carries it no further. Server-level — returns no
    /// descriptor.
    /// </summary>
    public Task<ExecuteDDLSQLResult> CreateUser(CreateUserTicket ticket) => userAdmin.CreateUser(ticket);

    /// <summary>Rotates a user's password verifier and advances its credential epoch.</summary>
    public Task<ExecuteDDLSQLResult> AlterUser(AlterUserTicket ticket) => userAdmin.AlterUser(ticket);

    /// <summary>Drops a user and all its grants in one catalog transaction.</summary>
    public Task<ExecuteDDLSQLResult> DropUser(DropUserTicket ticket) => userAdmin.DropUser(ticket);

    /// <summary>
    /// Applies a <c>GRANT</c>/<c>REVOKE</c>. Resolves the grant object's name(s) to immutable ids first
    /// (a database via the registry; a table by opening the target database's catalog) so the grant is
    /// bound to the id, not the name, and never resurrects on a dropped-and-recreated object.
    /// </summary>
    public Task<ExecuteDDLSQLResult> Grant(GrantTicket ticket) => userAdmin.Grant(ticket);

    /// <summary>
    /// Turns a grant ticket's scope names into an id-bound <see cref="GrantScope"/>. The database must
    /// exist (resolved through the registry); a table scope additionally opens the target database and
    /// resolves the table's id. Global scope needs no resolution.
    /// </summary>

    /// <summary>
    /// Returns the grants for <paramref name="userName"/> as rows for <c>SHOW GRANTS</c>. Server-level:
    /// reads the auth catalog and needs no open database.
    /// </summary>
    internal Task<(IReadOnlyList<GrantRecord> Grants, bool UserExists)> ListGrantsForShowAsync(string userName)
        => userAdmin.ListGrantsForShowAsync(userName);

    /// <summary>
    /// Test-only: resolves a registry entry through <b>this executor's own</b> registry instance,
    /// exercising its cache-coherence path. Exists because cross-node registry behavior is otherwise
    /// unobservable — each node owns a private <see cref="DatabaseRegistry"/>, and asserting that one
    /// node sees another's write is the whole point of those tests. Not a production seam: callers
    /// should go through <c>OpenDatabase</c> or <c>SHOW DATABASE</c>.
    /// </summary>
    internal async Task<DatabaseRegistryEntry?> ResolveRegistryEntryForTestingAsync(string databaseName)
    {
        DatabaseRegistry registry = await registryTask.ConfigureAwait(false);
        return await registry.TryResolveEntryAsync(databaseName).ConfigureAwait(false);
    }



    #endregion

    #region DML

    /// <summary>Inserts a row from a typed ticket.</summary>
    public Task<InsertResult> Insert(InsertTicket ticket)
    {
        if (NeedsEdition(ticket.DatabaseName, ticket.TxnState))
            return InsertInEditionAsync(ticket);

        return InsertCore(ticket);
    }

    /// <summary>
    /// <see cref="Insert"/> for a request that resolves its schema edition, as a SQL statement does: the selection
    /// is entered in this async frame, so it reaches the open of the database and not the caller's flow.
    /// </summary>
    private async Task<InsertResult> InsertInEditionAsync(InsertTicket ticket)
    {
        string name = EnterEdition(ticket.DatabaseName, ticket.TxnState);
        if (!ReferenceEquals(name, ticket.DatabaseName))
            ticket = new InsertTicket(ticket.TxnState, name, ticket.TableName, ticket.Values);

        return await InsertCore(ticket).ConfigureAwait(false);
    }

    private Task<InsertResult> InsertCore(InsertTicket ticket)
    {
        EnterExtensionScope(ticket.DatabaseName);

        if (NeedsTransactionSchema(ticket.TxnState))
            return InTransactionSchemaAsync(ticket.TxnState, () => rowCommands.Insert(ticket));

        return rowCommands.Insert(ticket);
    }

    /// <summary>Updates rows specifying filters and sorts.</summary>
    public Task<UpdateResult> Update(UpdateTicket ticket)
    {
        if (NeedsEdition(ticket.DatabaseName, ticket.TxnState))
            return UpdateInEditionAsync(ticket);

        return UpdateCore(ticket);
    }

    /// <summary><see cref="Update"/> for a request that resolves its schema edition (see <see cref="InsertInEditionAsync"/>).</summary>
    private async Task<UpdateResult> UpdateInEditionAsync(UpdateTicket ticket)
    {
        string name = EnterEdition(ticket.DatabaseName, ticket.TxnState);
        if (!ReferenceEquals(name, ticket.DatabaseName))
            ticket = new UpdateTicket(
                ticket.TxnState, name, ticket.TableName, ticket.PlainValues, ticket.ExprValues, ticket.Where, ticket.Filters,
                ticket.Parameters, ticket.Limit, ticket.Probe, ticket.ExistsSubqueries);

        return await UpdateCore(ticket).ConfigureAwait(false);
    }

    private Task<UpdateResult> UpdateCore(UpdateTicket ticket)
    {
        EnterExtensionScope(ticket.DatabaseName);

        if (NeedsTransactionSchema(ticket.TxnState))
            return InTransactionSchemaAsync(ticket.TxnState, () => rowCommands.Update(ticket));

        return rowCommands.Update(ticket);
    }

    /// <summary>Deletes rows specifying a filter criteria.</summary>
    public Task<DeleteResult> Delete(DeleteTicket ticket)
    {
        if (NeedsEdition(ticket.DatabaseName, ticket.TxnState))
            return DeleteInEditionAsync(ticket);

        return DeleteCore(ticket);
    }

    /// <summary><see cref="Delete"/> for a request that resolves its schema edition (see <see cref="InsertInEditionAsync"/>).</summary>
    private async Task<DeleteResult> DeleteInEditionAsync(DeleteTicket ticket)
    {
        string name = EnterEdition(ticket.DatabaseName, ticket.TxnState);
        if (!ReferenceEquals(name, ticket.DatabaseName))
            ticket = new DeleteTicket(
                ticket.TxnState, name, ticket.TableName, ticket.Where, ticket.Filters, ticket.Parameters, ticket.Limit,
                ticket.Probe, ticket.ExistsSubqueries);

        return await DeleteCore(ticket).ConfigureAwait(false);
    }

    private Task<DeleteResult> DeleteCore(DeleteTicket ticket)
    {
        EnterExtensionScope(ticket.DatabaseName);

        if (NeedsTransactionSchema(ticket.TxnState))
            return InTransactionSchemaAsync(ticket.TxnState, () => rowCommands.Delete(ticket));

        return rowCommands.Delete(ticket);
    }

    /// <summary>Queries table data specifying filters and sorts.</summary>
    public Task<(DatabaseDescriptor, IAsyncEnumerable<QueryResultRow>)> Query(QueryTicket ticket)
    {
        if (NeedsEdition(ticket.DatabaseName, ticket.TxnState))
            return QueryInEditionAsync(ticket);

        return QueryCore(ticket);
    }

    /// <summary>
    /// <see cref="Query"/> for a request that resolves its schema edition (see <see cref="InsertInEditionAsync"/>). The
    /// cursor is bound to the selection, so each row is read with the catalog that the plan used.
    /// </summary>
    private async Task<(DatabaseDescriptor, IAsyncEnumerable<QueryResultRow>)> QueryInEditionAsync(QueryTicket ticket)
    {
        string name = EnterEdition(ticket.DatabaseName, ticket.TxnState);
        if (!ReferenceEquals(name, ticket.DatabaseName))
            ticket = ticket.WithDatabaseName(name);

        (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) = await QueryCore(ticket).ConfigureAwait(false);
        return (database, CamusDB.Core.Catalogs.Editions.EditionScopedCursor.Bind(cursor, CamusDB.Core.Catalogs.Editions.EditionScope.Current));
    }

    private Task<(DatabaseDescriptor, IAsyncEnumerable<QueryResultRow>)> QueryCore(QueryTicket ticket)
    {
        CamusDB.Core.Extensions.ExtensionScopeFrame frame = EnterExtensionScope(ticket.DatabaseName);

        if (NeedsTransactionSchema(ticket.TxnState))
            return QueryInTransactionSchemaAsync();

        if (!CamusDB.Core.Extensions.ExtensionRegistry.AnyLoaded)
            return rowCommands.Query(ticket);

        return BindAsync(rowCommands.Query(ticket));

        async Task<(DatabaseDescriptor, IAsyncEnumerable<QueryResultRow>)> BindAsync(Task<(DatabaseDescriptor, IAsyncEnumerable<QueryResultRow>)> query)
        {
            (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) = await query.ConfigureAwait(false);
            return (database, CamusDB.Core.Extensions.ExtensionScopedCursor.Bind(cursor, frame));
        }

        async Task<(DatabaseDescriptor, IAsyncEnumerable<QueryResultRow>)> QueryInTransactionSchemaAsync()
        {
            CamusDB.Core.Catalogs.Transactional.TransactionSchemaScope.EnterStatement(ticket.TxnState);

            (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) = await rowCommands.Query(ticket).ConfigureAwait(false);
            cursor = CamusDB.Core.Catalogs.Transactional.TransactionSchemaScopedCursor.Bind(cursor, ticket.TxnState);

            return (database, CamusDB.Core.Extensions.ExtensionScopedCursor.Bind(cursor, frame));
        }
    }

    /// <summary>Queries a table by the row's id.</summary>
    public Task<IAsyncEnumerable<Dictionary<string, ColumnValue>>> QueryById(QueryByIdTicket ticket)
    {
        if (NeedsEdition(ticket.DatabaseName, ticket.TxnState))
            return QueryByIdInEditionAsync(ticket);

        return QueryByIdCore(ticket);
    }

    /// <summary><see cref="QueryById"/> for a request that resolves its schema edition (see <see cref="QueryInEditionAsync"/>).</summary>
    private async Task<IAsyncEnumerable<Dictionary<string, ColumnValue>>> QueryByIdInEditionAsync(QueryByIdTicket ticket)
    {
        string name = EnterEdition(ticket.DatabaseName, ticket.TxnState);
        if (!ReferenceEquals(name, ticket.DatabaseName))
            ticket = new QueryByIdTicket(ticket.TxnState, name, ticket.TableName, ticket.Id);

        IAsyncEnumerable<Dictionary<string, ColumnValue>> rows = await QueryByIdCore(ticket).ConfigureAwait(false);
        return CamusDB.Core.Catalogs.Editions.EditionScopedCursor.Bind(rows, CamusDB.Core.Catalogs.Editions.EditionScope.Current);
    }

    private Task<IAsyncEnumerable<Dictionary<string, ColumnValue>>> QueryByIdCore(QueryByIdTicket ticket)
    {
        CamusDB.Core.Extensions.ExtensionScopeFrame frame = EnterExtensionScope(ticket.DatabaseName);

        if (NeedsTransactionSchema(ticket.TxnState))
            return QueryByIdInTransactionSchemaAsync();

        if (!CamusDB.Core.Extensions.ExtensionRegistry.AnyLoaded)
            return rowCommands.QueryById(ticket);

        return BindAsync(rowCommands.QueryById(ticket));

        async Task<IAsyncEnumerable<Dictionary<string, ColumnValue>>> BindAsync(Task<IAsyncEnumerable<Dictionary<string, ColumnValue>>> query) =>
            CamusDB.Core.Extensions.ExtensionScopedCursor.Bind(await query.ConfigureAwait(false), frame);

        async Task<IAsyncEnumerable<Dictionary<string, ColumnValue>>> QueryByIdInTransactionSchemaAsync()
        {
            CamusDB.Core.Catalogs.Transactional.TransactionSchemaScope.EnterStatement(ticket.TxnState);

            IAsyncEnumerable<Dictionary<string, ColumnValue>> rows = await rowCommands.QueryById(ticket).ConfigureAwait(false);
            rows = CamusDB.Core.Catalogs.Transactional.TransactionSchemaScopedCursor.Bind(rows, ticket.TxnState);

            return CamusDB.Core.Extensions.ExtensionScopedCursor.Bind(rows, frame);
        }
    }

    /// <summary>
    /// True when a typed row request must name its transaction for the flow: the transaction has schema
    /// changes, or the flow still names a transaction from an earlier statement. The SQL entry points
    /// make the same choice.
    /// </summary>
    private static bool NeedsTransactionSchema(KvTransaction? tx) =>
        tx?.SchemaChanges is not null || CamusDB.Core.Catalogs.Transactional.TransactionSchemaScope.CurrentTransaction is not null;

    /// <summary>
    /// Runs a typed row request with its transaction named for the flow, so the request reads the
    /// transaction's private schema. Set inside this async frame, so the caller's flow keeps its own value.
    /// </summary>
    private static async Task<T> InTransactionSchemaAsync<T>(KvTransaction? tx, Func<Task<T>> run)
    {
        CamusDB.Core.Catalogs.Transactional.TransactionSchemaScope.EnterStatement(tx);
        return await run().ConfigureAwait(false);
    }

    /// <summary>Mints an HLC timestamp through the shared node's clock.</summary>
    internal HLCTimestamp ClusterNow() => ctasExecutor.ClusterNow();

    /// <summary>
    /// Creates a relation inside its own committed DDL transaction. Used by the materialized-view
    /// refresh to build its staging relation.
    /// </summary>
    internal Task<bool> CreateRelationInDdlTransactionAsync(
        DatabaseDescriptor database, CreateTableTicket ticket, string tableId, bool validate)
    {
        EnterExtensionScope(database);
        return ctasExecutor.CreateRelationInDdlTransactionAsync(database, ticket, tableId, validate);
    }

    /// <summary>Drops a refresh's staging relation, best-effort.</summary>
    internal Task DropStagingRelationAsync(DatabaseDescriptor database, string relationName)
        => ctasExecutor.DropStagingRelationAsync(database, relationName);

    /// <summary>Loads one chunk of a refresh's rows into its staging relation.</summary>
    internal Task<int> InsertRefreshChunkAsync(
        DatabaseDescriptor database,
        string relationName,
        IReadOnlyList<DerivedColumnSchema> sourceColumns,
        IReadOnlyList<string> targetColumns,
        IReadOnlyList<QueryResultRow> rows)
    {
        EnterExtensionScope(database);
        return ctasExecutor.InsertRefreshChunkAsync(database, relationName, sourceColumns, targetColumns, rows);
    }

    /// <summary>
    /// Executes a SQL statement that returns rows: <c>SELECT</c> in all its forms and the
    /// <c>SHOW</c> family.
    /// </summary>
    public Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteSQLQuery(
        ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut = null, QuerySchemaHolder? schemaOut = null)
    {
        if (NeedsEdition(ticket.DatabaseName, ticket.TxnState))
            return ExecuteSQLQueryInEditionAsync(ticket, metaOut, schemaOut);

        return ExecuteSQLQueryCore(ticket, metaOut, schemaOut);
    }

    /// <summary>
    /// <see cref="ExecuteSQLQuery"/> for a statement that resolves its schema edition: enters the edition of the
    /// statement, which the statement's open of the database resolves, and binds the cursor to it, so each row is
    /// read with the catalog that the plan used.
    /// </summary>
    private async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteSQLQueryInEditionAsync(
        ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut, QuerySchemaHolder? schemaOut)
    {
        ticket = EnterEdition(ticket);

        (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) =
            await ExecuteSQLQueryCore(ticket, metaOut, schemaOut).ConfigureAwait(false);

        return (database, CamusDB.Core.Catalogs.Editions.EditionScopedCursor.Bind(cursor, CamusDB.Core.Catalogs.Editions.EditionScope.Current));
    }

    private Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteSQLQueryCore(
        ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut, QuerySchemaHolder? schemaOut)
    {
        CamusDB.Core.Extensions.ExtensionScopeFrame frame = EnterStatementExtensionScope(ticket);

        // A statement of a transaction with schema changes reads its private schema, while it plans
        // and while its cursor is pulled. Bound in an async frame, so the caller's flow keeps its own.
        if (ticket.TxnState?.SchemaChanges is not null || CamusDB.Core.Catalogs.Transactional.TransactionSchemaScope.CurrentTransaction is not null)
            return ExecuteWithTransactionSchemaAsync(ticket, metaOut, schemaOut, frame);

        // The returned cursor is pulled later, possibly in a flow that never saw this scope; once any
        // extension is loaded in the process, the cursor re-enters this statement's frame on every row.
        if (!CamusDB.Core.Extensions.ExtensionRegistry.AnyLoaded)
            return selectExecutor.ExecuteSQLQuery(ticket, metaOut, schemaOut);

        return BindAsync(selectExecutor.ExecuteSQLQuery(ticket, metaOut, schemaOut));

        async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> BindAsync(
            Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> query)
        {
            (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) = await query.ConfigureAwait(false);
            return (database, CamusDB.Core.Extensions.ExtensionScopedCursor.Bind(cursor, frame));
        }
    }

    /// <summary>
    /// <see cref="ExecuteSQLQuery"/> for a statement whose flow may name a transaction with schema
    /// changes: names the statement's own transaction (or none) for the planning, and binds the cursor
    /// to it, so each row is read with the same schema the plan used.
    /// </summary>
    private async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteWithTransactionSchemaAsync(
        ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut, QuerySchemaHolder? schemaOut,
        CamusDB.Core.Extensions.ExtensionScopeFrame frame)
    {
        CamusDB.Core.Catalogs.Transactional.TransactionSchemaScope.EnterStatement(ticket.TxnState);

        (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) =
            await selectExecutor.ExecuteSQLQuery(ticket, metaOut, schemaOut).ConfigureAwait(false);

        cursor = CamusDB.Core.Catalogs.Transactional.TransactionSchemaScopedCursor.Bind(cursor, ticket.TxnState);

        return (database, CamusDB.Core.Extensions.ExtensionScopedCursor.Bind(cursor, frame));
    }

    /// <summary>
    /// Executes a peer coordinator's span-scan fragment on this node. Read path only: a zero-identity
    /// snapshot transaction at the coordinator's timestamp, no locks, no session.
    /// </summary>
    public IAsyncEnumerable<QueryFragmentRow> ExecuteQueryFragment(
        QueryFragmentRequest request, CancellationToken cancellationToken = default)
    {
        CamusDB.Core.Extensions.ExtensionScopeFrame frame = EnterExtensionScope(request.DatabaseName);

        // The time the coordinator's statement had left when it sent the fragment. The coordinator
        // cancels the fragment at its own deadline; this bounds the fragment when that cancel is lost.
        IAsyncEnumerable<QueryFragmentRow> rows = request.StatementTimeoutRemainingMs is > 0 and long remaining
            ? StatementDeadline.BoundFragment(remaining, cancellationToken, token => selectExecutor.ExecuteQueryFragment(request, token))
            : selectExecutor.ExecuteQueryFragment(request, cancellationToken);

        return CamusDB.Core.Extensions.ExtensionScopedCursor.Bind(rows, frame);
    }

    /// <summary>
    /// Binds a view body and returns its output schema and projections without reading any rows, so a
    /// view's columns are derived through the same path a plain SELECT's metadata is.
    /// </summary>
    internal Task<SelectRowSource> BuildViewSourceAsync(
        DatabaseDescriptor database, NodeAst bodyAst, ExecuteSQLTicket ticket)
    {
        EnterExtensionScope(database);
        return selectExecutor.BuildViewSourceAsync(database, bodyAst, ticket);
    }

    /// <summary>
    /// Writes out each <c>t.*</c> of a view body as the columns that <c>t</c> has now, so the stored body
    /// lists them and a column added to <c>t</c> later does not widen the view, as for a <c>*</c>. The
    /// views that the body reads stay names in the result. See <see cref="Controllers.Queries.QualifiedStarExpander"/>.
    /// </summary>
    internal ValueTask<NodeAst> ExpandQualifiedStarsAsync(DatabaseDescriptor database, NodeAst bodyAst)
    {
        EnterExtensionScope(database);
        return selectExecutor.ExpandQualifiedStarsAsync(database, bodyAst);
    }

    /// <summary>
    /// Opens a materialized view's body as a row source pinned to a snapshot, with the revision floor
    /// held for as long as the source lives.
    /// </summary>
    internal Task<SelectRowSource> BuildMaterializedViewSourceAsync(
        DatabaseDescriptor database, NodeAst bodyAst, ExecuteSQLTicket ticket, HLCTimestamp snapshot)
    {
        EnterExtensionScope(database);
        return selectExecutor.BuildMaterializedViewSourceAsync(database, bodyAst, ticket, snapshot);
    }






















    #endregion













    /// <summary>
    /// The step of <see cref="DisposeAsync"/> that runs now, or the last one that ran. The server reads
    /// it when its shutdown time limit cuts the disposal, so the log names the step that did not finish.
    /// Null before the disposal starts.
    /// </summary>
    internal string? ShutdownStep => Volatile.Read(ref shutdownStep);

    private string? shutdownStep;

    private void EnterShutdownStep(string step) => Volatile.Write(ref shutdownStep, step);

    private readonly object disposalLock = new();

    /// <summary>The disposal the first <see cref="DisposeAsync"/> call started; every later call awaits it.</summary>
    private Task? disposal;

    /// <summary>
    /// Stops the background loops, then closes every database. Safe to call more than once: the first
    /// call runs the disposal and every call awaits that one run, because several of the components it
    /// disposes cannot be disposed twice.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        lock (disposalLock)
            disposal ??= DisposeCoreAsync();

        return new ValueTask(disposal);
    }

    private async Task DisposeCoreAsync()
    {
        // Unhook from the options holder first: a swap published mid-shutdown must not fan out into
        // components this method is about to dispose.
        optionsSubscription?.Dispose();

        // Stop the background loops first. Their host awaits its own deferred start, so a scheduler
        // created by an in-flight start is observed before disposal rather than left running.
        if (backgroundSchedulers is not null)
        {
            EnterShutdownStep("stop the background schedulers");
            await backgroundSchedulers.DisposeAsync().ConfigureAwait(false);
        }

        // The watches read from the node, and the node is stopped after this engine.
        if (cacheWatches is not null)
        {
            EnterShutdownStep("close the result cache watches");
            await cacheWatches.DisposeAsync().ConfigureAwait(false);
        }

        // Before the closer: stopping the sweep first means it can never be mid-eviction while
        // shutdown is disposing the very descriptors it is inspecting.
        EnterShutdownStep("stop the idle database eviction");
        await databaseEvictor.DisposeAsync().ConfigureAwait(false);

        // Same ordering argument: the freshness sweep probes descriptors, so it must stop before
        // the closer disposes them.
        EnterShutdownStep("stop the schema freshness sweep");
        await schemaFreshnessSweeper.DisposeAsync().ConfigureAwait(false);

        // The job sweep drives schema changes through descriptors; it stops before they are closed.
        EnterShutdownStep("stop the schema change job sweep");
        await coordinatorJobSweeper.DisposeAsync().ConfigureAwait(false);

        // The same for the removal of dropped data that runs behind a commit.
        EnterShutdownStep("stop the deferred data removal");
        await deferredPurges.DisposeAsync().ConfigureAwait(false);

        EnterShutdownStep("close the databases");
        await databaseCloser.DisposeAsync();
        await sqlParserCache.DisposeAsync().ConfigureAwait(false);

        // After the databases closed, so nothing can call a function whose code is asked to unload.
        InlineFunctions.Dispose();


        // The Kommander/Kahuna meters are static, so a listener that outlived its engine would keep
        // observing for the life of the process — which the test suite, building many engines, would
        // accumulate.
        engineMetrics?.Dispose();

        if (ownsRegistry)
        {
            EnterShutdownStep("close the database registry");

            // Disposal must never crash graceful shutdown. Awaiting registryTask here can re-throw a
            // fault the registry-open captured earlier — e.g. its startup scan's rollback tried to
            // reach a Raft partition that was not yet ready at boot or is already torn down at
            // shutdown (RaftException: Invalid partition). A registry that never opened successfully
            // has nothing to clean up, and a rollback against a vanishing node is moot, so log and
            // swallow rather than aborting the rest of the shutdown sequence.
            try
            {
                DatabaseRegistry registry = await registryTask.ConfigureAwait(false);
                await registry.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Registry cleanup during shutdown failed; continuing teardown");
            }
        }
    }
}
