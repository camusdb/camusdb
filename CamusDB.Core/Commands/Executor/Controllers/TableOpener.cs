
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Nito.AsyncEx;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using Microsoft.Extensions.Logging;
using System.Linq;
using Kommander.Time;
using Kahuna.Shared.Communication.Rest;

using CamusDB.Core.CommandsExecutor.Controllers.DDL;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Opens a table, returning a <see cref="TableDescriptor"/> that contains the schema
/// and a <see cref="KvTableStore"/> backed by the database's <see cref="EmbeddedKahuna"/> node.
/// Index metadata is read from <see cref="TableSchema.Indexes"/> (the replicated source of
/// truth), falling back to <see cref="SystemSchema"/> for tables not yet migrated.
/// No B+Tree pages are loaded.
/// </summary>
internal sealed class TableOpener
{
    private readonly CatalogsManager catalogs;

    private readonly ILogger<ICamusDB> logger;

    /// <summary>
    /// The node's index counters, or null for an opener built without them (unit tests that bind a
    /// query by hand). Every store this opener builds is handed its table's counters, so the counts
    /// survive the descriptor rebuild that follows each schema change.
    /// </summary>
    private readonly Diagnostics.IndexUsageRegistry? indexUsage;

    /// <summary>
    /// The node's statistics, or null for an opener built without them (unit tests that bind a query
    /// by hand). The first open of a table waits for its persisted statistics through it.
    /// </summary>
    private readonly Statistics.StatisticsManager? statistics;

    /// <summary>
    /// How long the first open of a table on this node waits for the load of its persisted statistics.
    /// The load is one Kahuna point read, so this is far above its usual time, and short enough that a
    /// slow read costs the statement little.
    /// </summary>
    private static readonly TimeSpan StatisticsLoadWait = TimeSpan.FromMilliseconds(50);

    public TableOpener(
        CatalogsManager catalogs,
        ILogger<ICamusDB> logger,
        Diagnostics.IndexUsageRegistry? indexUsage = null,
        Statistics.StatisticsManager? statistics = null)
    {
        this.catalogs = catalogs;
        this.logger = logger;
        this.indexUsage = indexUsage;
        this.statistics = statistics;
    }

    public ValueTask<TableDescriptor> Open(DatabaseDescriptor database, string tableName) =>
        Open(database, tableName, waitForPendingChangeSet: true);

    /// <summary>
    /// Opens <paramref name="tableName"/>. When the change set of a committing transaction changes the table,
    /// the open waits for its publish or its abort and resolves the name again
    /// (<see cref="Catalogs.Transactional.PendingChangeSetWait"/>).
    ///
    /// <para><paramref name="waitForPendingChangeSet"/> is false for a caller that holds the DDL gate semaphore
    /// of the database. The publish needs that semaphore, so such a caller is refused at once with the
    /// retryable <see cref="CamusDBErrorCodes.TransactionMustRetry"/> instead of waiting for a publish that
    /// cannot come.</para>
    /// </summary>
    public async ValueTask<TableDescriptor> Open(DatabaseDescriptor database, string tableName, bool waitForPendingChangeSet)
    {
        if (string.IsNullOrEmpty(tableName))
            throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, "Invalid or empty table name");

        await catalogs.RequireSchemaLeaseAsync(database).ConfigureAwait(false);

        // Fence: if HeadSchemaVersion − SchemaVersion > 1, at least two committed schema
        // deltas are in the apply pipeline but not yet materialised on this node. DML using a
        // schema that is more than one version behind the committed head risks mis-decoding rows
        // written under a newer schema. Reject with a retryable error so the caller can retry
        // once this node has caught up. A gap of exactly 1 (the entry currently being applied
        // under the lock) is tolerated because the two-version invariant bounds the per-row
        // schema distance to ≤1 version.
        long head = database.HeadSchemaVersion;
        long applied = database.Schema.SchemaVersion;

        // A statement that reads the view of an edition keeps one view, and the version above is the one the
        // view was built from. The shared schema can be at the head already. The statement takes the view of
        // the same edition at the current version; a retry of the statement keeps its selection, so without
        // this each retry would meet the same gap.
        if (head - applied > 1 && await Catalogs.Editions.EditionScope.RefreshAsync(database).ConfigureAwait(false))
            applied = database.Schema.SchemaVersion;

        if (head - applied > 1)
        {
            // Inside a transaction that changed the schema, the version read above is the one of its private
            // copy, which stays at the base the copy was taken from. A gap then means that other schema
            // changes landed while the transaction was open. The transaction cannot commit, and a retry of
            // the statement inside it meets the same gap, so it gets the refusal that says to roll back.
            Catalogs.Transactional.TransactionSchemaScope.OverlayFor(database)?.RequireSharedBase();

            Diagnostics.SchemaMetrics.RecordFenceRejection(database.Name);
            throw new CamusDBException(
                CamusDBErrorCodes.SchemaCatchingUp,
                $"Database '{database.Name}' schema is catching up (head={head}, applied={applied}); retry this operation once the node has applied all committed schema changes"
            );
        }

        // A name that resolves to a view reaches here only on a path that needs a physical relation —
        // that is, a write. Reads never do: view references are rewritten into derived tables before
        // binding. Saying so beats "table does not exist" about an object the user can plainly see in
        // SHOW VIEWS.
        if (database.Schema.Views.ContainsKey(tableName))
            throw new CamusDBException(
                CamusDBErrorCodes.ViewNotUpdatable,
                $"'{tableName}' is a view and this statement cannot target one: only INSERT, UPDATE and DELETE " +
                "can be written through a view, so this statement must target the underlying table");

        TableSchema tableSchema = await GetTableSchemaWithFreshnessRetry(database, tableName).ConfigureAwait(false);

        // A committing transaction's change set touches this table: its rows may already be committed
        // while the shared schema does not describe them yet. The statement waits for the publish or the
        // abort, then resolves the name again, since the publish may have renamed or dropped the table.
        // The transaction's own statements read its private schema, which has no pending change set.
        if (database.Schema.PendingChangeSet is { } pending && pending.Affects(tableSchema.Id))
        {
            if (!waitForPendingChangeSet)
                throw Catalogs.Transactional.PendingChangeSetWait.Refusal(database, pending, tableName);

            bool migrationBefore = database.SharedSchema.Editions?.Migration is not null;

            await Catalogs.Transactional.PendingChangeSetWait.WaitForEndAsync(database, pending, tableName).ConfigureAwait(false);

            if (!migrationBefore && database.SharedSchema.Editions?.Migration is not null)
                return await OpenAfterMigrationStartAsync(database, tableName, waitForPendingChangeSet).ConfigureAwait(false);

            return await Open(database, tableName, waitForPendingChangeSet).ConfigureAwait(false);
        }

        // Per-table privilege enforcement. This is the universal chokepoint for a table access — every
        // top-level, join, subquery, semi-join, DML, DDL, and EXPLAIN path resolves its descriptor here
        // — so the check must live in Open (which runs on every access), not LoadTable (cache miss only).
        // The required privilege and principal ride the ambient AuthorizationContext set by the request
        // entry point. A superuser and any broader-scope (global / db.*) grant pass via HasPrivilege.
        //
        // The check fails closed. A user's request that arrives here with no required privilege comes
        // from an entry point that forgot to publish one, and is refused — superusers included, so the
        // omission surfaces in the first test that exercises the path instead of shipping as a silent
        // bypass. A scope with no principal is engine work and is not checked; a deliberate exception
        // is marked with AuthorizationContext.SuspendTableCheck.
        if (database.Options.AuthenticationEnabled)
        {
            AuthorizationScope scope = AuthorizationContext.Current;
            // A write through a view reaches its base table on the view owner's authority, already
            // checked; see ViewWriteContext.AuthorizesOpen for why this is that open and no other.
            if (scope.Principal is not null && !scope.TableCheckSuspended
                && !DML.ViewWriteContext.AuthorizesOpen(tableSchema.Id, scope.Principal))
            {
                if (scope.RequiredPrivilege is not { } required)
                    throw new CamusDBException(
                        CamusDBErrorCodes.InsufficientPrivilege,
                        $"Access to table '{database.Name}.{tableName}' was refused: the request did not declare " +
                        "which privilege it needs, so it cannot be authorized");

                // A statement that reads no row of the table (see AuthorizationScope.MetadataReadUnderMonitor)
                // opens it on MONITOR alone. CanMonitorNode is asked again here, so the flag cannot open a
                // table for a principal that does not hold the grant.
                if (!scope.Principal.HasPrivilege(required, database.Id, tableSchema.Id)
                    && !(scope.MetadataReadUnderMonitor && scope.Principal.CanMonitorNode))
                    throw new CamusDBException(
                        CamusDBErrorCodes.InsufficientPrivilege,
                        $"Missing {required} privilege on table '{database.Name}.{tableName}'");
            }
        }

        // Fast path first: GetOrAdd(key, factory) evaluates the factory-lambda expression — two
        // closure allocations — on every call, including the overwhelmingly common cache hit.
        string descriptorKey = tableSchema.Name ?? "";
        if (!database.TableDescriptors.TryGetValue(descriptorKey, out AsyncLazy<TableDescriptor>? openTableLazy))
            openTableLazy = database.TableDescriptors.GetOrAdd(
                descriptorKey,
                (_) => new(() => LoadTable(database, tableSchema))
            );

        TableDescriptor table = await openTableLazy;

        if (table.NamesVersion == table.Schema.Layout.NamesVersion)
            return table;

        // A column was renamed while this statement waited for the load, so the indexes of the descriptor
        // have the old names. The rename takes the descriptor out of the map, but a moment after it
        // publishes the name, so this removes the same entry and opens the table again.
        database.TableDescriptors.TryRemove(new KeyValuePair<string, AsyncLazy<TableDescriptor>>(descriptorKey, openTableLazy));
        return await Open(database, tableName, waitForPendingChangeSet).ConfigureAwait(false);
    }

    /// <summary>
    /// Resolves <paramref name="tableName"/> again after the change set that the statement waited for published an
    /// edition block. The statement selected its edition before the migration existed, and the name it holds is a
    /// name of the previous edition, which the shared schema no longer has after a rename. The statement selects its
    /// edition again (<see cref="Catalogs.Editions.EditionScope.ReselectAfterMigrationStartAsync"/>), so the name
    /// resolves in the edition that the statement names, or in the previous-first view for a request with no edition.
    /// A flow with no selection cannot change the catalog it reads; a miss there is refused with
    /// <see cref="CamusDBErrorCodes.TransactionMustRetry"/>, since the statement wrote nothing and a retry selects
    /// the edition from the start.
    /// </summary>
    private async ValueTask<TableDescriptor> OpenAfterMigrationStartAsync(DatabaseDescriptor database, string tableName, bool waitForPendingChangeSet)
    {
        if (await Catalogs.Editions.EditionScope.ReselectAfterMigrationStartAsync(database).ConfigureAwait(false))
            return await Open(database, tableName, waitForPendingChangeSet).ConfigureAwait(false);

        try
        {
            return await Open(database, tableName, waitForPendingChangeSet).ConfigureAwait(false);
        }
        catch (CamusDBException missing) when (missing.Code == CamusDBErrorCodes.TableDoesntExist)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionMustRetry,
                $"A migration of database '{database.Name}' started while the statement waited for it, and table " +
                $"'{tableName}' has another name in the new edition; retry the transaction from BEGIN",
                missing);
        }
    }

    public ValueTask<TableDescriptor> Open(DatabaseDescriptor database, TableSource tableSource) =>
        Open(database, tableSource.TableName);

    /// <summary>
    /// Resolves a table's schema, treating a miss as a possible symptom of a stale in-memory
    /// catalog rather than only as a user error. A node that missed a committed CREATE TABLE
    /// delivery (the database was unopened, or the delta landed in the open-time load-to-register
    /// gap) has no local signal of the loss — the fence cannot see an entry that was never
    /// delivered — so the miss itself is the detector. Before failing, probe the durable schema
    /// checkpoint; when it is ahead of memory the schema is reloaded and the lookup retried once.
    /// The probe is single-flight and cooldown-limited per database, so lookups of genuinely
    /// nonexistent tables cost at most one extra KV read per cooldown window.
    ///
    /// <para>The lookup is also retried when the statement read the view of an edition and the view was older than
    /// the shared schema (<see cref="Catalogs.Editions.EditionScope.RefreshAsync"/>). That covers a reload that
    /// another statement made while this one held its view, when the cooldown skips the probe here.</para>
    /// </summary>
    private async ValueTask<TableSchema> GetTableSchemaWithFreshnessRetry(DatabaseDescriptor database, string tableName)
    {
        try
        {
            return catalogs.GetTableSchema(database, tableName);
        }
        catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.TableDoesntExist)
        {
            bool reconciled = false;

            try
            {
                reconciled = await catalogs.ReconcileSchemaFreshnessAsync(
                    database, SchemaFreshnessReconciler.MissTriggeredCooldownMs).ConfigureAwait(false);
            }
            catch (Exception probeEx)
            {
                // The probe is a repair attempt riding an error path; a probe failure must
                // surface the original, actionable miss rather than a KV transport error.
                logger.LogWarning(
                    probeEx,
                    "Schema freshness probe after a miss of table '{Table}' failed for database '{Db}'",
                    tableName, database.Name);
            }

            bool refreshed = await Catalogs.Editions.EditionScope.RefreshAsync(database).ConfigureAwait(false);

            if (!reconciled && !refreshed)
                throw;

            return catalogs.GetTableSchema(database, tableName);
        }
    }

    private async Task<TableDescriptor> LoadTable(DatabaseDescriptor database, TableSchema tableSchema)
    {
        // A new descriptor for a table that was open before means that the old one left the map. A
        // slot of the bound-query cache over the old one can never be served again, but it holds the
        // old table store and its row-id cache while its statement stays in the parser cache.
        database.BoundQueries.ReleaseClosedTables(database.TableDescriptors);

        // A table loaded from disk reads its older layouts from the history keys; a table created in
        // this process has only the layouts it went through here. A row can carry a layout this node
        // has not applied yet: one written by a committed transaction whose schema change set is not
        // published here yet, which committed the layout's history key with the row. Every table gets
        // the loader, so such a row decodes instead of failing as corrupt.
        if (tableSchema.SchemaHistoryLoader is null && !string.IsNullOrEmpty(tableSchema.Id))
            Catalogs.Meta.SchemaHistoryStore.ConfigureSchemaHistoryLoader(database, tableSchema);

        // Rows and index entries are addressed by the STORAGE id, which is the relation's own id for
        // everything except a materialized view that has been refreshed — a refresh replaces the
        // key-space while deliberately keeping the identity that grants and dependencies are hung on.
        string storageId = tableSchema.EffectiveStorageId;

        // Every ancestor store carries the branch's snapshot-protection guard: reads answered from
        // an ancestor level are frozen as-of-fork reads whose completeness depends on the branch's
        // snapshot-hold chain, and the guard is what fails them closed once that chain lapses.
        (KvTableStore store, HLCTimestamp forkTimestamp)[]? ancestorStores =
            database.Ancestors.Count > 0
                ? database.Ancestors
                    .Select(a => (
                        new KvTableStore(database.Kahuna.Kahuna, database.Options, a.DatabaseId, storageId, tableSchema.Name ?? "", logger,
                            ancestorReadGuard: database.SnapshotProtection),   // ancestor store: its own database name is not resolved here, so messages fall back to the ancestor's id
                        a.ForkTimestamp
                    ))
                    .ToArray()
                : null;

        KvTableStore store = new(database.Kahuna.Kahuna, database.Options, database.Id, storageId, tableSchema.Name ?? "", logger, ancestorStores, database.Name);

        // Key-range sharding (opt-in): mark this table's row and eligible index key spaces as
        // key-range routed on the local node and auto-seed their initial whole-space descriptors.
        // The Kahuna registry is node-local in-memory state (not replicated), so each node registers
        // independently when it first opens the table; this AsyncLazy runs once per node per process,
        // which is exactly the "every node, every startup" contract RegisterKeyRangeAsync requires.
        // The seed itself is a single replicated meta write that only the meta-partition leader
        // commits. A node that does not lead that partition forwards the seed to the leader and
        // waits for the descriptor to replicate back, so the call is correct from any node.
        // Idempotent.
        // Never register {db}/meta (Kahuna rejects it — the schema log must stay hash-routed for
        // total ordering). Index spaces are registered below, after column types are resolved.
        //
        // DROP TABLE safety: dropping a table evicts its AsyncLazy<TableDescriptor> entry from
        // database.TableDescriptors by name — locally via TableDropper, and on the replicated apply
        // path via SchemaReplicator.InvalidateAppliedTableDescriptor (which also evicts on
        // AddIndex/DropIndex/SetElementState(Index), so index DDL registers a new index space too). A
        // recreated table with the same name gets a NEW ObjectId, so RegisterKeyRangeAsync is called with a
        // brand-new key space ({dbId}:{newId}|r) — completely disjoint from the old one ({dbId}:{oldId}|r). The old
        // space's descriptors are left in the replicated range map; they are never written to and pose
        // no correctness risk (bounded leak). Reclaiming them is possible — Kahuna exposes
        // RemoveKeyRangeAsync — but only where the key space is genuinely being destroyed, because
        // removal deletes the replicated descriptors and clears routing mode on EVERY node. That makes
        // it the right call when a drop's keyspace purge runs, and the wrong call anywhere a table's
        // data survives: re-registering later re-seeds a single whole-space descriptor at the initial
        // generation, discarding the boundaries the auto-splitter had discovered for data that is still
        // physically distributed by them.
        // Lazy-on-open registration is the correct contract: because a non-leader forwards the
        // seed to the meta-partition leader, the very first writer on each node pays at most one
        // extra round-trip to establish the range descriptor. Registering at CREATE TABLE time
        // would buy nothing.
        if (!database.Options.KeyRangeShardingEnabled)
            RefuseKeyRangeSpaceUnderHashRouting(database, store.RowKeySpace, tableSchema.Name);
        else
        {
            await database.Kahuna.Kahuna.RegisterKeyRangeAsync(store.RowKeySpace);

            // The out-of-line values of a table live in their own key space. Registering it beside the
            // row space lets it split on its own load instead of staying hash-placed on one partition
            // while the rows it belongs to are split across several. Unconditional: a table cannot know
            // in advance whether it will ever store a value out of line.
            await database.Kahuna.Kahuna.RegisterKeyRangeAsync(store.LargeValueKeySpace);
        }

        // Build a column-ID→type lookup used by IsIndexRangeable to gate index registration.
        // Every indexable type uses an ASCII order-preserving key encoding, so only missing or
        // unresolvable column IDs keep an index hash-routed.
        Dictionary<string, ColumnType>? columnTypeById =
            database.Options.KeyRangeShardingEnabled && tableSchema.Columns is { Count: > 0 }
                ? tableSchema.Columns.ToDictionary(c => c.Id, c => c.Type)
                : null;

        TableDescriptor tableDescriptor = new(
            tableSchema.Id ?? "",
            tableSchema.Name ?? "",
            tableSchema,
            store
        );

        // Prefer TableSchema.Indexes (replicated source of truth), fall back to the
        // legacy SystemSchema path for tables not yet migrated. LoadMetaAsync populates
        // TableSchema.Indexes in-memory via MigrateIndexesFromSystemSchema, so the
        // SystemSchema fallback is only reached for code paths that open a table descriptor
        // before LoadMetaAsync has run (e.g. unit tests that bypass LoadMetaAsync).
        //
        // The list is read once. The loop below awaits, and a schema change that runs meanwhile
        // publishes a new list instead of editing this one, then evicts the cached descriptor, so a
        // descriptor built from the older list is replaced on the next open.
        IReadOnlyList<TableIndexSchema> indexSource =
            tableSchema.Indexes is { Count: > 0 } liveIndexes
                ? liveIndexes
                : GetSystemObjectIndexes(database, tableSchema.Id ?? "").Select(
                    ix => new TableIndexSchema(ix.Id, ix.Name, ix.ColumnIds, ix.Type, ix.State, ix.StartOffset)
                ).ToList();

        LogRemovedIndexNameCollisions(tableSchema, indexSource);

        foreach (TableIndexSchema entry in indexSource)
        {
            string[] columnNames;
            BoundIndexExpression?[]? expressions = null;

            if (entry.KeyExpressions is { Length: > 0 } && entry.ColumnIds is not null)
            {
                // An expression index: each expression is bound to the current column names, and its
                // position gets the hidden key name the write paths and the planner read.
                Dictionary<string, string> nameById = (tableSchema.Columns ?? []).ToDictionary(c => c.Id, c => c.Name, StringComparer.Ordinal);
                (columnNames, expressions) = IndexExpressionBinder.BindKey(
                    entry.ColumnIds,
                    entry.KeyExpressions,
                    IndexExpressionBinder.ColumnsOf(tableSchema.Columns),
                    tableSchema.Name,
                    id => nameById.GetValueOrDefault(id));
            }
            else
            {
                columnNames = entry.ColumnIds is not null
                    ? MapColumnsIdsToNames(tableSchema.Columns, entry.ColumnIds)
                    : (entry.Columns ?? []);
            }

            // Resolve stored/payload (INCLUDE) column ids to names the same way as key columns.
            string[] includeColumnNames = entry.IncludeColumnIds is { Length: > 0 }
                ? MapColumnsIdsToNames(tableSchema.Columns, entry.IncludeColumnIds)
                : (entry.IncludeColumns.Length > 0 ? entry.IncludeColumns : []);

            switch (entry.Type)
            {
                case IndexType.Unique:
                case IndexType.Multi:
                case IndexType.Inverted:
                    // A GIN index (Inverted) takes the same projection: its entry keys are ordinary
                    // non-unique index keys over one string column, so the store treats them as such.
                    // In-memory projection: carries resolved column names, State, Type, and Id.
                    // The immutable Id is propagated so that KvId resolves to the stable identifier
                    // used as the Kahuna key segment — not the mutable name. ColumnIds and
                    // StartOffset are intentionally absent here; DDL and backfill read those from
                    // table.Schema.Indexes (or SystemSchema fallback), not from this descriptor.
                    tableDescriptor.MutateIndexes(indexes => indexes[entry.Name] =
                        // The comment rides the projection because SHOW CREATE TABLE renders from
                        // TableDescriptor.Indexes, not from the persisted TableSchema.Indexes.
                        new TableIndexSchema(entry.Name, columnNames, entry.Type, entry.State, id: entry.Id, columnDirections: entry.ColumnDirections, includeColumns: includeColumnNames, comment: entry.Comment, ownerConstraintId: entry.OwnerConstraintId, keyExpressions: entry.KeyExpressions, expressions: expressions));

                    // Register display name so duplicate-key errors show the human-readable
                    // name instead of the opaque immutable KvId stored in KV keys.
                    store.RegisterIndexName(entry.KvId, entry.Name);

                    // Register per-column sort directions so descending columns encode/scan inverted.
                    // Keyed by KvId to match the key segment; ascending-only indexes register null.
                    store.RegisterIndexDirections(entry.KvId, entry.ColumnDirections);

                    // Register this index's key space for key-range routing using the stable KvId
                    // so that range-routing registration survives a RENAME INDEX without a restart.
                    if (columnTypeById is not null && IsIndexRangeable(entry, columnTypeById))
                    {
                        await database.Kahuna.Kahuna.RegisterKeyRangeAsync(store.IndexKeySpace(entry.KvId));
                    }
                    break;

                default:
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Cannot load invalid type of index");
            }
        }

        // Keyed by the relation id rather than the storage id, so the counts of a materialized view
        // follow the view across a refresh that swaps its storage.
        if (indexUsage is not null)
            store.IndexUsage = indexUsage.Track(database.Id, tableSchema.Id ?? "", indexSource.Select(static ix => ix.KvId));

        // The planner reads statistics synchronously, and a node loads a table's persisted statistics
        // on first use. Without this wait, the first statement on each table after a restart is planned
        // with the default row counts, which can pick a much slower plan. The wait is bounded: past it
        // the statement plans with the defaults, and the load goes on in the background. This runs once
        // per descriptor, and a later descriptor of the same table finds the statistics loaded.
        if (statistics is not null && !string.IsNullOrEmpty(tableSchema.Id))
            await statistics.WaitForLoadAsync(database, tableDescriptor, StatisticsLoadWait).ConfigureAwait(false);

        Log.LogTableOpened(logger, tableSchema.Name!);

        return tableDescriptor;
    }

    /// <summary>
    /// Refuses to open a table under hash routing when Kahuna holds a range descriptor for its row
    /// space. Kahuna rebuilds its key-space registry from the replicated range map, so such a space
    /// stays key-range routed whatever this node's flag says, while the scan lock policy, the session
    /// anchor and the routing advice here would assume hash routing for it. That split state comes
    /// from turning <c>key_range_sharding</c> off on a cluster that used it; the startup check
    /// (<see cref="CamusDB.Core.Config.RoutingModeStartupCheck"/>) refuses that on the server host, and
    /// this is the last line for hosts and joins it cannot see. The range map is node-local and only
    /// ever lags, so it can hide a descriptor but never invent one: there are no false refusals.
    ///
    /// <para>The refusal is <see cref="CamusDBErrorCodes.InvalidInternalOperation"/>, which maps to HTTP
    /// 500. The configuration of this node is wrong and the caller cannot fix it, so the operator must
    /// see an error, and a load balancer can take the node out of service.</para>
    /// </summary>
    private static void RefuseKeyRangeSpaceUnderHashRouting(DatabaseDescriptor database, string rowKeySpace, string? tableName)
    {
        foreach (KahunaKeySpaceRangesResponse space in database.Kahuna.Kahuna.GetRangeMap(rowKeySpace).KeySpaces)
        {
            if (space.Descriptors.Count == 0 || !string.Equals(space.KeySpace, rowKeySpace, StringComparison.Ordinal))
                continue;

            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Table '{tableName}' is stored under key-range routing, but key_range_sharding is off on this node. " +
                "A cluster's routing mode is fixed when it is created: set key_range_sharding to true on every node, " +
                "or remove it so the node follows the cluster's recorded mode.");
        }
    }

    /// <summary>
    /// Returns true when this index's key columns are safe to place in a Kahuna key-range space.
    /// All column types now encode to pure ASCII end-to-end — numeric/bool/id are inherently ASCII,
    /// and <see cref="KeyEncoder"/> encodes String with an ordered ASCII alphabet so its UTF-8 byte
    /// order matches the UTF-16-ordinal order the in-memory path uses. The only disqualifier left is
    /// missing/unresolvable column IDs (conservative fallback: keep hash-routed).
    /// </summary>
    internal static bool IsIndexRangeable(TableIndexSchema entry, Dictionary<string, ColumnType> typeById)
    {
        if (entry.ColumnIds is not { Length: > 0 })
            return false;

        for (int i = 0; i < entry.ColumnIds.Length; i++)
        {
            string colId = entry.ColumnIds[i];

            // An expression position: its result type has an ordered key encoding (the binder refuses
            // any other), and every such encoding is ASCII, like a column's.
            if (colId == IndexKeyExpression.ColumnIdMarker && HasKeyExpressionAt(entry, i))
                continue;

            if (!typeById.TryGetValue(colId, out _))
                return false; // unknown column — conservative
        }
        return true;
    }

    private static bool HasKeyExpressionAt(TableIndexSchema entry, int position)
    {
        if (entry.KeyExpressions is not { } keyExpressions)
            return false;

        foreach (IndexKeyExpression keyExpression in keyExpressions)
        {
            if (keyExpression.Position == position)
                return true;
        }

        return false;
    }

    /// <summary>
    /// Logs each index definition that <see cref="TableSchema.Indexes"/> removed on load because a later
    /// definition has the same name with letter case ignored, so the operator can create the index again
    /// under another name. The record is cleared when it is taken, so a table logs it one time per load.
    /// A column that no longer exists is shown by its id.
    /// </summary>
    private void LogRemovedIndexNameCollisions(TableSchema tableSchema, IReadOnlyList<TableIndexSchema> kept)
    {
        if (tableSchema.TakeRemovedIndexNameCollisions() is not { } removed)
            return;

        foreach (TableIndexSchema index in removed)
        {
            string keptName = index.Name;
            foreach (TableIndexSchema candidate in kept)
            {
                if (string.Equals(candidate.Name, index.Name, StringComparison.OrdinalIgnoreCase))
                    keptName = candidate.Name;
            }

            string columns = index.KeyExpressions is { Length: > 0 }
                ? "expression key"
                : string.Join(", ", (index.ColumnIds ?? index.Columns ?? []).Select(id =>
                    tableSchema.Columns?.Find(c => string.Equals(c.Id, id, StringComparison.Ordinal))?.Name ?? id));

            Log.LogIndexNameCollisionRemoved(logger, tableSchema.Name ?? "", index.Name, columns, keptName);
        }
    }

    private static string[] MapColumnsIdsToNames(List<TableColumnSchema>? columns, string[] columnIds)
    {
        string[] columnNames = new string[columnIds.Length];

        for (int i = 0; i < columnIds.Length; i++)
        {
            foreach (TableColumnSchema column in columns!)
            {
                if (column.Id == columnIds[i])
                {
                    if (string.IsNullOrEmpty(column.Name))
                        throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, "Table system data is corrupt");

                    columnNames[i] = column.Name;
                }
            }
        }

        return columnNames;
    }

    private static List<DatabaseIndexObject> GetSystemObjectIndexes(DatabaseDescriptor database, string tableId)
    {
        List<DatabaseIndexObject> indexes = new();

        foreach (KeyValuePair<string, DatabaseIndexObject> index in database.SystemSchema.Indexes)
        {
            if (index.Value.TableId == tableId)
                indexes.Add(index.Value);
        }

        return indexes;
    }
}
