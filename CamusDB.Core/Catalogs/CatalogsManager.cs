
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Serializer;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using System.Text.Json;

namespace CamusDB.Core.Catalogs;

/// <summary>
/// The entry point to a database's catalog: the tables, views, indexes, constraints and comments
/// that describe what the database contains. Callers across the engine hold one of these, so it
/// stays the stable surface while the work behind it is divided by responsibility.
///
/// <para><b>This class delegates and does nothing else.</b> Every member is a one-line forward to
/// one of the collaborators below. Adding logic here is the mistake to avoid: it is the one type
/// that everything reaches, so anything placed here is reachable from everywhere.</para>
///
/// <para><b>Who owns what</b></para>
/// <list type="table">
/// <item><term><see cref="RelationCatalog"/></term><description>create, alter, drop, rename, relink
/// and truncate a relation</description></item>
/// <item><term><see cref="ViewCatalog"/></term><description>views and materialized-view
/// state</description></item>
/// <item><term><see cref="TableCommentWriter"/></term><description>COMMENT ON, single-node
/// path</description></item>
/// <item><term><c>Replication.SchemaElementReplicator</c></term><description>column, index,
/// constraint, settings and comment deltas</description></item>
/// <item><term><c>Replication.SchemaChangeEntryFactory</c></term><description>builds every
/// <see cref="Catalogs.Models.SchemaChangeLogEntry"/>; nothing else constructs one</description></item>
/// <item><term><c>Replication.SchemaChangePublisher</c></term><description>the Raft round-trip and
/// the ack gates</description></item>
/// <item><term><c>Apply.*</c></term><description>applies a committed delta to in-memory schema; by
/// construction it cannot reach KV</description></item>
/// <item><term><c>Meta.*</c></term><description>key construction, KV reads and writes, the load
/// path, the checkpoint, and the per-object record stores</description></item>
/// </list>
///
/// <para><b>The rule that shapes the whole package:</b> applying a delta and persisting it are
/// separate, and must stay separate. Apply runs inside the schema partition's commit pipeline on
/// every node; a KV write from there re-enters the same partition and deadlocks it. The proposer
/// persists afterwards. No type under <c>Catalogs.Apply</c> takes an <c>IKahuna</c> or a
/// <c>KvTransaction</c>, so the compiler holds that line rather than a comment.</para>
///
/// <para>One instance serves every database in the engine. The collaborators hold no per-database
/// state; each takes the <see cref="CommandsExecutor.Models.DatabaseDescriptor"/> it acts on.</para>
/// </summary>
public sealed class CatalogsManager
{
    private readonly ILogger<ICamusDB> logger;

    private readonly SchemaCheckpointWriter checkpoints;

    private readonly SchemaChangePublisher publisher;

    private readonly SchemaElementReplicator elements;

    private readonly RelationCatalog relations;

    private readonly ViewCatalog views;

    private readonly SequenceCatalog sequences;

    private readonly ExtensionCatalog extensions;

    private readonly InlineFunctionProposals functions;

    private readonly InlineProcedureProposals procedures;

    private readonly PublicExecuteProposals publicExecute;

    /// <summary>
    /// Test hook, written through to <see cref="SchemaCheckpointWriter"/>: when non-null, every
    /// checkpoint persist throws it instead of writing, so a test can drive the exhausted-retry path
    /// without a real KV fault. Kept on the facade because that is where the tests reach it.
    /// </summary>
    internal Exception? TestPersistCheckpointException {
        get => checkpoints.TestPersistCheckpointException;
        set => checkpoints.TestPersistCheckpointException = value;
    }

    /// <summary>
    /// Test hook, written through to <see cref="SchemaCheckpointWriter.TestFailCheckpointOf"/>: the entries
    /// whose checkpoint fails every attempt. Null in production.
    /// </summary>
    internal Func<SchemaChangeLogEntry, bool>? TestFailCheckpointOf {
        get => checkpoints.TestFailCheckpointOf;
        set => checkpoints.TestFailCheckpointOf = value;
    }

    /// <summary>
    /// Test hook, written through to <see cref="SchemaCheckpointWriter.TestSkipCatchUp"/>: the schema leader does
    /// not write a checkpoint that is behind the version it applied. False in production.
    /// </summary>
    internal bool TestSkipCheckpointCatchUp {
        get => checkpoints.TestSkipCatchUp;
        set => checkpoints.TestSkipCatchUp = value;
    }

    /// <summary>Test-only; see <see cref="SchemaCheckpointWriter.CheckpointsThatClosedAGapForTesting"/>.</summary>
    internal int CheckpointsThatClosedAGapForTesting => checkpoints.CheckpointsThatClosedAGapForTesting;

    /// <summary>Test-only; see <see cref="SchemaCheckpointWriter.LostCheckpointsRepairedForTesting"/>.</summary>
    internal int LostCheckpointsRepairedForTesting => checkpoints.LostCheckpointsRepairedForTesting;

    /// <summary>Test-only; see <see cref="SchemaCheckpointWriter.CheckpointsCaughtUpForTesting"/>.</summary>
    internal int CheckpointsCaughtUpForTesting => checkpoints.CheckpointsCaughtUpForTesting;

    public CatalogsManager(ILogger<ICamusDB> logger)
    {
        this.logger = logger;

        checkpoints = new(logger);
        publisher = new(checkpoints, logger);
        elements = new(publisher);
        relations = new(publisher);
        views = new(publisher);
        sequences = new(publisher);
        extensions = new(publisher);
        functions = new(publisher);
        procedures = new(publisher);
        publicExecute = new(publisher);
    }

    // -----------------------------------------------------------------------
    // Schema persistence
    // -----------------------------------------------------------------------

    // Persisting one catalog object is delegated to SchemaMetaStore, which owns the pairing of
    // every object write with the schema-version bump and the "never under the schema lock"
    // assertion. These entry points exist because callers across the engine hold a CatalogsManager,
    // not the store.

    public async Task PersistMetaAsync(DatabaseDescriptor database, KvTransaction tx)
        => await SchemaMetaStore.PersistMetaAsync(database, tx).ConfigureAwait(false);

    public async Task PersistSystemMetaAsync(DatabaseDescriptor database, KvTransaction tx)
        => await SchemaMetaStore.PersistSystemMetaAsync(database, tx).ConfigureAwait(false);

    public async Task PersistSchemaSequenceAsync(DatabaseDescriptor database, SequenceSchema sequenceSchema, KvTransaction tx)
        => await SchemaMetaStore.PersistSchemaSequenceAsync(database, sequenceSchema, tx).ConfigureAwait(false);

    public async Task DeleteSchemaSequenceAsync(DatabaseDescriptor database, string sequenceId, KvTransaction tx)
        => await SchemaMetaStore.DeleteSchemaSequenceAsync(database, sequenceId, tx).ConfigureAwait(false);

    public async Task PersistSchemaViewAsync(DatabaseDescriptor database, ViewSchema viewSchema, KvTransaction tx)
        => await SchemaMetaStore.PersistSchemaViewAsync(database, viewSchema, tx).ConfigureAwait(false);

    public async Task DeleteSchemaViewAsync(DatabaseDescriptor database, string viewId, KvTransaction tx)
        => await SchemaMetaStore.DeleteSchemaViewAsync(database, viewId, tx).ConfigureAwait(false);

    public async Task PersistSchemaTableAsync(DatabaseDescriptor database, TableSchema tableSchema, KvTransaction tx)
        => await SchemaMetaStore.PersistSchemaTableAsync(database, tableSchema, tx).ConfigureAwait(false);

    public async Task PersistSchemaTableAsync(DatabaseDescriptor database, TableSchema tableSchema, long schemaVersion, KvTransaction tx)
        => await SchemaMetaStore.PersistSchemaTableAsync(database, tableSchema, schemaVersion, tx).ConfigureAwait(false);

    public async Task PersistDroppedTableAsync(DatabaseDescriptor database, string tableId, KvTransaction tx)
        => await SchemaMetaStore.PersistDroppedTableAsync(database, tableId, tx).ConfigureAwait(false);

    public Task PersistDroppedTableAsync(DatabaseDescriptor database, string tableId, long schemaVersion, KvTransaction tx)
        => SchemaMetaStore.PersistDroppedTableAsync(database, tableId, schemaVersion, tx);

    public async Task PersistDroppedTableAsync(
        DatabaseDescriptor database, string tableId, long schemaVersion, KvTransaction tx,
        bool deferred, string formerName, HLCTimestamp droppedAt)
        => await SchemaMetaStore.PersistDroppedTableAsync(
            database, tableId, schemaVersion, tx, deferred, formerName, droppedAt).ConfigureAwait(false);

    /// <summary>
    /// Loads <c>Schema.Tables</c>, <c>Schema.Views</c> and <c>SystemSchema</c> from KV into the
    /// in-memory descriptor. See <see cref="SchemaLoader"/> for the ordering rules this obeys.
    /// </summary>
    public async Task LoadMetaAsync(DatabaseDescriptor database)
        => await SchemaLoader.LoadMetaAsync(database, logger).ConfigureAwait(false);

    internal static SchemaCheckpoint LoadSchemaCheckpoint(ReadOnlySpan<byte> buffer)
        => SchemaLoader.LoadSchemaCheckpoint(buffer);

    /// <summary>
    /// Reloads the in-memory schema from the durable KV checkpoint when the checkpoint version is
    /// ahead of memory — the repair for committed schema deltas that were never delivered to this
    /// node. Returns true only when a newer snapshot was installed. See
    /// <see cref="SchemaFreshnessReconciler"/> for the delivery gap this closes.
    /// <paramref name="cancellationToken"/> reaches the transaction start and the KV reads, which wait
    /// for a partition leader.
    /// </summary>
    public async Task<bool> ReconcileSchemaFreshnessAsync(
        DatabaseDescriptor database, long cooldownMs = 0, CancellationToken cancellationToken = default)
        => await SchemaFreshnessReconciler.TryReconcileAsync(database, cooldownMs, logger, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Brings the schema of a node that took its schema lease again up to the durable checkpoint, before
    /// the node runs a statement (<see cref="Storage.Kv.NodeSchemaLease"/>). Unlike
    /// <see cref="ReconcileSchemaFreshnessAsync"/> it never skips its probe because another one runs.
    /// </summary>
    private async Task ReconcileSchemaAfterLeaseLapseAsync(DatabaseDescriptor database, CancellationToken cancellationToken)
        => await SchemaFreshnessReconciler.TryReconcileAsync(database, 0, logger, cancellationToken, waitForTurn: true).ConfigureAwait(false);

    /// <summary>
    /// Makes sure that this node holds its schema lease before a statement reads the catalog
    /// (<see cref="Storage.Kv.NodeSchemaLease"/>). A node that could not be reached may have been skipped by the
    /// schema leader, and nothing on the node can tell: the fence of the table open knows only of entries that
    /// were delivered. So a node whose lease ran out takes it again and reloads the schema first.
    ///
    /// <para>The reload replaces the shared schema. A statement that reads the view of an edition then refreshes
    /// the view (<see cref="Editions.EditionScope.RefreshAsync"/>); without that it would go on with the catalog
    /// from before the lease ran out, and write rows that lack what the missed changes added.</para>
    ///
    /// <para>Costs one read of a tick counter while the lease is valid.</para>
    /// </summary>
    internal ValueTask RequireSchemaLeaseAsync(DatabaseDescriptor database) =>
        database.SchemaLease.TryUse() ? ValueTask.CompletedTask : TakeSchemaLeaseAsync(database);

    private async ValueTask TakeSchemaLeaseAsync(DatabaseDescriptor database)
    {
        await database.SchemaLease.AcquireAsync(
            ct => ReconcileSchemaAfterLeaseLapseAsync(database, ct), CancellationToken.None).ConfigureAwait(false);

        await Editions.EditionScope.RefreshAsync(database).ConfigureAwait(false);
    }

    /// <summary>
    /// Copies the source database's metadata namespace into the branch's namespace, as-of
    /// <paramref name="forkT"/>. See <see cref="BranchMetaCopier"/> for the snapshot and locking
    /// contract the caller must satisfy.
    /// </summary>
    public async Task CopyMetaForBranchAsync(DatabaseDescriptor source, string branchDbId, HLCTimestamp forkT)
        => await BranchMetaCopier.CopyMetaForBranchAsync(source, branchDbId, forkT).ConfigureAwait(false);


    // -----------------------------------------------------------------------
    // Relations
    // -----------------------------------------------------------------------

    /// <summary>
    /// Adds a new table to the database schema together with its inline indexes and constraints.
    /// <paramref name="tableId"/> is pre-allocated by the proposer and carried verbatim, so every
    /// node applies the same id; a follower must never generate one.
    /// </summary>
    public Task<TableSchema> CreateTable(
        DatabaseDescriptor database,
        CreateTableTicket ticket,
        KvTransaction tx,
        string tableId,
        SchemaElementState foreignKeyState = SchemaElementState.Public)
        => relations.CreateTable(database, ticket, tx, tableId, foreignKeyState);

    /// <summary>Adds or removes a column on an existing table.</summary>
    public Task<TableSchema> AlterTable(DatabaseDescriptor database, AlterColumnTicket ticket, KvTransaction tx)
        => relations.AlterTable(database, ticket, tx);

    /// <summary>
    /// Removes a table from the schema. A deferred drop detaches the relation but retains its
    /// key-space, writing an orphan record in the same transaction so the data stays reclaimable. A drop
    /// with <paramref name="purge"/> writes a purge record there instead and returns it; see
    /// <see cref="RelationCatalog.DropTableSchema"/>.
    /// </summary>
    internal Task<DeferredPurgeRecord?> DropTableSchema(
        DatabaseDescriptor database, string tableName, string tableId, KvTransaction tx, bool deferred = false, DroppedTableData? purge = null)
        => relations.DropTableSchema(database, tableName, tableId, tx, deferred, purge);

    public TableSchema GetTableSchema(DatabaseDescriptor database, string tableName)
        => relations.GetTableSchema(database, tableName);

    public bool TableExists(DatabaseDescriptor database, string tableName)
        => relations.TableExists(database, tableName);

    public async Task<TableSchema> RelinkTable(DatabaseDescriptor database, OrphanTableRecord orphan, string newName, KvTransaction tx)
        => await relations.RelinkTable(database, orphan, newName, tx).ConfigureAwait(false);

    public async Task<TableSchema> RelinkRetiredContents(
        DatabaseDescriptor database, OrphanTableRecord orphan, string newTableId, string newName, KvTransaction tx)
        => await relations.RelinkRetiredContents(database, orphan, newTableId, newName, tx).ConfigureAwait(false);

    public async Task RecordRelinkTargetAsync(DatabaseDescriptor database, OrphanTableRecord orphan, string targetId)
        => await relations.RecordRelinkTargetAsync(database, orphan, targetId).ConfigureAwait(false);

    public Task RegisterTableSystemObjectAsync(DatabaseDescriptor database, TableSchema tableSchema)
        => relations.RegisterTableSystemObjectAsync(database, tableSchema);

    public Task<bool> RenameTable(
        DatabaseDescriptor database, RenameTableTicket ticket, KvTransaction tx,
        Dictionary<string, ViewDefinition>? dependentViews = null)
        => relations.RenameTable(database, ticket, tx, dependentViews);

    public async Task<bool> RenameIndexInTableAsync(
        DatabaseDescriptor database,
        AlterIndexTicket ticket,
        KvTransaction tx
    )
        => await relations.RenameIndexInTableAsync(database, ticket, tx).ConfigureAwait(false);

    public async Task TruncateTableContentsAsync(
        DatabaseDescriptor database,
        string tableId,
        string tableName,
        string expectedStorageId,
        long expectedContentsGeneration,
        string newStorageId,
        HLCTimestamp contentsValidFrom,
        string[] retiredIndexIds,
        string[] newIndexIds)
        => await relations.TruncateTableContentsAsync(
            database, tableId, tableName, expectedStorageId, expectedContentsGeneration,
            newStorageId, contentsValidFrom, retiredIndexIds, newIndexIds).ConfigureAwait(false);

    // -----------------------------------------------------------------------
    // Views
    // -----------------------------------------------------------------------

    public static bool ViewExists(DatabaseDescriptor database, string viewName)
        => ViewCatalog.ViewExists(database, viewName);

    public async Task CreateViewAsync(
        DatabaseDescriptor database,
        string viewId,
        string viewName,
        ViewDefinition definition,
        string? comment,
        bool replace,
        long? expectedGeneration = null)
        => await views.CreateViewAsync(database, viewId, viewName, definition, comment, replace, expectedGeneration).ConfigureAwait(false);

    /// <summary>
    /// Sends the schema changes this node builds to the schema leader when this node does not lead;
    /// see <see cref="SchemaChangePublisher.ForwardWhenNotLeader"/>. Called once at startup in cluster
    /// mode.
    /// </summary>
    internal void SetSchemaChangeForwarder(Func<DatabaseDescriptor, SchemaChangeLogEntry, Task<bool?>> forward)
        => publisher.ForwardWhenNotLeader = forward;

    /// <summary>
    /// How often a forwarded schema change that waits for this node's DDL gate checks that this node still
    /// leads the schema log.
    /// </summary>
    private static readonly TimeSpan ForwardedDeltaLeaderCheckInterval = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Publishes a schema change a follower built and forwarded, as the schema leader. Returns the
    /// version it was committed at, or null when this node stopped being the leader while the change
    /// waited for the DDL gate; the follower then tries the leader again.
    /// </summary>
    /// <remarks>
    /// <para>The payload is wrapped at this node's version and checked again under the DDL gate and the
    /// schema lock, as a local proposal is, then published. The follower checked it against its own
    /// schema, which can be behind; each payload carries the preconditions its apply checks, so a
    /// stale one is refused here or in log order. A refusal is raised to the follower with its code.</para>
    ///
    /// <para><b>Why the wait for the gate ends with the leadership.</b> The follower holds its own DDL gate
    /// until this call answers. When leadership moves to that follower during the wait, the statement that
    /// holds the gate here forwards its change to the follower and waits for the follower's gate, so each
    /// node waits for the other. The answer "not the leader" frees the follower's gate.</para>
    /// </remarks>
    internal async Task<long?> PublishForwardedSchemaDeltaAsync(DatabaseDescriptor database, SchemaOp op, byte[] payload, HLCTimestamp ts)
    {
        while (!await database.SchemaDdlSemaphore.WaitAsync(ForwardedDeltaLeaderCheckInterval).ConfigureAwait(false))
        {
            if (!await database.Kahuna.AmISchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false))
                return null;
        }

        try
        {
            SchemaChangeLogEntry entry;

            await database.Schema.AcquireLockAsync().ConfigureAwait(false);
            try
            {
                entry = new SchemaChangeLogEntry
                {
                    Ts = ts,
                    Database = database.Id,
                    FromVersion = database.Schema.SchemaVersion,
                    ToVersion = database.Schema.SchemaVersion + 1,
                    Op = op,
                    Payload = payload,
                };

                SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
            }
            finally
            {
                database.Schema.ReleaseLock();
            }

            await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
            return entry.ToVersion;
        }
        finally
        {
            database.SchemaDdlSemaphore.Release();

            // The statement runs on the follower, so no statement of this node gives the leadership up after
            // a checkpoint that could not be written. A degraded leader would refuse every later schema change.
            await StepDownIfRequestedAsync(database).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Gives up the schema leadership of <paramref name="database"/> when a checkpoint that could not be
    /// written left this node degraded, so that a healthy node takes it. For the schema changes that no
    /// statement of this node surrounds: a forwarded one, and the decision of a change set. Never throws; the
    /// caller holds no DDL gate.
    /// </summary>
    internal async Task StepDownIfRequestedAsync(DatabaseDescriptor database)
    {
        try
        {
            await database.FireDeferredSchemaStepDownAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Schema partition step-down after persist exhaustion failed for database {DbName}", database.Name);
        }
    }

    /// <summary>
    /// Proposes one entry of a transactional change set (pending, publish or abort) and waits until this
    /// node applied it. The caller holds the DDL gate semaphore and no schema lock. See
    /// <c>Transactional.ChangeSetCommitter</c>.
    /// </summary>
    internal Task ProposeChangeSetEntryAsync(DatabaseDescriptor database, SchemaChangeLogEntry entry, bool forwardWhenNotLeader = true)
        => publisher.ReplicateAndWaitLocalApplyAsync(database, entry, forwardWhenNotLeader);

    /// <summary>
    /// Test-only. Commits a view creation through the schema log without taking this node's DDL gate,
    /// the way a delta proposed on another node arrives while a DDL here holds the gate. Production
    /// code creates views through <see cref="CreateViewAsync"/>, which takes the gate.
    /// </summary>
    internal async Task CreateViewAsAnotherNodeForTesting(
        DatabaseDescriptor database, string viewId, string viewName, ViewDefinition definition)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.CreateViewEntry(database, viewId, viewName, definition, comment: null, replace: false);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    public async Task DropViewAsync(DatabaseDescriptor database, string viewName, string? expectedViewId = null)
        => await views.DropViewAsync(database, viewName, expectedViewId).ConfigureAwait(false);

    public async Task RenameViewAsync(
        DatabaseDescriptor database, string viewName, string newName,
        Dictionary<string, ViewDefinition>? dependentViews = null)
        => await views.RenameViewAsync(database, viewName, newName, dependentViews).ConfigureAwait(false);

    public async Task SetViewDefinitionAsync(
        DatabaseDescriptor database, string viewName, ViewDefinition definition, long? expectedGeneration = null)
        => await views.SetViewDefinitionAsync(database, viewName, definition, expectedGeneration).ConfigureAwait(false);

    public async Task SetViewCommentAsync(DatabaseDescriptor database, string viewName, string? comment)
        => await views.SetViewCommentAsync(database, viewName, comment).ConfigureAwait(false);

    public async Task SetMaterializedViewStateAsync(
        DatabaseDescriptor database,
        string tableId,
        bool isPopulated,
        HLCTimestamp? refreshedAt,
        string? swapToTableId = null,
        HLCTimestamp publishHlc = default,
        long? expectedMetadataGeneration = null)
        => await views.SetMaterializedViewStateAsync(
            database, tableId, isPopulated, refreshedAt, swapToTableId, publishHlc,
            expectedMetadataGeneration).ConfigureAwait(false);

    // -----------------------------------------------------------------------
    // Sequences
    // -----------------------------------------------------------------------
    //
    // These move the replicated catalog record only. The Kahuna counter behind a sequence is not a
    // KV key and is created, updated and deleted by SequenceDdlService around these calls.

    public static bool SequenceExists(DatabaseDescriptor database, string sequenceName)
        => SequenceCatalog.SequenceExists(database, sequenceName);

    public async Task CreateSequenceAsync(DatabaseDescriptor database, SequenceSchema sequence)
        => await sequences.CreateSequenceAsync(database, sequence).ConfigureAwait(false);

    public async Task<string> DropSequenceAsync(DatabaseDescriptor database, string sequenceName)
        => await sequences.DropSequenceAsync(database, sequenceName).ConfigureAwait(false);

    public async Task RenameSequenceAsync(DatabaseDescriptor database, string sequenceName, string newName)
        => await sequences.RenameSequenceAsync(database, sequenceName, newName).ConfigureAwait(false);

    public async Task AlterSequenceAsync(DatabaseDescriptor database, SchemaAlterSequencePayload payload)
        => await sequences.AlterSequenceAsync(database, payload).ConfigureAwait(false);

    /// <summary>
    /// Applies a COMMENT ON and persists it on the single-node path. See
    /// <see cref="TableCommentWriter"/> for the compensating rollback this relies on.
    /// </summary>
    public async Task SetTableCommentAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        CommentTarget target,
        string? elementName,
        string? comment)
        => await TableCommentWriter.SetTableCommentAsync(database, table, target, elementName, comment).ConfigureAwait(false);

    // -----------------------------------------------------------------------
    // Element-level replicated DDL
    // -----------------------------------------------------------------------
    //
    // SchemaElementReplicator owns the take-lock / build / validate / release / replicate sequence
    // these all share. These entry points exist because callers across the engine hold a
    // CatalogsManager rather than the replicator.

    public async Task ReplicateIndexChangeAsync(
        DatabaseDescriptor database,
        AlterIndexTicket ticket,
        TableDescriptor table,
        KvTransaction tx
    )
        => await elements.ReplicateIndexChangeAsync(database, ticket, table, tx).ConfigureAwait(false);

    public async Task ReplicateAddColumnInStateAsync(
        DatabaseDescriptor database,
        string tableName,
        ColumnInfo column,
        SchemaElementState initialState
    )
        => await elements.ReplicateAddColumnInStateAsync(database, tableName, column, initialState).ConfigureAwait(false);

    public async Task ReplicateElementStateAsync(
        DatabaseDescriptor database,
        string tableName,
        string elementName,
        SchemaElementState targetState,
        SchemaElementKind elementKind = SchemaElementKind.Column
    )
        => await elements.ReplicateElementStateAsync(database, tableName, elementName, targetState, elementKind).ConfigureAwait(false);

    public async Task ReplicateAddIndexInStateAsync(
        DatabaseDescriptor database,
        string tableName,
        IndexBuildInfo indexBuildInfo,
        SchemaElementState initialState
    )
        => await elements.ReplicateAddIndexInStateAsync(database, tableName, indexBuildInfo, initialState).ConfigureAwait(false);

    public async Task ReplicateDropIndexAsync(DatabaseDescriptor database, string tableName, string indexName)
        => await elements.ReplicateDropIndexAsync(database, tableName, indexName).ConfigureAwait(false);

    public async Task ReplicateSetTableSettingsAsync(
        DatabaseDescriptor database,
        string tableName,
        IReadOnlyDictionary<string, string> settings,
        IReadOnlyCollection<string>? removedKeys = null)
        => await elements.ReplicateSetTableSettingsAsync(database, tableName, settings, removedKeys).ConfigureAwait(false);

    public async Task ReplicateSetCommentAsync(
        DatabaseDescriptor database,
        string tableName,
        CommentTarget target,
        string? elementName,
        string? comment)
        => await elements.ReplicateSetCommentAsync(database, tableName, target, elementName, comment).ConfigureAwait(false);

    public async Task ReplicateAddCheckConstraintAsync(
        DatabaseDescriptor database,
        string tableName,
        string constraintName,
        string expression,
        string[] referencedColumns)
        => await elements.ReplicateAddCheckConstraintAsync(database, tableName, constraintName, expression, referencedColumns).ConfigureAwait(false);

    public async Task ReplicateDropCheckConstraintAsync(
        DatabaseDescriptor database,
        string tableName,
        string constraintName)
        => await elements.ReplicateDropCheckConstraintAsync(database, tableName, constraintName).ConfigureAwait(false);

    internal async Task ReplicateAddForeignKeyAsync(
        DatabaseDescriptor database,
        string tableName,
        string tableId,
        ForeignKeySchema foreignKey,
        string? claimedIndexId)
        => await elements.ReplicateAddForeignKeyAsync(database, tableName, tableId, foreignKey, claimedIndexId).ConfigureAwait(false);

    /// <summary>Proposes <c>CREATE TRIGGER</c>; see <c>SchemaElementReplicator.ReplicateCreateTriggerAsync</c>.</summary>
    internal async Task ReplicateCreateTriggerAsync(
        DatabaseDescriptor database,
        string tableName,
        string tableId,
        TriggerDefinition trigger,
        Action<Schema>? check = null)
        => await elements.ReplicateCreateTriggerAsync(database, tableName, tableId, trigger, check).ConfigureAwait(false);

    /// <summary>Proposes <c>CREATE EXTENSION</c>; see <see cref="ExtensionCatalog.CreateExtensionAsync"/>.</summary>
    internal async Task CreateExtensionAsync(DatabaseDescriptor database, ExtensionDefinition extension)
        => await extensions.CreateExtensionAsync(database, extension).ConfigureAwait(false);

    /// <summary>Proposes <c>ALTER EXTENSION ... UPDATE</c>; see <see cref="ExtensionCatalog.UpdateExtensionAsync"/>.</summary>
    internal async Task<bool> UpdateExtensionAsync(
        DatabaseDescriptor database, ExtensionDefinition extension, Action<Schema, ExtensionDefinition, ExtensionDefinition> checkDependents)
        => await extensions.UpdateExtensionAsync(database, extension, checkDependents).ConfigureAwait(false);

    /// <summary>Proposes <c>DROP EXTENSION</c>; see <see cref="ExtensionCatalog.DropExtensionAsync"/>.</summary>
    internal async Task DropExtensionAsync(
        DatabaseDescriptor database, string extensionName, Action<Schema, ExtensionDefinition> checkDependents)
        => await extensions.DropExtensionAsync(database, extensionName, checkDependents).ConfigureAwait(false);

    /// <summary>Proposes <c>CREATE [OR REPLACE] FUNCTION</c>; see <see cref="InlineFunctionProposals.CreateOrReplaceAsync"/>.</summary>
    internal async Task<bool> CreateOrReplaceFunctionAsync(
        DatabaseDescriptor database,
        InlineFunctionDefinition function,
        bool replace,
        Action<Schema> checkNew,
        Action<Schema, InlineFunctionDefinition, InlineFunctionDefinition> checkReplace)
        => await functions.CreateOrReplaceAsync(database, function, replace, checkNew, checkReplace).ConfigureAwait(false);

    /// <summary>Proposes <c>DROP FUNCTION</c>; see <see cref="InlineFunctionProposals.DropAsync"/>.</summary>
    internal async Task DropFunctionAsync(DatabaseDescriptor database, string functionName, Action<Schema, InlineFunctionDefinition> check)
        => await functions.DropAsync(database, functionName, check).ConfigureAwait(false);

    /// <summary>Proposes <c>ALTER FUNCTION ... OWNER TO</c>; see <see cref="InlineFunctionProposals.SetOwnerAsync"/>.</summary>
    internal async Task SetFunctionOwnerAsync(
        DatabaseDescriptor database, string functionName, string? owner, string? ownerId, HLCTimestamp now, Action<Schema, InlineFunctionDefinition> check)
        => await functions.SetOwnerAsync(database, functionName, owner, ownerId, now, check).ConfigureAwait(false);

    /// <summary>Proposes <c>CREATE [OR REPLACE] PROCEDURE</c>; see <see cref="InlineProcedureProposals.CreateOrReplaceAsync"/>.</summary>
    internal async Task<bool> CreateOrReplaceProcedureAsync(
        DatabaseDescriptor database,
        InlineProcedureDefinition procedure,
        bool replace,
        Action<Schema> checkNew,
        Action<InlineProcedureDefinition> checkReplace)
        => await procedures.CreateOrReplaceAsync(database, procedure, replace, checkNew, checkReplace).ConfigureAwait(false);

    /// <summary>Proposes <c>DROP PROCEDURE</c>; see <see cref="InlineProcedureProposals.DropAsync"/>.</summary>
    internal async Task DropProcedureAsync(DatabaseDescriptor database, string procedureName, Action<InlineProcedureDefinition> check)
        => await procedures.DropAsync(database, procedureName, check).ConfigureAwait(false);

    /// <summary>Proposes <c>ALTER PROCEDURE ... OWNER TO</c>; see <see cref="InlineProcedureProposals.SetOwnerAsync"/>.</summary>
    internal async Task SetProcedureOwnerAsync(
        DatabaseDescriptor database, string procedureName, string? owner, string? ownerId, HLCTimestamp now, Action<InlineProcedureDefinition> check)
        => await procedures.SetOwnerAsync(database, procedureName, owner, ownerId, now, check).ConfigureAwait(false);

    /// <summary>Proposes <c>GRANT</c> or <c>REVOKE EXECUTE</c> for <c>PUBLIC</c>; see <see cref="PublicExecuteProposals.SetAsync"/>.</summary>
    internal async Task<bool> SetPublicExecuteAsync(
        DatabaseDescriptor database, ExecutableRoutine routine, bool isPublic, HLCTimestamp now, Action<ExecutableRoutine> check)
        => await publicExecute.SetAsync(database, routine, isPublic, now, check).ConfigureAwait(false);

    /// <summary>Proposes <c>DROP TRIGGER</c>; see <c>SchemaElementReplicator.ReplicateDropTriggerAsync</c>.</summary>

    internal async Task ReplicateDropTriggerAsync(
        DatabaseDescriptor database, string tableName, string triggerName, Action<TableSchema, TriggerDefinition>? check = null)
        => await elements.ReplicateDropTriggerAsync(database, tableName, triggerName, check).ConfigureAwait(false);

    public async Task ReplicateSetColumnStorageAsync(
        DatabaseDescriptor database,
        string tableName,
        string columnName,
        ColumnStorageStrategy storage)
        => await elements.ReplicateSetColumnStorageAsync(database, tableName, columnName, storage).ConfigureAwait(false);

    /// <summary>Sets or clears the <c>USING</c> expression of one column; see <see cref="Models.SchemaOp.SetColumnUsing"/>.</summary>
    internal async Task ReplicateSetColumnUsingAsync(
        DatabaseDescriptor database,
        string tableName,
        string columnId,
        ColumnUsingExpression? expression)
        => await elements.ReplicateSetColumnUsingAsync(database, tableName, columnId, expression).ConfigureAwait(false);

    public async Task ReplicateSetColumnNotNullAsync(
        DatabaseDescriptor database,
        string tableName,
        string columnName,
        bool notNull,
        string? constraintName)
        => await elements.ReplicateSetColumnNotNullAsync(database, tableName, columnName, notNull, constraintName).ConfigureAwait(false);

    /// <summary>
    /// Re-persists the complete in-memory schema in a single transaction. Called after log replay
    /// completes, to bring the on-disk checkpoint up to the version the replay reached. Returns false, and
    /// writes nothing, when the stored version is above the one in memory; see
    /// <see cref="SchemaCheckpointWriter.PersistFullSchemaCheckpointAsync"/>.
    /// </summary>
    public async Task<bool> PersistFullSchemaCheckpointAsync(DatabaseDescriptor database)
        => await checkpoints.PersistFullSchemaCheckpointAsync(database).ConfigureAwait(false);

    /// <summary>
    /// On the schema leader of a cluster, writes the full schema when the stored checkpoint is below the version
    /// in memory; see <see cref="SchemaCheckpointWriter.CatchUpCheckpointAsync"/>.
    /// </summary>
    internal async Task<bool> CatchUpSchemaCheckpointAsync(DatabaseDescriptor database, CancellationToken cancellationToken)
        => await checkpoints.CatchUpCheckpointAsync(database, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Writes the full schema of a node whose checkpoint failed every attempt and ends its degraded state; see
    /// <see cref="SchemaCheckpointWriter.RepairLostCheckpointAsync"/>.
    /// </summary>
    internal async Task<bool> RepairLostSchemaCheckpointAsync(DatabaseDescriptor database, CancellationToken cancellationToken)
        => await checkpoints.RepairLostCheckpointAsync(database, cancellationToken).ConfigureAwait(false);

    // -----------------------------------------------------------------------
    // Delta application
    // -----------------------------------------------------------------------
    //
    // The deltas themselves live under Catalogs/Apply/, which by construction cannot reach KV:
    // apply runs inside the schema partition's commit pipeline, and a write from there re-enters
    // the same partition and deadlocks it. These forwarders exist for the callers that hold a
    // CatalogsManager rather than the appliers.

    public static TableSchema? ApplySchemaDelta(Schema schema, SchemaChangeLogEntry entry)
        => SchemaDeltaApplier.ApplySchemaDelta(schema, entry);

    public static TableSchema? ApplySchemaDelta(Schema schema, DatabaseDescriptor database, SchemaChangeLogEntry entry)
        => SchemaDeltaApplier.ApplySchemaDelta(schema, database, entry);

    /// <summary>
    /// Rebuilds the parsed condition tree of every CHECK constraint whose tree is not built yet.
    /// Only the expression text is persisted, so this must run after a load and after an apply.
    /// </summary>
    internal static void ParseCheckConstraintAsts(TableSchema tableSchema)
        => ConstraintDeltaApplier.ParseCheckConstraintAsts(tableSchema);

    /// <summary>
    /// Records, in memory only, that a committed delta replaced a relation's contents and left a
    /// key-space nothing else names. Called from the apply pipeline, so it must never write KV.
    /// </summary>
    internal static void CaptureContentsRetirementIntent(DatabaseDescriptor database, SchemaChangeLogEntry entry)
        => ContentsRetirementStore.CaptureContentsRetirementIntent(database, entry);

    /// <summary>
    /// Reads every index key-space id a relation's storage generation ever owned. Called by the
    /// proposer, never from apply — the result is frozen into the schema-log payload.
    /// </summary>
    internal async Task<string[]> ReadStorageIndexCatalogAsync(DatabaseDescriptor database, TableSchema tableSchema)
        => await ContentsRetirementStore.ReadStorageIndexCatalogAsync(database, tableSchema).ConfigureAwait(false);

    // -----------------------------------------------------------------------
    // Per-object record stores
    // -----------------------------------------------------------------------
    //
    // Three small key families, each owned by its own store: the orphan record of a deferred-dropped
    // relation, the resumable schema-change coordinator job, and the in-flight materialized-view
    // refresh job. These entry points exist because callers across the engine hold a CatalogsManager
    // rather than the stores.

    public async Task DeleteTableOrphanAsync(DatabaseDescriptor database, string tableId, KvTransaction tx)
        => await OrphanTableStore.DeleteTableOrphanAsync(database, tableId, tx).ConfigureAwait(false);

    internal async Task DeleteRetiredContentsRecordAsync(DatabaseDescriptor database, OrphanTableRecord record, KvTransaction tx)
        => await OrphanTableStore.DeleteRetiredContentsRecordAsync(database, record, tx).ConfigureAwait(false);

    public async Task<OrphanTableRecord?> TryGetTableOrphanAsync(DatabaseDescriptor database, string tableId)
        => await OrphanTableStore.TryGetTableOrphanAsync(database, tableId).ConfigureAwait(false);

    public async Task<List<OrphanTableRecord>> LoadTableOrphansAsync(DatabaseDescriptor database)
        => await OrphanTableStore.LoadTableOrphansAsync(database).ConfigureAwait(false);

    public async Task PersistCoordinatorJobAsync(DatabaseDescriptor database, PersistedCoordinatorJob job)
        => await CoordinatorJobStore.PersistCoordinatorJobAsync(database, job).ConfigureAwait(false);

    public async Task DeleteCoordinatorJobAsync(DatabaseDescriptor database, string tableId, string elementName, long leaderTerm = 0)
        => await CoordinatorJobStore.DeleteCoordinatorJobAsync(database, tableId, elementName, leaderTerm).ConfigureAwait(false);

    /// <inheritdoc cref="CoordinatorJobStore.CompleteIndexDropAsync"/>
    internal Task CompleteIndexDropAsync(DatabaseDescriptor database, string tableId, string elementName, DeferredPurgeRecord purge, long leaderTerm)
        => CoordinatorJobStore.CompleteIndexDropAsync(database, tableId, elementName, purge, leaderTerm);

    internal Task DeleteOwnedCoordinatorJobAsync(
        DatabaseDescriptor database, string tableId, string elementName, SchemaElementKind kind, string ownerChangeSetId)
        => CoordinatorJobStore.DeleteOwnedCoordinatorJobAsync(database, tableId, elementName, kind, ownerChangeSetId);

    public async Task<PersistedCoordinatorJob?> TryLoadCoordinatorJobAsync(DatabaseDescriptor database, string tableId, string elementName)
        => await CoordinatorJobStore.TryLoadCoordinatorJobAsync(database, tableId, elementName).ConfigureAwait(false);

    /// <inheritdoc cref="CoordinatorJobStore.DeleteCoordinatorJobsForTableAsync"/>
    public async Task DeleteCoordinatorJobsForTableAsync(
        DatabaseDescriptor database,
        string tableId,
        KvTransaction tx,
        TableSchema? droppedTable = null)
        => await CoordinatorJobStore.DeleteCoordinatorJobsForTableAsync(database, tableId, tx, droppedTable).ConfigureAwait(false);

    /// <inheritdoc cref="CoordinatorJobStore.LoadCoordinatorJobsAsync"/>
    public async Task<List<PersistedCoordinatorJob>> LoadCoordinatorJobsAsync(
        DatabaseDescriptor database, CancellationToken cancellationToken = default)
        => await CoordinatorJobStore.LoadCoordinatorJobsAsync(database, cancellationToken).ConfigureAwait(false);

    /// <inheritdoc cref="CoordinatorJobStore.LoadOwnedCoordinatorJobsAsync"/>
    internal Task<List<PersistedCoordinatorJob>> LoadOwnedCoordinatorJobsAsync(
        DatabaseDescriptor database, CancellationToken cancellationToken = default)
        => CoordinatorJobStore.LoadOwnedCoordinatorJobsAsync(database, cancellationToken);

    public async Task PersistRefreshJobAsync(DatabaseDescriptor database, MaterializedViewRefreshJob job)
        => await MaterializedViewRefreshJobStore.PersistRefreshJobAsync(database, job).ConfigureAwait(false);

    public async Task DeleteRefreshJobAsync(DatabaseDescriptor database, string viewTableId)
        => await MaterializedViewRefreshJobStore.DeleteRefreshJobAsync(database, viewTableId).ConfigureAwait(false);

    public async Task<MaterializedViewRefreshJob?> TryGetRefreshJobAsync(DatabaseDescriptor database, string viewTableId)
        => await MaterializedViewRefreshJobStore.TryGetRefreshJobAsync(database, viewTableId).ConfigureAwait(false);

    public Task<List<MaterializedViewRefreshJob>> ListRefreshJobsAsync(DatabaseDescriptor database)
        => MaterializedViewRefreshJobStore.ListRefreshJobsAsync(database);

    /// <summary>
    /// The listing by database id, for callers that do not have the database open — the background
    /// sweep asks "is there anything to reclaim here" without opening every database on every tick.
    /// </summary>
    public static async Task<List<MaterializedViewRefreshJob>> ListRefreshJobsAsync(IKahuna kahuna, string dbId)
        => await MaterializedViewRefreshJobStore.ListRefreshJobsAsync(kahuna, dbId).ConfigureAwait(false);

}
