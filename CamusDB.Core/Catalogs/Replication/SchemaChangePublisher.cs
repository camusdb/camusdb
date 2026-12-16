
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Catalogs.Replication;

/// <summary>
/// Proposes one committed schema delta through Raft and does not return until every node that must
/// see it has applied it. This is the whole distributed-DDL round-trip, and its five steps run in
/// this order for reasons that are not interchangeable:
///
/// <list type="number">
/// <item>Wait until every live node applied the previous version, so two versions are never in flight at once.</item>
/// <item>Replicate the entry and require a Committed outcome.</item>
/// <item>Wait for the local apply, checked structurally rather than by version alone.</item>
/// <item>Persist the KV checkpoint, from here and never from the apply callback.</item>
/// <item>Wait for the post-commit ack gate across live nodes: the entry applied, and its own
/// write-shape fence ended.</item>
/// </list>
///
/// <para><b>The caller must not hold the schema lock.</b> Replication re-enters the schema
/// partition's serial apply pipeline, which yields on that lock; calling with it held deadlocks the
/// pipeline. Every proposer builds and validates its delta under the lock, releases, and only then
/// calls in. The <c>Debug.Assert</c> at the top of
/// <see cref="ReplicateAndWaitLocalApplyAsync"/> is that contract, and a non-zero depth is a bug in
/// the caller.</para>
///
/// <para><b>The dropped table and view ids are captured before the round-trip, not after.</b> Apply
/// removes them from the in-memory schema, and the checkpoint still has to delete their meta keys by
/// id once they are gone. Reading them later finds nothing and silently leaks the keys.</para>
///
/// <para><b>A degraded schema subsystem rejects proposals before any work is done</b>, and a
/// QuorumBackstop outcome is logged with the laggard nodes by name — it is the only signal that a
/// live follower is behind and will be fenced until it catches up.</para>
/// </summary>
internal sealed class SchemaChangePublisher
{
    private readonly SchemaCheckpointWriter checkpoints;

    private readonly ILogger<ICamusDB> logger;

    public SchemaChangePublisher(SchemaCheckpointWriter checkpoints, ILogger<ICamusDB> logger)
    {
        // Captured, not read per call: a wrong construction order must fail here at startup rather
        // than as a null reference in the middle of a committed DDL.
        ArgumentNullException.ThrowIfNull(checkpoints);

        this.checkpoints = checkpoints;
        this.logger = logger;
    }

    /// <summary>
    /// The error code a schema-log proposal that did not commit is reported with. A
    /// <see cref="SchemaReplicationOutcome.NotLeader"/> outcome is a routing transient: the schema
    /// leader moved while the proposal was in flight, every forward was answered "not the leader", and
    /// nothing was committed. It is reported as <see cref="CamusDBErrorCodes.TransactionMustRetry"/>, the
    /// code of a pre-write transient, so a client that follows the retry contract runs the statement
    /// again. A timeout or a failure may have committed the entry after all, so a replay could apply the
    /// change twice; those keep the generic internal code and are not retried.
    /// </summary>
    internal static string RefusalCodeFor(SchemaReplicationOutcome outcome) =>
        outcome == SchemaReplicationOutcome.NotLeader
            ? CamusDBErrorCodes.TransactionMustRetry
            : CamusDBErrorCodes.InvalidInternalOperation;

    /// <summary>
    /// Sends an entry to the database's schema leader when this node does not lead its schema log, and
    /// waits until this node has applied it. Answers null when this node should propose the entry
    /// itself: standalone, or this node leads. Set once at startup in cluster mode; null otherwise.
    /// </summary>
    /// <remarks>
    /// Statements with a statement-level forward (table, index, constraint, rename, truncate and
    /// comment DDL) are sent before they build an entry and never get here on a follower. What gets
    /// here is a change built by code with no forward of its own: view DDL, a materialized view's
    /// relations, a refresh's publish and table settings. Proposed from a follower, those used to fail
    /// with NotLeader, reported as "the leader moved, retry", which never helped.
    /// </remarks>
    internal Func<DatabaseDescriptor, SchemaChangeLogEntry, Task<bool?>>? ForwardWhenNotLeader { get; set; }

    /// <summary>
    /// Proposes <paramref name="entry"/> and waits until this node applied it. With
    /// <paramref name="forwardWhenNotLeader"/> false, a follower proposes to its own schema log and gets the refusal
    /// of the log: a caller whose decision belongs to the leader that made it uses that.
    /// </summary>
    internal async Task ReplicateAndWaitLocalApplyAsync(DatabaseDescriptor database, SchemaChangeLogEntry entry, bool forwardWhenNotLeader = true)
    {
        // A DDL statement of an explicit transaction with transactional DDL built this delta against the
        // transaction's private schema. It applies there and joins the transaction's change set; the
        // schema log sees it only when the transaction commits.
        if (Transactional.TransactionSchemaScope.OverlayFor(database) is { } overlay)
        {
            await overlay.ApplyStatementDeltaAsync(entry).ConfigureAwait(false);
            return;
        }

        // Replicating the schema-log delta (and the checkpoint persist below) re-enters the
        // schema partition's serial, inline apply pipeline — which yields on the schema lock. Doing
        // it while the lock is held deadlocks that pipeline (the root cause). DDL proposers must
        // build/validate + apply the delta under the lock, then RELEASE before calling this. A
        // hold by this flow here is a bug. (Another DDL holding it meanwhile is not: see
        // Schema.IsHeldByCurrentFlow.)
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"ReplicateAndWaitLocalApplyAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        if (database.SchemaSubsystemDegraded)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Schema subsystem for database '{database.Name}' is degraded; DDL proposals are rejected until the node recovers"
            );

        // A step that a DDL transaction stages on a shared table changes the shared schema before the
        // transaction commits. Only the holder of the DDL lock may do that: a transaction that lost the
        // lock would stage an element after the next holder removed its leftovers and read the schema.
        if (Transactional.TransactionSchemaScope.StagingOwnerFor(database) is { } stagingOwner)
            await stagingOwner.RequireDdlLockForStagedStepAsync().ConfigureAwait(false);

        // On a follower the leader proposes, persists the checkpoint and waits for the acks; this node
        // only waits to apply the result.
        if (forwardWhenNotLeader && ForwardWhenNotLeader is { } forward && await forward(database, entry).ConfigureAwait(false) is not null)
            return;

        await WaitForPreviousVersionAcksAsync(database, entry).ConfigureAwait(false);

        // For DropTable the table is removed from the in-memory schema during apply, so capture
        // its immutable id now (the checkpoint delete needs it once the table is gone).
        string? droppedTableId = entry.Op == SchemaOp.DropTable
            ? ResolveTableId(database, SchemaDeltaApplier.DecodePayload<SchemaDropTablePayload>(entry).TableName)
            : null;

        // Same reason as droppedTableId: apply removes the view from the in-memory map, and the
        // checkpoint still has to delete its meta key by id afterwards.
        string? droppedViewId = entry.Op == SchemaOp.DropView
            && database.Schema.Views.TryGetValue(SchemaDeltaApplier.DecodePayload<SchemaDropViewPayload>(entry).ViewName, out ViewSchema? viewBeingDropped)
                ? viewBeingDropped.Id
                : null;

        // Same reason as droppedTableId: apply removes the sequence from the in-memory map, and the
        // checkpoint still has to delete its meta key by id afterwards.
        string? droppedSequenceId = entry.Op == SchemaOp.DropSequence
            && database.Schema.Sequences.TryGetValue(SchemaDeltaApplier.DecodePayload<SchemaDropSequencePayload>(entry).SequenceName, out SequenceSchema? sequenceBeingDropped)
                ? sequenceBeingDropped.Id
                : null;

        // Same reason again: the publish of a change set removes the objects its deltas drop, and its
        // checkpoint deletes their meta keys by id.
        IReadOnlyList<ChangeSetCheckpointDelta>? changeSetDeltas = entry.Op == SchemaOp.PublishChangeSet
            ? await CaptureChangeSetDeltasAsync(database, entry).ConfigureAwait(false)
            : null;

        byte[] bytes = SchemaChangeLogEntryCodec.Encode(entry);

        // From the send to the end of the entry checkpoint, the stored version can be below the applied one
        // because this proposal has not written its checkpoint yet. The schema leader's catch-up of the
        // checkpoint leaves such a gap to the proposal.
        database.EnterSchemaProposal();
        try
        {
            SchemaReplicationResult result = await database.Kahuna.ReplicateSchemaChangeAsync(database.Id, bytes, CancellationToken.None).ConfigureAwait(false);

            if (result.Outcome != SchemaReplicationOutcome.Committed)
                throw new CamusDBException(
                    RefusalCodeFor(result.Outcome),
                    $"Schema change '{entry.Op}' for database '{database.Name}' was not committed: {result.Outcome} {result.Status}" +
                    (result.Outcome == SchemaReplicationOutcome.NotLeader
                        ? "; the schema leader moved while the change was in flight and nothing was committed, retry the statement"
                        : "")
                );

            DateTime deadline = DateTime.UtcNow.AddSeconds(5);
            while (DateTime.UtcNow < deadline)
            {
                if (database.Schema.SchemaVersion >= entry.ToVersion && SchemaDeltaApplier.WasSchemaDeltaApplied(database.Schema, entry))
                    break;

                await Task.Delay(25).ConfigureAwait(false);
            }

            if (database.Schema.SchemaVersion < entry.ToVersion || !SchemaDeltaApplier.WasSchemaDeltaApplied(database.Schema, entry))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    $"Timed out waiting for local schema apply for database '{database.Name}' version {entry.ToVersion}"
                );

            // Committed, but applied as a refusal: a delta committed ahead of this one moved the schema
            // this one was validated against. Every node refused it, so nothing changed anywhere and there
            // is no checkpoint to persist; the caller is told why. See SchemaDeltaRefusedException.
            if (database.Schema.FindRefusal(entry) is { } refusal)
                throw new CamusDBException(refusal.Code, refusal.Message);

            // Persist the durable KV checkpoint from this proposer context — NOT from the schema
            // apply callback, which runs inside the schema partition's commit pipeline and would
            // deadlock when its KV writes re-enter the same partition. The committed schema log is
            // already the source of truth; the checkpoint is a load-time optimization, so on a
            // persist failure we retry and then surface a typed error.
            await checkpoints.PersistSchemaCheckpointWithRetryAsync(
                database, entry, droppedTableId, droppedViewId, droppedSequenceId, changeSetDeltas).ConfigureAwait(false);
        }
        finally
        {
            database.ExitSchemaProposal();
        }

        SchemaGateResult gate = await database.Kahuna.WaitForSchemaGateAsync(
            database.Id,
            entry.ToVersion,
            database.Kahuna.SchemaAckWaitTimeout,
            enforceFullConvergence: RequiresEveryLiveNode(entry.Op),
            cancellationToken: CancellationToken.None,
            scope: PostCommitScope(database, entry)
        ).ConfigureAwait(false);

        if (!gate.Passed)
        {
            string timedOutLaggards = FormatLaggards(gate.Laggards);

            // A pending change set that not every node fences refuses the commit of its transaction, which
            // has committed nothing yet, so the client can run the transaction again.
            string code = entry.Op == SchemaOp.PendingChangeSet ? CamusDBErrorCodes.TransactionMustRetry : CamusDBErrorCodes.InvalidInternalOperation;

            // The gate did not wait: the commits it needs an outcome of were left by their clients, and
            // the wait would only have held the DDL lock, and every schema change behind it, for nothing.
            if (gate.Outcome == SchemaAckOutcome.Stalled)
                throw new CamusDBException(
                    code,
                    $"Schema version {entry.ToVersion} of database '{database.Name}' cannot be acknowledged yet: a commit that " +
                    "began before it on a table it changes was left without an outcome, and that commit must end first " +
                    "(its client sends COMMIT or ROLLBACK again, or its session ends); nodes that hold such a commit: " +
                    timedOutLaggards
                );

            throw new CamusDBException(
                code,
                $"Timed out waiting for live schema apply acknowledgements for database '{database.Name}' " +
                $"version {entry.ToVersion}; nodes that have not applied it, or that hold a commit that began " +
                $"before it and has no outcome yet: {timedOutLaggards}"
            );
        }

        if (gate.Outcome == SchemaAckOutcome.QuorumBackstop)
            logger.LogWarning(
                "Schema ack post-commit gate for database '{Database}' version {Version} " +
                "completed via QuorumBackstop — these live nodes did not ack within the " +
                "backstop window ({BackstopMs}ms): each is lagging (fenced until it applies " +
                "the committed schema entry) or holds a commit that began before the entry and " +
                "has no outcome yet: {Laggards}",
                database.Name, entry.ToVersion,
                (long)database.Kahuna.SchemaAckQuorumBackstopDelay.TotalMilliseconds,
                FormatLaggards(gate.Laggards)
            );
    }

    /// <summary>
    /// True for an entry whose post-commit gate must hear from every live node, where a quorum is not
    /// enough:
    /// <list type="bullet">
    /// <item><see cref="SchemaOp.PendingChangeSet"/>: the KV commit of the transaction follows the gate. A
    /// node that did not apply the entry does not fence the tables of the change set, and would read the
    /// committed rows with the schema from before it, or use an index the change set drops. A node whose
    /// fence of the entry still waits holds a commit that was planned against the old shape of those
    /// tables and can still land.</item>
    /// <item><see cref="SchemaOp.PublishChangeSet"/>: the success of <c>COMMIT</c> says that the schema
    /// changes are visible on every live node.</item>
    /// <item>Every op that <see cref="SchemaOpsPeerGate.IsGuarded"/> names. The gate skips a peer that does not
    /// answer. When that peer comes back on an older build it stops at the entry, and a quorum would report success
    /// for a change that the peer never applies. Two kinds of these ops need it on one build as well, because a call
    /// that reads no table, such as <c>SELECT f(1)</c> or <c>CALL p()</c>, meets no table fence on a node that did not
    /// apply the entry, and that node uses the old record. The success of <c>REVOKE EXECUTE … FROM PUBLIC</c> says that
    /// no node lets a user without a grant call the routine. The success of a replace, a drop or an owner change of
    /// an inline procedure says that a <c>CALL</c> that starts now runs the old body on no node, and runs its SQL
    /// with the rights of the former owner on no node.</item>
    /// <item><see cref="SchemaOp.SetEditionState"/>: a step of the edition lifecycle closes an edition to new
    /// requests. The next step drops or renames what that edition used, so no live node may still admit a
    /// request to it.</item>
    /// </list>
    /// Every other entry keeps the quorum backstop: the next proposal waits for every live node anyway.
    /// </summary>
    private static bool RequiresEveryLiveNode(SchemaOp op) =>
        op is SchemaOp.PendingChangeSet or SchemaOp.PublishChangeSet or SchemaOp.SetEditionState
        || SchemaOpsPeerGate.IsGuarded(op);

    /// <summary>
    /// What the post-commit gate of <paramref name="entry"/> asks of each node beside the applied version.
    ///
    /// <para>A pending change set asks for every write-shape fence that covers one of its tables, of its
    /// own version and of earlier ones: the KV commit of the transaction follows, and its rows must not be
    /// followed by a commit that was planned against the old shape of those tables. An earlier fence
    /// counts because a later one finds a commit only through the table object the commit pinned, and a
    /// publish gives a table a new object.</para>
    ///
    /// <para>A pending change set that changes no live table asks for the applied version only. It holds
    /// views, sequences, functions, or tables the transaction created, and no commit of another
    /// transaction wrote any of those, so no fence of the node concerns it. Asking for every fence here
    /// refused the commit of a dropped view for as long as one commit on another table had no outcome.</para>
    ///
    /// <para>Every other entry asks for its own fence. Whoever reads a table after such an entry (a
    /// backfill, a validation pass, a purge) waits for the fences of that table itself. A fence of an
    /// earlier entry on another table belongs to other work, and a commit with no outcome can keep one
    /// waiting for as long as its session can live.</para>
    /// </summary>
    private static SchemaAckScope PostCommitScope(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        if (entry.Op != SchemaOp.PendingChangeSet)
            return SchemaAckScope.FenceOfVersion;

        // Read after the local apply recorded the change set. When it is no longer there, or another
        // one is, it ended already, and the strictest scope decides.
        if (database.Schema.PendingChangeSet is not { } pending
            || !string.Equals(pending.ChangeSetId, entry.GetPayload<SchemaChangeSetPayload>().ChangeSetId, StringComparison.Ordinal))
            return SchemaAckScope.EveryFence;

        return pending.AffectedTableIds.Count > 0
            ? SchemaAckScope.ForTables(pending.AffectedTableIds)
            : SchemaAckScope.Applied;
    }

    private static async Task WaitForPreviousVersionAcksAsync(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        // Safety: this is the PRE-PROPOSAL gate that enforces the two-version invariant.
        // The quorum backstop MUST NOT fire here — allowing quorum-only convergence on this gate
        // would let the proposer advance N→N+1 while a minority sits at N−1, breaking the
        // invariant and exposing those nodes to mis-decode. enforceFullConvergence=true disables
        // the backstop for this call while keeping it active for the post-commit gate below.
        //
        // The invariant is about the version each node uses for new statements, so the gate asks for
        // the applied version and for no fence. A commit in flight that was planned before the
        // previous version is the concern of whoever reads its table next, and that reader asks for
        // the fence itself. Asking for it here stopped every schema change of the database, the abort
        // of a pending change set included, while one commit on one node had no outcome.
        bool acked = await database.Kahuna.WaitForSchemaAcksAsync(
            database.Id,
            entry.FromVersion,
            database.Kahuna.SchemaAckWaitTimeout,
            liveNodeLease: null,
            enforceFullConvergence: true,
            cancellationToken: CancellationToken.None,
            scope: SchemaAckScope.Applied
        ).ConfigureAwait(false);

        if (acked)
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"Timed out waiting for live schema apply acknowledgements before proposing schema change '{entry.Op}' for database '{database.Name}' from version {entry.FromVersion}"
        );
    }

    /// <summary>
    /// The deltas of the pending change set that <paramref name="entry"/> publishes, with the versions of
    /// the publish entry and the ids of what each one drops. The ids are read from a copy of the schema,
    /// advanced delta by delta, so a delta that drops a table an earlier delta created or renamed still
    /// finds its id. Null when the change set is no longer pending, in which case the publish changes
    /// nothing and its checkpoint writes only the version.
    /// </summary>
    private static async Task<IReadOnlyList<ChangeSetCheckpointDelta>?> CaptureChangeSetDeltasAsync(
        DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        Schema copy;
        List<SchemaChangeLogEntry> deltas;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            if (ChangeSetDeltaApplier.FindDecided(database.Schema, entry) is not { } pending)
                return null;

            deltas = ChangeSetDeltaApplier.DecodeDeltas(pending.Payload, entry);
            copy = deltas.Exists(static delta => delta.Op is SchemaOp.DropTable or SchemaOp.DropView or SchemaOp.DropSequence)
                ? SchemaReplicator.CloneSchema(database.Schema, (_, table) => table.Id is { } id && pending.AffectedTableIds.Contains(id))
                : database.Schema;
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        // Only a drop needs the ids read before the apply; a change set without one skips the walk.
        if (!deltas.Exists(static delta => delta.Op is SchemaOp.DropTable or SchemaOp.DropView or SchemaOp.DropSequence))
            return deltas.ConvertAll(static delta => new ChangeSetCheckpointDelta(delta, null, null, null));

        copy.PendingChangeSet = null;

        List<ChangeSetCheckpointDelta> captured = new(deltas.Count);

        foreach (SchemaChangeLogEntry delta in deltas)
        {
            TableSchema? droppedTable = delta.Op == SchemaOp.DropTable
                && copy.Tables.TryGetValue(SchemaDeltaApplier.DecodePayload<SchemaDropTablePayload>(delta).TableName, out TableSchema? table)
                    ? SchemaReplicator.CloneTable(table)
                    : null;

            string? tableId = droppedTable?.Id;

            string? viewId = delta.Op == SchemaOp.DropView
                && copy.Views.TryGetValue(SchemaDeltaApplier.DecodePayload<SchemaDropViewPayload>(delta).ViewName, out ViewSchema? view)
                    ? view.Id
                    : null;

            string? sequenceId = delta.Op == SchemaOp.DropSequence
                && copy.Sequences.TryGetValue(SchemaDeltaApplier.DecodePayload<SchemaDropSequencePayload>(delta).SequenceName, out SequenceSchema? sequence)
                    ? sequence.Id
                    : null;

            captured.Add(new ChangeSetCheckpointDelta(delta, tableId, viewId, sequenceId, droppedTable));

            SchemaDeltaApplier.ApplyOrRefuse(copy, database, delta);
        }

        return captured;
    }

    private static string FormatLaggards(IReadOnlyList<string> laggards)
        => laggards.Count == 0 ? "(none)" : string.Join(", ", laggards);

    private static string? ResolveTableId(DatabaseDescriptor database, string tableName)
        => database.Schema.Tables.TryGetValue(tableName, out TableSchema? table) ? table.Id : null;
}
