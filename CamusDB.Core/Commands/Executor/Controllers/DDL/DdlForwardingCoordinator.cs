
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Linq;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// Routes a DDL statement that arrived on a follower to the database's schema leader, and does not
/// return until this node can actually see the result.
///
/// <para><b>Why the wait matters.</b> Forwarding is only half the job: the leader commits the change
/// through the schema log, and this node applies it asynchronously when the entry replicates. A
/// forward that returned as soon as the leader acknowledged would let the caller's very next
/// statement run against a schema that does not yet contain what it just created — a read-your-own-
/// writes violation visible to any client that does DDL then DML. Each operation therefore supplies
/// its own <c>wasApplied</c> predicate, and the forward blocks until the local schema both advances
/// past the pre-forward version <b>and</b> satisfies that predicate.</para>
///
/// <para>The predicates are deliberately specific rather than "the version moved": a concurrent DDL
/// on another table also advances the version, so a version-only check would return on someone
/// else's change. They also encode what "applied" means per operation — an <c>ADD COLUMN</c> counts
/// only once the column reaches <see cref="SchemaElementState.Public"/>, because the intermediate
/// staged states are not yet visible to queries.</para>
///
/// <para>Every method answers <c>null</c> for "not forwarded — this node should execute it locally",
/// which is the standalone case and the this-node-is-leader case alike.</para>
///
/// <para><b>A forward holds nothing on this node.</b> The leader serializes the statement against
/// every other DDL of the database through its own DDL gate; a hold here would only make the other
/// statements of this node wait for the leader's answer, which for a <c>CREATE INDEX</c> is the whole
/// index build. It used to: a forwarded index build then made every DDL sent through the same follower
/// wait for the build. The pre-forward version is read without a lock, since it serves only as a lower
/// bound for the apply wait. A schema entry is the exception (<see cref="TryForwardSchemaEntryAsync"/>):
/// the code that built it holds the DDL gate of this node until the leader answers, so the leader must not
/// make it wait past its own leadership.</para>
/// </summary>
internal sealed class DdlForwardingCoordinator
{
    private readonly ISchemaDdlForwarder? schemaDdlForwarder;

    private readonly bool isClusterMode;

    /// <summary>
    /// Reloads a database's schema from the durable checkpoint when it is ahead of memory, returning
    /// true if it installed a newer version. Used by <see cref="WaitForForwardedSchemaApplyAsync"/>
    /// on a node that does not host the schema-log partition (replica placement): Raft never delivers
    /// the committed delta there, and the leader persists the checkpoint before it answers the
    /// forward, so the checkpoint is where the change becomes visible to this node. Null disables
    /// the fallback (tests that only exercise the hosted path).
    /// </summary>
    private readonly Func<DatabaseDescriptor, Task<bool>>? reconcileSchema;

    /// <summary>
    /// How long a forward looks for a leader that takes the change, from its first failed attempt. A leader that died
    /// stays the known leader until its followers miss its heartbeats and elect another one, which takes a few
    /// seconds. Attempts that only count would all go to the dead node within that time.
    /// </summary>
    private static readonly TimeSpan DefaultLeaderSearchTime = TimeSpan.FromSeconds(10);

    /// <summary>The pause after every candidate refused or could not be reached.</summary>
    private static readonly TimeSpan LeaderSearchPause = TimeSpan.FromMilliseconds(200);

    private readonly TimeSpan leaderSearchTime;

    /// <param name="leaderSearchTime">Tests shorten <see cref="DefaultLeaderSearchTime"/> with it.</param>
    internal DdlForwardingCoordinator(
        ISchemaDdlForwarder? schemaDdlForwarder,
        bool isClusterMode,
        Func<DatabaseDescriptor, Task<bool>>? reconcileSchema = null,
        TimeSpan? leaderSearchTime = null)
    {
        this.leaderSearchTime = leaderSearchTime ?? DefaultLeaderSearchTime;
        this.schemaDdlForwarder = schemaDdlForwarder;
        this.isClusterMode = isClusterMode;
        this.reconcileSchema = reconcileSchema;
    }

    internal Task<bool?> TryForwardCreateTableAsync(DatabaseDescriptor database, CreateTableTicket ticket)
        => TryForwardDdlAsync(
            database,
            (leader, opId, ct) => schemaDdlForwarder!.ForwardCreateTableAsync(leader, ticket, opId, ct),
            () => ForwardedCreateTableApplied(database, ticket)
        );

    internal Task<bool?> TryForwardAlterTableAsync(DatabaseDescriptor database, AlterTableTicket ticket)
        => TryForwardDdlAsync(
            database,
            (leader, opId, ct) => schemaDdlForwarder!.ForwardAlterTableAsync(leader, ticket, opId, ct),
            () => ForwardedAlterTableApplied(database, ticket)
        );

    internal Task<bool?> TryForwardAlterIndexAsync(DatabaseDescriptor database, AlterIndexTicket ticket)
        => TryForwardDdlAsync(
            database,
            (leader, opId, ct) => schemaDdlForwarder!.ForwardAlterIndexAsync(leader, ticket, opId, ct),
            () => ForwardedAlterIndexApplied(database, ticket)
        );

    internal Task<bool?> TryForwardDropTableAsync(DatabaseDescriptor database, DropTableTicket ticket)
        => TryForwardDdlAsync(
            database,
            (leader, opId, ct) => schemaDdlForwarder!.ForwardDropTableAsync(leader, ticket, opId, ct),
            () => ForwardedDropTableApplied(database, ticket)
        );

    internal Task<bool?> TryForwardRenameTableAsync(DatabaseDescriptor database, RenameTableTicket ticket)
        => TryForwardDdlAsync(
            database,
            (leader, opId, ct) => schemaDdlForwarder!.ForwardRenameTableAsync(leader, ticket, opId, ct),
            () => ForwardedRenameTableApplied(database, ticket)
        );

    /// <summary>
    /// Forwards a <c>TRUNCATE</c> and waits until this node can see the new contents generation.
    /// </summary>
    /// <remarks>
    /// The "applied" test compares the relation's contents generation against what it was before the
    /// forward, captured here. Nothing else works: a truncate keeps the relation's name, id and schema
    /// version, so every predicate the other statements use would already be true before the leader
    /// did anything.
    /// </remarks>
    internal Task<bool?> TryForwardTruncateTableAsync(DatabaseDescriptor database, TruncateTableTicket ticket)
    {
        database.Schema.Tables.TryGetValue(ticket.TableName, out TableSchema? before);
        long generationBefore = before?.ContentsGeneration ?? -1;
        string? storageBefore = before?.EffectiveStorageId;

        return TryForwardDdlAsync(
            database,
            (leader, opId, ct) => schemaDdlForwarder!.ForwardTruncateTableAsync(leader, ticket, opId, ct),
            () => ForwardedTruncateTableApplied(database, ticket, generationBefore, storageBefore)
        );
    }

    internal Task<bool?> TryForwardRelinkTableAsync(DatabaseDescriptor database, RelinkTableTicket ticket)
        => TryForwardDdlAsync(
            database,
            (leader, opId, ct) => schemaDdlForwarder!.ForwardRelinkTableAsync(leader, ticket, opId, ct),
            () => ForwardedRelinkTableApplied(database, ticket)
        );

    internal Task<bool?> TryForwardAlterConstraintAsync(DatabaseDescriptor database, AlterConstraintTicket ticket)
        => TryForwardDdlAsync(
            database,
            (leader, opId, ct) => schemaDdlForwarder!.ForwardAlterConstraintAsync(leader, ticket, opId, ct),
            () => ForwardedAlterConstraintApplied(database, ticket)
        );

    internal Task<bool?> TryForwardCommentAsync(DatabaseDescriptor database, CommentTicket ticket)
        => TryForwardDdlAsync(
            database,
            (leader, opId, ct) => schemaDdlForwarder!.ForwardCommentAsync(leader, ticket, opId, ct),
            () => ForwardedCommentApplied(database, ticket)
        );

    /// <summary>
    /// Sends a schema change this node built and checked to the schema leader, and waits until this
    /// node has applied the version the leader committed it at. Answers null when this node should
    /// propose it itself. See <see cref="SchemaChangePublisher.ForwardWhenNotLeader"/>.
    /// </summary>
    /// <remarks>
    /// A refusal at the leader, a change committed but refused in log order included, is raised with
    /// its own code before this node waits for anything.
    /// </remarks>
    internal Task<bool?> TryForwardSchemaEntryAsync(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        long committedVersion = long.MaxValue;
        SchemaDeltaForward delta = new(database.Name, entry.Op, entry.Payload, entry.Ts);

        return TryForwardDdlAsync(
            database,
            async (leader, opId, ct) =>
            {
                long? version = await schemaDdlForwarder!.ForwardSchemaDeltaAsync(leader, delta, opId, ct).ConfigureAwait(false);
                if (version is null)
                    return null;

                committedVersion = version.Value;
                return true;
            },
            () => database.Schema.SchemaVersion >= committedVersion
        );
    }

    /// <summary>
    /// Forwards one DDL operation to the schema leader and waits for it to become visible locally.
    /// Returns <c>null</c> when the caller should execute the operation itself: standalone mode, or
    /// this node already being the schema leader.
    ///
    /// <para><b>When no leader took the change.</b> A target that does not lead or cannot be reached is tried again
    /// for <see cref="leaderSearchTime"/>, so a statement that meets the death of the leader runs on the next one. When
    /// the time ends, the error tells what is known. If no attempt reached a node that could run the change, nothing
    /// was applied and the code is the retryable <see cref="CamusDBErrorCodes.TransactionMustRetry"/>. If an attempt was
    /// sent and got no answer (<see cref="SchemaForwardUnansweredException"/>), the change may be committed. That keeps
    /// the internal code, which no client retries by itself, as a proposal with an open outcome does
    /// (<see cref="SchemaChangePublisher.RefusalCodeFor"/>).</para>
    ///
    /// <para>After an attempt with no answer, the next leader can already have the change, or finish it as a job of its
    /// own. The statement still goes to that leader, which checks the preconditions again. A refusal there keeps its code,
    /// and its message tells that the earlier attempt may have applied the change.
    /// <paramref name="wasApplied"/> must not decide that: it only waits for a change that a leader reported as done, and
    /// it is already true for an index whose build still runs and can fail.</para>
    /// </summary>
    private async Task<bool?> TryForwardDdlAsync(
        DatabaseDescriptor database,
        Func<string, string, CancellationToken, Task<bool?>> forward,
        Func<bool> wasApplied
    )
    {
        if (!isClusterMode)
            return null;

        // A statement of a transaction with a private schema runs here, against that schema: its change
        // reaches the schema leader only as part of the transaction's change set, at COMMIT.
        if (Catalogs.Transactional.TransactionSchemaScope.OverlayFor(database) is not null)
            return null;

        // Degraded nodes must not propose or forward DDL — reject immediately so the
        // caller gets a typed "degraded" error rather than a generic "not leader" error.
        if (database.SchemaSubsystemDegraded)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Schema subsystem for database '{database.Name}' is degraded; DDL proposals are rejected until the node recovers"
            );

        if (await database.Kahuna.AmISchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false))
            return null;

        if (schemaDdlForwarder is null)
        {
            string leader = await database.Kahuna.WaitForSchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false);
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"DDL must be executed by schema leader '{leader}' for database '{database.Name}'"
            );
        }

        // One stable id for all retry attempts so a dedup receiver can
        // recognise retransmissions of the same logical operation.
        string operationId = Guid.NewGuid().ToString("N");

        long fromVersion = database.Schema.SchemaVersion;

        // Each attempt resolves the leader afresh. On a node that hosts the schema partition the
        // answer is Raft's own; on a node that does not host it (replica placement) the answer
        // is a best-effort placement hint, which the target may refute with not-leader. A
        // refuted target is skipped on later attempts so a stale hint cannot be retried three
        // times in a row while a replica that does lead is never tried: the attempts then walk
        // the committed replica set instead.
        HashSet<string>? refuted = null;
        IReadOnlyList<string> replicas = database.Kahuna.SchemaLogReplicaEndpoints(database.Id);
        string localEndpoint = database.Kahuna.Raft.GetLocalEndpoint();
        int attempts = Math.Max(3, replicas.Count + 1);

        // Set at the first failure, so a long change that the leader runs does not use up the time.
        long? searchUntil = null;
        bool unanswered = false;

        for (int attempt = 0; attempt < attempts || Environment.TickCount64 < searchUntil; attempt++)
        {
            string leader = await database.Kahuna.WaitForSchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false);

            // This node won the election that followed the loss of the leader.
            if (attempt > 0
                && string.Equals(leader, localEndpoint, StringComparison.Ordinal)
                && await database.Kahuna.AmISchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false))
                return null;

            if ((refuted is not null && refuted.Contains(leader)) || string.Equals(leader, localEndpoint, StringComparison.Ordinal))
            {
                string? untried = NextUntriedReplica(replicas, refuted, localEndpoint);

                // Every candidate was tried. One of them can win the election that runs now, so each is a
                // candidate again after the pause.
                if (untried is null && refuted is { Count: > 0 })
                {
                    refuted.Clear();
                    await Task.Delay(LeaderSearchPause).ConfigureAwait(false);
                    leader = await database.Kahuna.WaitForSchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false);
                }
                else
                    leader = untried ?? leader;
            }

            if (string.Equals(leader, localEndpoint, StringComparison.Ordinal))
            {
                // This node is the only candidate left, yet the leadership check above said it does
                // not lead. A forward to itself would re-enter this method for the same database and
                // run the ticket against a node that just said it does not lead, a round trip that
                // ends in a refusal at best and, when this method still held the DDL semaphore while
                // it waited, in a deadlock that only the transport timeout ended. Either leadership
                // arrived meanwhile, and the ticket runs here, or the view is stale, and the next
                // attempt resolves again after a short pause.
                if (await database.Kahuna.AmISchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false))
                    return null;

                searchUntil ??= Environment.TickCount64 + (long)leaderSearchTime.TotalMilliseconds;
                await Task.Delay(100).ConfigureAwait(false);
                continue;
            }

            bool? result = null;
            try
            {
                result = await forward(leader, operationId, CancellationToken.None).ConfigureAwait(false);
            }
            catch (SchemaForwardUnansweredException)
            {
                unanswered = true;
            }
            catch (CamusDBException refusal) when (unanswered)
            {
                throw new CamusDBException(
                    refusal.Code,
                    $"{refusal.Message} (an earlier attempt of this statement was sent to a schema leader that was lost before it " +
                    "answered; that attempt may have applied the change)",
                    refusal);
            }

            if (result is not null)
            {
                if (result.Value)
                    await WaitForForwardedSchemaApplyAsync(database, fromVersion, wasApplied).ConfigureAwait(false);

                return result;
            }

            searchUntil ??= Environment.TickCount64 + (long)leaderSearchTime.TotalMilliseconds;
            (refuted ??= new(StringComparer.Ordinal)).Add(leader);
        }

        throw unanswered
            ? new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"The schema leader of database '{database.Name}' was lost after the change was sent to it, and no other leader " +
                "took the change; the change may have been applied, so read the schema before you run the statement again")
            : new CamusDBException(
                CamusDBErrorCodes.TransactionMustRetry,
                $"No schema leader of database '{database.Name}' could be reached; nothing was applied, retry the statement");
    }

    /// <summary>
    /// The first replica that neither refused the ticket nor is this node. The local node is never a
    /// forward target: the caller already knows it does not lead, so a forward to itself can only be
    /// refused.
    /// </summary>
    private static string? NextUntriedReplica(IReadOnlyList<string> replicas, HashSet<string>? refuted, string localEndpoint)
    {
        foreach (string replica in replicas)
        {
            if (string.Equals(replica, localEndpoint, StringComparison.Ordinal))
                continue;

            if (refuted is null || !refuted.Contains(replica))
                return replica;
        }

        return null;
    }

    /// <summary>
    /// Blocks until the leader's committed change has replicated into this node's in-memory schema.
    /// Both conditions are required: the version must move (so a predicate that was already true
    /// before the forward cannot report success) and the predicate must hold (so an unrelated
    /// concurrent DDL that moved the version cannot either).
    ///
    /// <para>On a node that does not host the schema-log partition no Raft delivery is coming: the
    /// node is not a member of that Raft group. The leader persisted the durable checkpoint before
    /// it answered the forward, so the wait reloads the checkpoint instead, through
    /// <see cref="reconcileSchema"/>, which installs the newer snapshot and acks it. The reload is
    /// a KV round trip, so it runs every few polls rather than on each one.</para>
    /// </summary>
    private async Task WaitForForwardedSchemaApplyAsync(DatabaseDescriptor database, long fromVersion, Func<bool> wasApplied)
    {
        for (int attempt = 0; attempt < 200; attempt++)
        {
            if (database.Schema.SchemaVersion > fromVersion && wasApplied())
                return;

            if (reconcileSchema is not null && attempt % 4 == 0 && !database.Kahuna.HostsSchemaLog(database.Id))
            {
                await reconcileSchema(database).ConfigureAwait(false);
                continue;
            }

            await Task.Delay(25).ConfigureAwait(false);
        }

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"Timed out waiting for forwarded schema apply for database '{database.Name}' after version {fromVersion}"
        );
    }

    private static bool ForwardedCreateTableApplied(DatabaseDescriptor database, CreateTableTicket ticket)
    {
        if (!database.Schema.Tables.TryGetValue(ticket.TableName, out TableSchema? tableSchema))
            return false;

        // Also wait for all index constraints to be replicated via the schema log.
        // ApplyAddIndex runs after ApplyCreateTable (separate Raft entries), so the table
        // may exist before all its constraints are visible.
        foreach (ConstraintInfo constraint in ticket.Constraints)
        {
            if (constraint.Type is ConstraintType.PrimaryKey or ConstraintType.IndexUnique or ConstraintType.IndexMulti or ConstraintType.IndexInverted)
            {
                if (tableSchema.Indexes?.Any(ix => string.Equals(ix.Name, constraint.Name, StringComparison.OrdinalIgnoreCase)) != true)
                    return false;
            }
        }

        return true;
    }

    private static bool ForwardedAlterTableApplied(DatabaseDescriptor database, AlterTableTicket ticket)
    {
        if (ticket.Operation == AlterTableOperation.RenameColumn)
        {
            // After rename, new name present in any table (table name unchanged).
            return database.Schema.Tables.TryGetValue(ticket.TableName, out TableSchema? ts) &&
                   ts.Columns?.Any(c => string.Equals(c.Name, ticket.NewName, StringComparison.OrdinalIgnoreCase)) == true;
        }

        if (!database.Schema.Tables.TryGetValue(ticket.TableName, out TableSchema? tableSchema))
            return false;

        return ticket.Operation switch
        {
            // A forwarded AddColumn is complete only when the column is Public — intermediate
            // staged states (DeleteOnly, WriteOnly) are not yet visible to queries.
            AlterTableOperation.AddColumn =>
                tableSchema.Columns?.Any(c => string.Equals(c.Name, ticket.Column.Name, StringComparison.OrdinalIgnoreCase) && c.State == SchemaElementState.Public) == true,
            AlterTableOperation.DropColumn =>
                tableSchema.Columns?.Any(c => string.Equals(c.Name, ticket.Column.Name, StringComparison.OrdinalIgnoreCase)) != true,
            _ => false
        };
    }

    private static bool ForwardedAlterIndexApplied(DatabaseDescriptor database, AlterIndexTicket ticket)
    {
        if (ticket.Operation == AlterIndexOperation.RenameIndex)
        {
            return database.Schema.Tables.TryGetValue(ticket.TableName, out TableSchema? ts) &&
                   ts.Indexes?.Any(ix => string.Equals(ix.Name, ticket.NewName, StringComparison.OrdinalIgnoreCase)) == true;
        }

        // Check TableSchema.Indexes (the source of truth). Fall back to SystemSchema
        // for nodes that haven't yet applied the migration (legacy path).
        bool existsInSchema = database.Schema.Tables.TryGetValue(ticket.TableName, out TableSchema? tableSchema) &&
                              tableSchema.Indexes is not null &&
                              tableSchema.Indexes.Any(ix => string.Equals(ix.Name, ticket.IndexName, StringComparison.OrdinalIgnoreCase));

        return ticket.Operation switch
        {
            AlterIndexOperation.AddIndex or AlterIndexOperation.AddUniqueIndex or AlterIndexOperation.AddPrimaryKey or AlterIndexOperation.AddInvertedIndex => existsInSchema,
            AlterIndexOperation.DropIndex or AlterIndexOperation.DropPrimaryKey => !existsInSchema,
            _ => false
        };
    }

    private static bool ForwardedDropTableApplied(DatabaseDescriptor database, DropTableTicket ticket)
    {
        return !database.Schema.Tables.ContainsKey(ticket.TableName)
            && !database.TableDescriptors.ContainsKey(ticket.TableName);
    }

    private static bool ForwardedRenameTableApplied(DatabaseDescriptor database, RenameTableTicket ticket)
    {
        return database.Schema.Tables.ContainsKey(ticket.NewName)
            && !database.Schema.Tables.ContainsKey(ticket.TableName);
    }

    private static bool ForwardedTruncateTableApplied(
        DatabaseDescriptor database, TruncateTableTicket ticket, long generationBefore, string? storageBefore)
    {
        if (!database.Schema.Tables.TryGetValue(ticket.TableName, out TableSchema? current))
            return false;

        return current.ContentsGeneration > generationBefore
            || !string.Equals(current.EffectiveStorageId, storageBefore, StringComparison.Ordinal);
    }

    private static bool ForwardedRelinkTableApplied(DatabaseDescriptor database, RelinkTableTicket ticket)
    {
        return database.Schema.Tables.ContainsKey(ticket.NewTableName);
    }

    private static bool ForwardedAlterConstraintApplied(DatabaseDescriptor database, AlterConstraintTicket ticket)
    {
        if (!database.Schema.Tables.TryGetValue(ticket.TableName, out TableSchema? ts))
            return false;

        if (ticket.Operation == AlterConstraintOperation.SetNotNull)
        {
            TableColumnSchema? col = ts.Columns?.FirstOrDefault(c => string.Equals(c.Name, ticket.ColumnName, StringComparison.OrdinalIgnoreCase));
            return col?.NotNull == true;
        }

        if (ticket.Operation == AlterConstraintOperation.DropNotNull)
        {
            TableColumnSchema? col = ts.Columns?.FirstOrDefault(c => string.Equals(c.Name, ticket.ColumnName, StringComparison.OrdinalIgnoreCase));
            return col?.NotNull == false;
        }

        if (ticket.Operation == AlterConstraintOperation.SetStorage)
        {
            TableColumnSchema? col = ts.Columns?.FirstOrDefault(c => string.Equals(c.Name, ticket.ColumnName, StringComparison.OrdinalIgnoreCase));
            return col is not null && col.EffectiveStorage == ticket.Storage;
        }

        bool constraintExists = ts.CheckConstraints?.Any(c => string.Equals(c.Name, ticket.ConstraintName, StringComparison.OrdinalIgnoreCase)) == true;
        return ticket.Operation == AlterConstraintOperation.AddCheck ? constraintExists : !constraintExists;
    }

    /// <summary>
    /// Whether a forwarded <c>COMMENT ON</c> is visible in this node's in-memory schema yet.
    /// Comparison is ordinal and null-aware on purpose: <c>IS NULL</c> (null) and <c>IS ''</c> (empty)
    /// are different outcomes, so treating them as equal would report "applied" for the wrong one.
    /// </summary>
    private static bool ForwardedCommentApplied(DatabaseDescriptor database, CommentTicket ticket)
    {
        if (!database.Schema.Tables.TryGetValue(ticket.TableName ?? "", out TableSchema? ts))
            return false;

        string? current = ticket.Target switch
        {
            CommentTarget.Table => ts.Comment,
            CommentTarget.Column => ts.Columns?.FirstOrDefault(
                c => string.Equals(c.Name, ticket.ElementName, StringComparison.OrdinalIgnoreCase))?.Comment,
            CommentTarget.Index => ts.Indexes?.FirstOrDefault(
                ix => string.Equals(ix.Name, ticket.ElementName, StringComparison.OrdinalIgnoreCase))?.Comment,
            _ => null
        };

        return string.Equals(current, ticket.Comment, StringComparison.Ordinal);
    }
}
