
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Catalogs;

/// <summary>
/// Drives a schema element through a staged online-schema-change sequence one adjacent
/// <c>SetElementState</c> transition at a time, waiting for every live cluster node to
/// ack the committed version before emitting the next delta.
///
/// <para>
/// This implements the <em>two-version invariant</em> (the architecture documentation) for
/// multi-step sequences: after each step all nodes are on the same version before the
/// coordinator advances to the next, so the cluster never has more than two adjacent
/// schema versions in flight simultaneously.
/// </para>
///
/// <para>
/// The coordinator is stateless beyond the job description; persistence enables leader-change
/// resume.  It must be called on the schema leader — followers should
/// forward DDL via the production HTTP path rather than running the
/// coordinator directly.
/// </para>
/// </summary>
public sealed class SchemaChangeCoordinator
{
    // Canonical ordering used to compute the transition path between any two states.
    private static readonly SchemaElementState[] StateOrder =
    [
        SchemaElementState.Absent,
        SchemaElementState.DeleteOnly,
        SchemaElementState.WriteOnly,
        SchemaElementState.Public,
    ];

    private readonly CatalogsManager catalogs;

    private readonly ILogger<ICamusDB>? logger;

    /// <summary>
    /// One resume at a time per database on this coordinator. The leader callback, the open-time
    /// resume, the sweep and a statement waiting for a handed-over job can all ask for a resume at
    /// once; two resumes running together would each pick the same job up, bump its attempts twice
    /// and run two backfills over the same rows. A request that finds a resume running marks it as
    /// pending, and the running resume goes round again before it ends, so no request is lost.
    /// </summary>
    private readonly ConcurrentDictionary<string, ResumeRun> resumeRuns = new();

    /// <summary>
    /// When a job that failed its last attempt on this node may be driven again, by job key
    /// (<see cref="RetryKey"/>). The sweep would otherwise retry a failing job at every tick and burn
    /// its attempt budget in a minute; a failed attempt waits <see cref="ResumeRetryBackoff"/>, doubled
    /// per attempt up to <see cref="ResumeRetryBackoffMax"/>. Node-local: another node that takes
    /// the job over starts afresh, as it should.
    /// </summary>
    private readonly ConcurrentDictionary<string, DateTime> retryNotBefore = new();

    /// <summary>The wait after the first failed attempt of a job before it is driven again on this node.</summary>
    public TimeSpan ResumeRetryBackoff { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>The longest wait between two attempts of a job on this node.</summary>
    public TimeSpan ResumeRetryBackoffMax { get; set; } = TimeSpan.FromMinutes(2);

    /// <summary>
    /// Optional callback invoked after each step completes and the ack gate has
    /// been crossed.  Receives the state just reached and the resulting schema
    /// version so tests can assert intermediate cluster state before proceeding.
    /// </summary>
    public Func<SchemaElementState, long, Task>? OnStepCompleted { get; set; }

    /// <summary>
    /// Optional delegate invoked once, just before a column transitions from
    /// <c>WriteOnly</c> to <c>Public</c>. Fires on both the initial run and any
    /// leader-change resume that starts from <c>WriteOnly</c>, closing the crash window.
    /// Must be set on the command-path coordinator and on the resume coordinator in
    /// <c>DatabaseOpener</c>. The token is cancelled when this node loses the schema leadership
    /// while the fill runs (<see cref="EmbeddedKahuna.RegisterSchemaLeadershipLostCallback"/>): the
    /// job is the next leader's from then on, and the fill must stop at its next batch.
    /// </summary>
    public Func<DatabaseDescriptor, string, ColumnInfo, CancellationToken, Task>? BackfillAsync { get; set; }

    /// <summary>
    /// Optional delegate invoked once, just before an index transitions from
    /// <c>WriteOnly</c> to <c>Public</c>. Receives the database, table name, index build
    /// info, the last committed backfill offset (null = start from beginning), and a
    /// checkpoint callback the implementation must invoke after each committed batch with
    /// the last processed rowId so a leader-change resume can skip already-indexed rows.
    /// Idempotent: using <c>backfillMode: true</c> in <c>PutIndexEntry</c> ensures re-runs
    /// on resume are safe even for unique indexes. The token is cancelled when this node loses the
    /// schema leadership while the backfill runs, as for <see cref="BackfillAsync"/>.
    /// </summary>
    public Func<DatabaseDescriptor, string, IndexBuildInfo, string?, Func<string, Task>?, CancellationToken, Task>? IndexBackfillAsync { get; set; }

    /// <summary>
    /// Delegate invoked once, just before a foreign key transitions from <c>WriteOnly</c> to
    /// <c>Public</c>. Receives the database, the child table name and the constraint name, and throws
    /// <see cref="CamusDBErrorCodes.ForeignKeyViolation"/> when a row has no parent. It runs after
    /// every live node acked <c>WriteOnly</c> and settled the transactions that wrote either table
    /// before that (<see cref="RequireEarlierWritersSettledAsync"/>). So every write since then is
    /// enforced, no write from before can still commit, and the pass needs no lock; any orphan it
    /// finds was committed in the window before the ack.
    ///
    /// <para>On a violation the coordinator removes the constraint (<c>WriteOnly → Absent</c>), deletes
    /// the job and rethrows, so the DDL fails and nothing is left half-rolled-out. It must be set on the
    /// command-path coordinator and on the resume coordinator in <c>DatabaseOpener</c>; without it a
    /// foreign key would be published unvalidated.</para>
    /// </summary>
    public Func<DatabaseDescriptor, string, string, Task>? ForeignKeyValidationAsync { get; set; }

    /// <summary>
    /// Delegate that drops one index of a table: its entries and its schema entry. Called after a
    /// foreign key that failed validation was removed, for the index the engine had built for that
    /// constraint (<see cref="TableIndexSchema.OwnerConstraintId"/>). Receives the database, the table
    /// name and the index name. Without it, the coordinator drops only the schema entry, and the
    /// entries stay in storage, unreachable.
    /// </summary>
    public Func<DatabaseDescriptor, string, string, Task>? DropIndexAsync { get; set; }

    /// <summary>
    /// Reads every row of a table against a CHECK or a NOT NULL constraint, by table name, element kind
    /// (<see cref="SchemaElementKind.Check"/> or <see cref="SchemaElementKind.NotNull"/>) and constraint
    /// name. It throws <see cref="CamusDBErrorCodes.CheckConstraintViolation"/> or
    /// <see cref="CamusDBErrorCodes.NotNullViolation"/> for a row that breaks the constraint, and
    /// returns when the constraint no longer exists. Required by
    /// <see cref="ValidateRowConstraintAsync"/>, and by a resume that finds such a job.
    /// </summary>
    public Func<DatabaseDescriptor, string, SchemaElementKind, string, Task>? RowConstraintValidationAsync { get; set; }

    /// <summary>
    /// Delegate that drops the sequence an added identity column owned, after that column was removed
    /// again. Receives the database, the table id and the sequence id. It must drop the sequence only
    /// when the table owns it and no column still draws from it. Set on the command-path coordinator and
    /// on the resume coordinator in <c>DatabaseOpener</c>; without it the sequence stays, owned by the
    /// table, and goes when the table goes.
    /// </summary>
    public Func<DatabaseDescriptor, string, string, Task>? ReleaseOwnedSequenceAsync { get; set; }

    /// <summary>
    /// Delegate that removes the entries of one index from storage, by database, storage id and the
    /// index's stable id (<see cref="TableIndexSchema.KvId"/>), and returns true when the key space is
    /// confirmed empty. <see cref="RemoveOwnedElementAsync"/> calls it after an owned index left the schema,
    /// and <see cref="TakeBackIndexAsync(DatabaseDescriptor, SchemaChangeJob, IndexBuildInfo, long, Exception)"/>
    /// after a failed one did. Without it the entries stay in storage, unreachable.
    /// </summary>
    public Func<DatabaseDescriptor, string, string, Task<bool>>? PurgeIndexEntriesAsync { get; set; }

    /// <summary>
    /// Delegate that starts the run of a <see cref="DeferredPurgeRecord"/> in the background and returns at
    /// once. <see cref="RunIndexDropAsync"/> calls it after a dropped index left the schema of every node and
    /// its record replaced its job. Without it the record waits for the next purge run of the sweep
    /// (<see cref="DatabaseDescriptor.MarkDeferredPurgesDue"/>). Set on the command-path coordinator and on
    /// the resume coordinator in <c>DatabaseOpener</c>.
    /// </summary>
    public Action<DatabaseDescriptor, DeferredPurgeRecord>? SchedulePurge { get; set; }

    /// <summary>
    /// The schema-leader term the last job run or resume on this coordinator read when it started
    /// (<see cref="EmbeddedKahuna.SchemaLeaderTerm"/>). Every job-record write of that run carries it,
    /// so a statement's compensation can fence its own job-record delete with the same term.
    /// </summary>
    public long LeaderTerm { get; private set; }

    /// <summary>
    /// The number of schema deltas the last <see cref="RunJobAsync"/> on this coordinator proposed, one
    /// schema version each. A statement that stages an element for an explicit transaction reads it to
    /// check that the shared schema moved by its own steps only.
    /// </summary>
    public int StepsProposed { get; private set; }

    /// <summary>
    /// True once the last <see cref="RunJobAsync"/> on this coordinator wrote its own job record. A
    /// statement takes an element back after a failure only when it is true: before the write, the job key
    /// can still hold another job, such as the drop of an earlier index of the same name that the run was
    /// settling, and a take-back would write over that job and lose the purge it stands for.
    /// </summary>
    public bool JobRecorded { get; private set; }

    /// <summary>
    /// Test-only seam: awaited by a <c>DROP INDEX</c> after its job is written and before its first step,
    /// so a test can stop the drop while the index is still <c>Public</c>. Null in production.
    /// </summary>
    internal Func<Task>? TestInterceptAfterIndexDropRecorded;

    /// <summary>
    /// Test-only seam: awaited before the job of a dropped index is replaced by its purge record, so a test
    /// can fail that write. Null in production.
    /// </summary>
    internal Func<Task>? TestInterceptBeforeIndexDropRecord;

    /// <summary>
    /// Test-only seam: replaces the read of the schema-leader term, so a test on one node can play a
    /// successor that took a job over in a newer term. Null in production.
    /// </summary>
    internal Func<DatabaseDescriptor, long>? ReadLeaderTermForTesting;

    /// <summary>
    /// How long a driver that handed its job over waits for the next schema leader's outcome before
    /// it answers that the change is still in progress. The successor fills the same table the driver
    /// was filling, so this is a budget for a whole fill, not for a round trip. Settable by tests.
    /// </summary>
    internal static TimeSpan HandoverOutcomeWait = TimeSpan.FromMinutes(10);

    /// <summary>The interval at which a driver that handed its job over reads the job record.</summary>
    internal static TimeSpan HandoverOutcomePoll = TimeSpan.FromMilliseconds(250);

    public SchemaChangeCoordinator(CatalogsManager catalogs, ILogger<ICamusDB>? logger = null)
    {
        this.catalogs = catalogs;
        this.logger = logger;
    }

    /// <summary>
    /// Advances the named column element from its current state toward
    /// <see cref="SchemaChangeJob.TargetState"/>, one adjacent transition at a time.
    ///
    /// <para>
    /// When the column does not yet exist (state = <c>Absent</c>) and the target
    /// requires an add sequence, <paramref name="columnDefinition"/> is used to
    /// create the column in <c>DeleteOnly</c> as the first step.  A null
    /// <paramref name="columnDefinition"/> is accepted when the column already
    /// exists (state transitions only).
    /// </para>
    ///
    /// <para><b>The DDL gate.</b> Each delta the job proposes is proposed under the database's
    /// <see cref="SchemaDdlGate"/>, and the job holds its table for its whole run
    /// (<see cref="SchemaDdlGate.HoldTable"/>). Between the <c>WriteOnly</c> step and the
    /// <c>Public</c> step, while the job waits for the earlier writers to settle and then backfills or
    /// validates every row of the table, the gate is <em>released</em>: that phase proposes nothing,
    /// and it is the one that takes minutes on a loaded table. DDL on other tables of the database runs
    /// meanwhile; DDL on this table waits for the hold. <paramref name="gateHeldByCaller"/> says
    /// whether the caller entered the gate before handing the job over, as the DDL statements do, so
    /// that it finds the gate held again when this method returns or throws, and its own compensation
    /// and its <c>finally</c> release are balanced. A caller that holds nothing, such as the resume on
    /// a new leader, passes false and gets the gate back released.</para>
    ///
    /// <para><b>A job whose driver lost the schema leadership is answered from its outcome.</b> The
    /// job record is stamped with the schema-leader term this node read when it took the job on, and
    /// no record write of an older term lands over it (<c>CoordinatorJobStore</c>); the fill is
    /// cancelled the moment the leadership is lost. A failure that follows a leadership change is not
    /// this driver's to repair or to report as "nothing was committed": the record stays, the next
    /// leader's resume drives it, and this method waits for that outcome
    /// (<see cref="AnswerFromHandedOverJobAsync"/>). It returns normally when the successor brought
    /// the element to the target, and throws <see cref="SchemaChangeHandedOverException"/> when the
    /// successor took it back, with the reason it recorded, or when the job is still in progress after
    /// <see cref="HandoverOutcomeWait"/>. When this node leads again meanwhile, it drives the job to
    /// its end itself, through the resume.</para>
    ///
    /// <para>A job that an explicit transaction owns (<see cref="SchemaChangeJob.OwnerChangeSetId"/>) is
    /// not answered from its outcome, because no resume drives it. After a leadership change it fails
    /// with <see cref="CamusDBErrorCodes.TransactionMustRetry"/>, and the owner's rollback removes the
    /// element.</para>
    /// </summary>
    public async Task RunJobAsync(
        DatabaseDescriptor database,
        SchemaChangeJob job,
        ColumnInfo? columnDefinition = null,
        IndexBuildInfo? indexBuildInfo = null,
        CancellationToken cancellationToken = default,
        bool gateHeldByCaller = false
    )
    {
        SchemaDdlGateHold gate = new(database.DdlGate, gateHeldByCaller);
        long term = ReadLeaderTerm(database);
        LeaderTerm = term;
        StepsProposed = 0;
        JobRecorded = false;

        try
        {
            // The state is read, and the job recorded, under the gate: a drop or a rename of the table
            // cannot slip between the read and the first delta, and the record is visible to a branch
            // create that checks for pending jobs under the same gate.
            await gate.AcquireAsync().ConfigureAwait(false);

            SchemaElementState current = GetCurrentElementState(database.Schema, job.TableName, job.ElementName, job.ElementKind);
            SchemaElementState[] path = ComputePathFor(job.ElementKind, current, job.TargetState);

            if (path.Length == 0)
                return;

            // The key can still hold the job of a DROP INDEX of an earlier index with this name. The
            // write below would replace it, and the purge of that index would be lost.
            if (await catalogs.TryLoadCoordinatorJobAsync(database, job.TableId, job.ElementName).ConfigureAwait(false) is { IndexDrop: true } earlierDrop)
                await SettleEarlierIndexDropAsync(database, earlierDrop, term).ConfigureAwait(false);

            // Persist the job (attempt 0) so a new leader can resume if this coordinator is
            // interrupted. ResumeJobsAsync bumps the attempt count on each pickup and abandons the
            // job once it exhausts the retry budget, so a doomed job can't loop forever.
            await catalogs.PersistCoordinatorJobAsync(
                database, BuildPersistedJob(job, columnDefinition, indexBuildInfo, attempts: 0, term)
            ).ConfigureAwait(false);
            JobRecorded = true;

            await DriveToTargetAsync(database, job, columnDefinition, indexBuildInfo, startOffset: null, current, path, currentAttempts: 0, term, gate, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // An owned job is never answered from a successor: no resume drives it, so nothing would
            // finish it. The statement fails, and its compensation or its owner's rollback removes the
            // element. After a change of the schema leader the failure carries a retryable code: the
            // owner rolls back, and the whole transaction can run again.
            if (job.OwnerChangeSetId is not null)
            {
                if (!JobWasHandedOver(database, term, ex))
                    throw;

                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionMustRetry,
                    $"The schema leader of database '{database.Name}' changed while the transaction staged {DescribeElement(job)} " +
                    $"on table '{job.TableName}' ({ex.Message}). Roll back the transaction and run it again",
                    ex);
            }

            if (!JobWasHandedOver(database, term, ex))
                throw;

            await AnswerFromHandedOverJobAsync(database, job, term, ex, gate).ConfigureAwait(false);
        }
        finally
        {
            await gate.RestoreAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The schema-leader term this node reads now, or zero when it is not known (a node that does not
    /// host the schema log). A zero term fences nothing.
    /// </summary>
    private long ReadLeaderTerm(DatabaseDescriptor database) =>
        ReadLeaderTermForTesting is { } read ? read(database) : database.Kahuna.SchemaLeaderTerm(database.Id);

    /// <summary>
    /// Whether a failure of a job this node drove under <paramref name="term"/> means the job is no
    /// longer this node's: a record write was refused because a newer term owns the record, or the
    /// schema-leader term moved since the job started. The second covers a step the schema log
    /// refused as not-leader, a fill cancelled by the loss of leadership, and any other failure that
    /// came with a leadership change: whatever the failure was, the record is now driven by the
    /// current leader, and this driver must neither take the element back nor report a definite
    /// failure on its own. A node that reads no term (zero) is never fenced.
    /// </summary>
    private bool JobWasHandedOver(DatabaseDescriptor database, long term, Exception failure) =>
        failure is CoordinatorJobTakenOverException
        || (term > 0 && ReadLeaderTerm(database) != term);

    /// <summary>
    /// Waits for the outcome of a job this node handed over to the next schema leader, and answers
    /// the statement that started it from that outcome. The gate is released while this waits, and
    /// held again on return. The table hold of the job is already gone, so a resume on this node can
    /// drive the job when this node leads again; this method runs that resume itself when it sees
    /// that the record is older than the current term and nobody holds the table, which is the case
    /// where this node was re-elected after its own resume had found the job still running.
    /// </summary>
    private async Task AnswerFromHandedOverJobAsync(DatabaseDescriptor database, SchemaChangeJob job, long term, Exception failure, SchemaDdlGateHold gate)
    {
        if (logger?.IsEnabled(LogLevel.Information) == true)
        {
            string element = DescribeElement(job);
            Log.LogSchemaChangeHandedOver(logger, element, job.TableName, database.Name, term, failure.Message);
        }

        gate.Release();

        try
        {
            DateTime deadline = DateTime.UtcNow.Add(HandoverOutcomeWait);
            PersistedCoordinatorJob? lastSeen = null;

            while (true)
            {
                PersistedCoordinatorJob? record = await catalogs.TryLoadCoordinatorJobAsync(database, job.TableId, job.ElementName).ConfigureAwait(false);

                if (record is null)
                    break;

                lastSeen = record;

                // A resume that fails leaves the record as it was; the next round drives it again
                // after the poll interval, not at once.
                if (await ThisNodeShouldDriveAsync(database, job, record).ConfigureAwait(false))
                    await ResumeJobsAsync(database, CoordinatorResumeTrigger.HandoverWait).ConfigureAwait(false);

                if (DateTime.UtcNow >= deadline)
                    throw new SchemaChangeHandedOverException(
                        CamusDBErrorCodes.InvalidInternalOperation,
                        $"The change to {DescribeElement(job)} of table '{job.TableName}' was handed over to the schema leader that followed " +
                        $"this node and is still in progress after {HandoverOutcomeWait.TotalSeconds:0} s; it completes in the background, " +
                        "check the table's schema before running the statement again");

                await Task.Delay(HandoverOutcomePoll).ConfigureAwait(false);
            }

            // The record is gone: the job finished. The local schema can trail its last delta by an
            // acknowledgement, so the state is read once it is settled.
            SchemaElementState state = await WaitForSettledStateAsync(database, job).ConfigureAwait(false);

            if (state == job.TargetState)
            {
                if (logger?.IsEnabled(LogLevel.Information) == true)
                {
                    string element = DescribeElement(job);
                    Log.LogSchemaChangeCompletedBySuccessor(logger, element, job.TableName, database.Name);
                }
                return;
            }

            if (lastSeen is { FailureCode: { } code, FailureMessage: { } message })
                throw new SchemaChangeHandedOverException(
                    code,
                    $"{message} (the change to {DescribeElement(job)} of table '{job.TableName}' was handed over to the schema leader " +
                    "that followed this node, which took it back)");

            throw new SchemaChangeHandedOverException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"The change to {DescribeElement(job)} of table '{job.TableName}' was handed over to the schema leader that followed " +
                $"this node, which did not bring it to {job.TargetState} (the element is {state}); see that node's log for the reason");
        }
        finally
        {
            await gate.AcquireAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// True when the handed-over job has no live driver and this node is the one to drive it: this
    /// node leads the schema log again, in a term newer than the record's, and no staged change holds
    /// the table here. A record stamped with the current term is being driven by this node's own
    /// resume already, and one stamped with a newer term than this node knows belongs to a leader this
    /// node has not heard from yet.
    /// </summary>
    private async ValueTask<bool> ThisNodeShouldDriveAsync(DatabaseDescriptor database, SchemaChangeJob job, PersistedCoordinatorJob record)
    {
        long term = ReadLeaderTerm(database);

        if (term <= 0 || record.LeaderTerm >= term || database.DdlGate.IsTableHeld(job.TableName))
            return false;

        return await database.Kahuna.AmISchemaLeaderAsync(database.Id, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// The element's state once it is settled: its target or <c>Absent</c>, which are the two ends of
    /// a job. Waits up to the schema acknowledgement timeout for a last delta this node has not applied
    /// yet, and returns whatever state it reads then.
    /// </summary>
    private static async Task<SchemaElementState> WaitForSettledStateAsync(DatabaseDescriptor database, SchemaChangeJob job)
    {
        DateTime deadline = DateTime.UtcNow.Add(database.Kahuna.SchemaAckWaitTimeout);

        while (true)
        {
            SchemaElementState state = GetCurrentElementState(database.Schema, job.TableName, job.ElementName, job.ElementKind);

            if (state == job.TargetState || state == SchemaElementState.Absent || DateTime.UtcNow >= deadline)
                return state;

            await Task.Delay(HandoverOutcomePoll).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Runs the adjacent-transition steps in <paramref name="path"/>, gating on the cluster-wide
    /// ack of each version (enforced inside the <c>Replicate*</c> methods). Deletes the durable
    /// job record only when the element actually reaches the target; a transient failure (e.g.
    /// leadership loss) leaves the record so a new leader can resume it.
    ///
    /// <para>The caller holds <paramref name="gate"/>. Every delta is proposed with it held; the table
    /// is held for the whole run; and the long phase before <c>Public</c> runs with the gate released,
    /// as <see cref="RunJobAsync"/> describes. The gate is held again when this returns or throws.</para>
    /// </summary>
    private async Task DriveToTargetAsync(
        DatabaseDescriptor database,
        SchemaChangeJob job,
        ColumnInfo? columnDefinition,
        IndexBuildInfo? indexBuildInfo,
        string? startOffset,
        SchemaElementState current,
        SchemaElementState[] path,
        int currentAttempts,
        long term,
        SchemaDdlGateHold gate,
        CancellationToken cancellationToken
    )
    {
        await gate.AcquireAsync().ConfigureAwait(false);

        using SchemaDdlGate.StagedTableHold tableHold = database.DdlGate.HoldTable(job.TableId, job.TableName, DescribeElement(job));

        // The fill or the backfill stops at its next batch when this node loses the schema
        // leadership: from then on the job is the next leader's, and two drivers filling one table
        // would fight over its row locks. A term this node does not know (zero) watches nothing.
        using CancellationTokenSource stopOnLeadershipLoss = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using IDisposable? leadershipWatch = term > 0
            ? database.Kahuna.RegisterSchemaLeadershipLostCallback(database.Id, lostTerm =>
            {
                if (lostTerm >= term)
                    stopOnLeadershipLoss.Cancel();

                return Task.CompletedTask;
            })
            : null;

        try
        {
            foreach (SchemaElementState nextState in path)
            {
                cancellationToken.ThrowIfCancellationRequested();

                // Backfill existing rows just BEFORE the element becomes Public.
                // `current` is still the PRIOR state (not yet reassigned), so this fires
                // exactly on the WriteOnly → Public transition — both on initial run and
                // on a leader-change resume that starts from WriteOnly.
                if (current == SchemaElementState.WriteOnly && nextState == SchemaElementState.Public)
                {
                    // Nothing in this phase proposes a delta, and it reads or writes every row of the
                    // table, so the gate is released for it: DDL on the other tables of the database
                    // runs meanwhile, while the table hold keeps DDL on this table waiting. A
                    // compensation inside the phase takes the gate again before it proposes.
                    gate.Release();

                    if (logger?.IsEnabled(LogLevel.Debug) == true)
                    {
                        string element = DescribeElement(job);
                        string phase = PhaseName(job.ElementKind);
                        Log.LogStagedChangeReleasesDdlGate(logger, element, job.TableName, phase, database.Name);
                    }

                    try
                    {
                        if (job.ElementKind == SchemaElementKind.Column)
                        {
                            await SettleAndFillColumnOrTakeBackAsync(database, job, columnDefinition, currentAttempts, term, gate, stopOnLeadershipLoss.Token).ConfigureAwait(false);
                        }
                        else
                        {
                            await RequireEarlierWritersSettledAsync(database, job).ConfigureAwait(false);
                        }

                        if (job.ElementKind == SchemaElementKind.Index &&
                            IndexBackfillAsync is not null &&
                            indexBuildInfo is not null)
                        {
                            // Build a checkpoint callback: after each committed batch, persist the
                            // last processed rowId so a leader-change resume skips already-indexed rows.
                            // The write carries this driver's term: a checkpoint of a driver whose job
                            // the next leader took over is refused, and the backfill stops there.
                            Func<string, Task> checkpoint = async offset =>
                            {
                                PersistedCoordinatorJob cp = BuildPersistedJob(job, columnDefinition, indexBuildInfo, currentAttempts, term);
                                cp.StartOffset = offset;
                                await catalogs.PersistCoordinatorJobAsync(database, cp).ConfigureAwait(false);
                            };

                            await IndexBackfillAsync(database, job.TableName, indexBuildInfo, startOffset, checkpoint, stopOnLeadershipLoss.Token).ConfigureAwait(false);
                        }
                        else if (job.ElementKind == SchemaElementKind.ForeignKey)
                        {
                            await ValidateForeignKeyOrRemoveAsync(database, job, gate).ConfigureAwait(false);
                        }
                    }
                    finally
                    {
                        // Taken again whatever happened: the Public step, and the caller's compensation
                        // after a failure, both propose deltas.
                        await gate.AcquireAsync().ConfigureAwait(false);
                    }

                    // An owned job ends here, filled or backfilled and still WriteOnly. The step to
                    // Public is in its owner's change set, and the record stays until that change set
                    // is published or the element is removed.
                    if (job.OwnerChangeSetId is not null)
                        break;
                }

                if (current == SchemaElementState.Absent && nextState == SchemaElementState.DeleteOnly)
                {
                    // First step of an add sequence: create the element in DeleteOnly state.
                    if (job.ElementKind == SchemaElementKind.Column)
                    {
                        if (columnDefinition is null)
                            throw new CamusDBException(
                                CamusDBErrorCodes.InvalidInput,
                                $"A ColumnInfo is required to add column '{job.ElementName}' to table '{job.TableName}' (current state is Absent)"
                            );

                        await ProposeStepAsync(database, gate, () => catalogs.ReplicateAddColumnInStateAsync(
                            database, job.TableName, columnDefinition, SchemaElementState.DeleteOnly
                        )).ConfigureAwait(false);
                    }
                    else
                    {
                        if (indexBuildInfo is null)
                            throw new CamusDBException(
                                CamusDBErrorCodes.InvalidInput,
                                $"An IndexBuildInfo is required to add index '{job.ElementName}' to table '{job.TableName}' (current state is Absent)"
                            );

                        await ProposeStepAsync(database, gate, () => catalogs.ReplicateAddIndexInStateAsync(
                            database, job.TableName, indexBuildInfo, SchemaElementState.DeleteOnly
                        )).ConfigureAwait(false);
                    }
                }
                else
                {
                    // Subsequent steps: move the existing element to the next adjacent state.
                    await ProposeStepAsync(database, gate, () => catalogs.ReplicateElementStateAsync(
                        database, job.TableName, job.ElementName, nextState, job.ElementKind
                    )).ConfigureAwait(false);
                }

                current = nextState;
                StepsProposed++;

                if (OnStepCompleted is not null)
                    await OnStepCompleted(nextState, database.Schema.SchemaVersion).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException ex) when (term > 0 && stopOnLeadershipLoss.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            // The loss is announced before the next term is visible here, so a comparison of terms would
            // not see it. The job is the next leader's, and the statement is answered from its outcome.
            throw new CoordinatorJobTakenOverException(job.TableName, job.ElementName, term, ex);
        }
        finally
        {
            await gate.AcquireAsync().ConfigureAwait(false);

            if (current == job.TargetState)
            {
                try
                {
                    await catalogs.DeleteCoordinatorJobAsync(database, job.TableId, job.ElementName, term).ConfigureAwait(false);
                }
                catch (CoordinatorJobTakenOverException ex)
                {
                    // The element reached its target under this driver's last proposal, and the next
                    // leader took the record over meanwhile. Its resume finds nothing left to drive
                    // and deletes the record; this driver's statement is answered from the target.
                    logger?.LogInformation(ex.Message + "; the element is at its target and that leader deletes the record");
                }
            }
        }
    }

    /// <summary>How often a step that waits for a pending change set looks whether it ended.</summary>
    private static readonly TimeSpan PendingChangeSetPoll = TimeSpan.FromMilliseconds(25);

    /// <summary>
    /// How long a step waits for pending change sets beyond the time after which the resolver decides an
    /// abandoned one (<see cref="CamusDBOptions.TransactionalDdlResolveAfterMs"/>).
    /// </summary>
    private const int PendingChangeSetWaitMarginMs = 10_000;

    /// <summary>
    /// Proposes one step of a staged change, and waits when the schema log refuses it because the change
    /// set of a committing transaction is not published yet. The DDL lock keeps the two apart, but it can
    /// be lost, and a statement on another node can free it for a moment. A refused step must not fail the
    /// change: the element is half rolled out by then, and its removal would meet the same refusal.
    ///
    /// <para>The caller holds <paramref name="gate"/>. It is released while this waits, because the publish
    /// of the change set needs it, and held again on return. The table hold keeps other statements of this
    /// node off the table meanwhile, and the dry run of the next attempt checks the step against whatever
    /// landed. Any other refusal, and one that outlasts the wait, is thrown.</para>
    /// </summary>
    private static async Task ProposeStepAsync(DatabaseDescriptor database, SchemaDdlGateHold gate, Func<Task> propose)
    {
        long deadline = PendingChangeSetDeadline(database);

        while (true)
        {
            long version = database.Schema.SchemaVersion;

            try
            {
                await propose().ConfigureAwait(false);
                return;
            }
            catch (CamusDBException ex) when (IsRefusedForPendingChangeSet(database, ex, version, deadline))
            {
            }

            await WaitForPendingChangeSetAsync(database, gate, deadline).ConfigureAwait(false);
        }
    }

    /// <summary>The end of the wait of one step for pending change sets (<see cref="ProposeStepAsync"/>).</summary>
    private static long PendingChangeSetDeadline(DatabaseDescriptor database) =>
        Environment.TickCount64 + database.Options.TransactionalDdlResolveAfterMs + PendingChangeSetWaitMarginMs;

    /// <summary>
    /// Whether <paramref name="failure"/> of a step proposed at schema version <paramref name="versionBefore"/>
    /// is the schema log's refusal while the change set of a committing transaction was pending, with time left
    /// before <paramref name="deadline"/>. A change set that ended between the refusal and this read shows as a
    /// moved version.
    /// </summary>
    private static bool IsRefusedForPendingChangeSet(DatabaseDescriptor database, CamusDBException failure, long versionBefore, long deadline) =>
        failure.Code == CamusDBErrorCodes.TransactionMustRetry
        && Environment.TickCount64 < deadline
        && (database.Schema.PendingChangeSet is not null || database.Schema.SchemaVersion != versionBefore);

    /// <summary>
    /// Waits, with <paramref name="gate"/> released, until no change set is pending or <paramref name="deadline"/>
    /// passed, and returns with the gate held.
    /// </summary>
    private static async Task WaitForPendingChangeSetAsync(DatabaseDescriptor database, SchemaDdlGateHold gate, long deadline)
    {
        gate.Release();
        try
        {
            while (database.Schema.PendingChangeSet is not null && Environment.TickCount64 < deadline)
                await Task.Delay(PendingChangeSetPoll).ConfigureAwait(false);
        }
        finally
        {
            await gate.AcquireAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Decides a job that an explicit transaction owns (<see cref="PersistedCoordinatorJob.OwnerChangeSetId"/>)
    /// on a resume. The resume never drives such a job. The owner's KV commit deletes the record
    /// (<see cref="ChangeSetCommitter"/>), so a record that is still there means that the owner did not
    /// commit, or did not end yet.
    /// <list type="bullet">
    /// <item>The owner's change set is pending: its KV commit is on its way, and its publish or its abort
    /// decides, so the job waits.</item>
    /// <item>Otherwise the owner may still be open, and an open owner holds the DDL lock of the database. The
    /// resume tries that lock once, and leaves the job when another holder has it.</item>
    /// <item>With the lock, it reads the record again: <paramref name="persisted"/> was read by a scan that
    /// can be older than the owner's commit or rollback. A record that is gone, or that names another owner,
    /// leaves nothing to do. Otherwise the owner never committed; <c>aborted</c> in its decision key stops a
    /// late commit, and the element is removed. See
    /// <see cref="PendingChangeSetResolver.AbortOwnerAndReadJobAsync"/>.</item>
    /// </list>
    /// Neither the element nor the decision key proves anything on its own. A staged CHECK or NOT NULL, and
    /// the backing index of a staged foreign key, are readable before their owner commits, and the work
    /// after a commit deletes the decision key.
    /// <para>The order of the locks is the DDL lock, then the DDL gate, as on every path
    /// (<see cref="TransactionalDdlLock"/>).</para>
    /// </summary>
    internal async Task ResumeOwnedJobAsync(DatabaseDescriptor database, PersistedCoordinatorJob persisted, string tableName)
    {
        TransactionSchemaScope.Suppress();

        if (OwnerIsPending(database, persisted.OwnerChangeSetId!))
            return;

        await using TransactionalDdlLock? ddlLock = await TransactionalDdlLock.TryAcquireAsync(database, logger).ConfigureAwait(false);
        if (ddlLock is null)
            return;

        await SettleOwnedJobAsync(database, persisted, tableName).ConfigureAwait(false);
    }

    /// <summary>
    /// Decides one owned job for a caller that holds the DDL lock of the database: the coordinator's resume
    /// (<see cref="ResumeOwnedJobAsync"/>), and a DDL transaction or schema statement that just took the lock
    /// (<see cref="SettleAbandonedOwnedJobsAsync"/>). The holder knows that the owner ended or lost the lock.
    /// The steps are the ones <see cref="ResumeOwnedJobAsync"/> lists: wait for a pending owner, read the
    /// record again under the owner's decision key, write <c>aborted</c> and remove the element.
    /// <para>Returns true when no element that this job staged for an owner without a commit is left in the
    /// schema: the owner committed, the record is gone or names another owner, or the element was removed.
    /// False when the owner's change set is pending, when its decision could not be read, or when the
    /// removal failed; the record stays for a later run. Never throws.</para>
    /// </summary>
    internal async Task<bool> SettleOwnedJobAsync(DatabaseDescriptor database, PersistedCoordinatorJob persisted, string tableName)
    {
        TransactionSchemaScope.Suppress();

        string owner = persisted.OwnerChangeSetId!;

        // Read with the lock held: the owner can have announced its change set meanwhile.
        if (OwnerIsPending(database, owner))
            return false;

        PersistedCoordinatorJob? abandoned;
        try
        {
            abandoned = await PendingChangeSetResolver.AbortOwnerAndReadJobAsync(database, persisted).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex,
                "Could not read the decision of change set {ChangeSetId}, which owns the {Kind} {Element} of table {Table} in database {Database}; a later resume tries again",
                owner, persisted.ElementKind, persisted.ElementName, tableName, database.Name);
            return false;
        }

        if (abandoned is null)
        {
            ClearBackoff(database, persisted);
            return true;
        }

        logger?.LogWarning(
            "Removing the {Kind} {Element} of table {Table} in database {Database}: change set {ChangeSetId}, which staged it, ended without a commit",
            abandoned.ElementKind, abandoned.ElementName, tableName, database.Name, owner);

        bool removed = await RemoveOwnedElementAsync(database, abandoned).ConfigureAwait(false);
        await DeleteDecisionOfRemovedOwnerAsync(database, owner).ConfigureAwait(false);

        return removed;
    }

    /// <summary>
    /// Removes the elements that DDL transactions staged on shared tables and did not commit, for a caller
    /// that just took the DDL lock of the database and is about to read its schema: the first schema
    /// statement of a DDL transaction (<see cref="TransactionSchemaOverlay.OpenAsync"/>) and a schema
    /// statement outside one.
    ///
    /// <para><b>Why the holder does it.</b> A staged CHECK, NOT NULL or foreign key is in the shared schema
    /// and in force before its owner commits, and a staged index or column is there in <c>WriteOnly</c>.
    /// The owner removes them at its rollback while it holds the lock. An owner that lost the lock (its node
    /// stopped for longer than the lease) leaves them behind until the coordinator's resume comes. A
    /// statement that reads the schema in between would take such an element for a committed one: a
    /// <c>SET NOT NULL</c> on that column would answer success with nothing of its own, and the late
    /// removal would then take the constraint away from under it. Every open owner holds the DDL lock, so
    /// the holder knows that the owner of any record it finds ended or lost the lock, and can decide it
    /// with <see cref="SettleOwnedJobAsync"/>, foreign keys first as in <see cref="RemoveOwnedElementsOfAsync"/>.</para>
    ///
    /// <para>Returns false when an element of an owner without a commit can still be in the schema; the
    /// caller then refuses its statement with a retryable code. A read of the records that fails throws the
    /// same retryable code. A record whose target is <c>Absent</c> is a
    /// removal that the resume finishes, and is left to it. The read costs one bounded scan
    /// (<see cref="CatalogsManager.LoadOwnedCoordinatorJobsAsync"/>).</para>
    ///
    /// <para><paramref name="holdsDdlLock"/> is for a caller that cannot be sure of the lock: a schema
    /// statement outside a transaction shares it with the statements of its node, and can join them shortly
    /// after a DDL transaction took it (<see cref="StatementDdlLock"/>). It is asked only when a record was
    /// found, so the usual statement pays for no lock round trip. When it answers false, a DDL transaction
    /// holds the lock, the records are that transaction's or were decided by it, and nothing is done.</para>
    ///
    /// <para>The caller must not hold the DDL gate: a removal takes it for its proposals.</para>
    /// </summary>
    internal async Task<bool> SettleAbandonedOwnedJobsAsync(
        DatabaseDescriptor database, Func<Task<bool>>? holdsDdlLock = null, CancellationToken cancellationToken = default)
    {
        TransactionSchemaScope.Suppress();

        List<PersistedCoordinatorJob> jobs;
        try
        {
            jobs = await catalogs.LoadOwnedCoordinatorJobsAsync(database, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not CamusDBException)
        {
            // The read waits for the leader of the partition that holds the meta bucket. The statement did
            // nothing yet, so a read that fails during a leader change is a retryable refusal.
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionMustRetry,
                $"The schema changes that transactions staged in database '{database.Name}' could not be read; retry the statement", ex);
        }

        jobs.RemoveAll(static job => job.TargetState == SchemaElementState.Absent);

        if (jobs.Count == 0)
            return true;

        if (holdsDdlLock is not null && !await holdsDdlLock().ConfigureAwait(false))
            return true;

        jobs.Sort((a, b) => RemovalOrder(a.ElementKind).CompareTo(RemovalOrder(b.ElementKind)));

        bool settled = true;

        foreach (PersistedCoordinatorJob job in jobs)
        {
            string tableName = FindTableById(database.Schema, job.TableId)?.Name ?? job.TableName;

            if (!await SettleOwnedJobAsync(database, job, tableName).ConfigureAwait(false))
                settled = false;
        }

        return settled;
    }

    /// <summary>
    /// Deletes the decision key of <paramref name="owner"/> once no job record names it any more. Never
    /// throws: a key that stays is not read again, because the records it answers for are gone.
    /// </summary>
    private async Task DeleteDecisionOfRemovedOwnerAsync(DatabaseDescriptor database, string owner)
    {
        try
        {
            List<PersistedCoordinatorJob> jobs = await catalogs.LoadCoordinatorJobsAsync(database).ConfigureAwait(false);

            if (jobs.Exists(job => string.Equals(job.OwnerChangeSetId, owner, StringComparison.Ordinal)))
                return;

            await PendingChangeSetResolver.DeleteAbortedDecisionAsync(database, owner).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex, "Could not delete the decision key of change set {ChangeSetId} of database {Database}", owner, database.Name);
        }
    }

    private static bool OwnerIsPending(DatabaseDescriptor database, string changeSetId) =>
        database.Schema.PendingChangeSet is { } pending
        && string.Equals(pending.ChangeSetId, changeSetId, StringComparison.Ordinal);

    /// <summary>
    /// Removes every element whose job record names <paramref name="changeSetId"/> as its owner, one at a
    /// time with <see cref="RemoveOwnedElementAsync"/>. The owner's rollback calls it. A foreign key goes
    /// first, so its backing index is free when its own record comes; then the CHECK and NOT NULL
    /// constraints, the indexes and the columns (<see cref="RemovalOrder"/>). Never throws: a removal that
    /// fails leaves its record for the resume, which finds the owner gone and removes the element.
    ///
    /// <para><b>Only under the DDL lock.</b> A removal names its element by table and name. The lock keeps
    /// every other remover out and keeps another transaction from staging an element of the same name
    /// between the read of the records and the removal. So the owner first asks whether it still holds the
    /// lock (<paramref name="ownerHoldsDdlLock"/>, <see cref="TransactionalDdlLock.ConfirmHeldAsync"/>). An
    /// owner that lost it takes the lock again for the removal when it is free. When another holder has
    /// it, nothing is removed here: that holder removed the elements when it took the lock
    /// (<see cref="SettleAbandonedOwnedJobsAsync"/>), and the resume removes what was staged after that.</para>
    /// </summary>
    internal async Task RemoveOwnedElementsOfAsync(DatabaseDescriptor database, string changeSetId, Func<Task<bool>> ownerHoldsDdlLock)
    {
        TransactionSchemaScope.Suppress();

        // The removal proposes under the lock it checks or takes below, also when the rollback runs in
        // the flow of the statement that staged.
        TransactionSchemaScope.LeaveStagedSteps();

        TransactionalDdlLock? retaken = null;

        try
        {
            if (!await ownerHoldsDdlLock().ConfigureAwait(false))
            {
                retaken = await TransactionalDdlLock.TryAcquireAsync(database, logger).ConfigureAwait(false);

                if (retaken is null)
                {
                    logger?.LogWarning(
                        "Change set {ChangeSetId} of database {Database} ended without the DDL lock, which another holder has; the elements it staged are removed by that holder or by the coordinator's resume",
                        changeSetId, database.Name);
                    return;
                }
            }

            List<PersistedCoordinatorJob> jobs;
            try
            {
                jobs = await catalogs.LoadOwnedCoordinatorJobsAsync(database).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex,
                    "Could not read the job records of change set {ChangeSetId} in database {Database}; the coordinator's resume removes its elements",
                    changeSetId, database.Name);
                return;
            }

            jobs.RemoveAll(job => !string.Equals(job.OwnerChangeSetId, changeSetId, StringComparison.Ordinal));
            jobs.Sort((a, b) => RemovalOrder(a.ElementKind).CompareTo(RemovalOrder(b.ElementKind)));

            foreach (PersistedCoordinatorJob job in jobs)
                await RemoveOwnedElementAsync(database, job).ConfigureAwait(false);
        }
        finally
        {
            if (retaken is not null)
                await retaken.ReleaseAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The order in which the staged elements of one owner leave the schema: an element goes before what it
    /// reads. The type change of a column in an edition block stages a copy of the column and a copy of each index
    /// that reads it. Each removal is a schema change of its own that every node applies while statements run, so
    /// a column that left first would leave an index over a column that no longer exists: its key name cannot be
    /// resolved, and a table with an index over an expression of that column cannot be opened.
    /// </summary>
    private static int RemovalOrder(SchemaElementKind kind) => kind switch
    {
        SchemaElementKind.ForeignKey => 0,
        SchemaElementKind.Check or SchemaElementKind.NotNull => 1,
        SchemaElementKind.Column => 3,
        _ => 2,
    };

    /// <summary>
    /// Removes an element that an owned job staged and its owner never committed, then deletes the job.
    /// Runs at the owner's rollback or abort, on the owner's node (<see cref="RemoveOwnedElementsOfAsync"/>),
    /// and from <see cref="SettleOwnedJobAsync"/> for the resume and for the next holder of the DDL lock. The
    /// caller holds the DDL lock. A record of an owned job exists only while its owner did not commit, so
    /// the element is removed in any state. Each step checks the element first, so a second run is safe.
    /// Never throws: a step that fails leaves the record for the next resume.
    /// <list type="bullet">
    /// <item>A column goes down its staged states, and the sequence it owned is released
    /// (<see cref="RemoveColumnAsync"/>, which deletes the record).</item>
    /// <item>A CHECK constraint is dropped, and a NOT NULL column becomes nullable again.</item>
    /// <item>A foreign key moves to <c>Absent</c>, which also frees its backing index.</item>
    /// <item>An index leaves the schema first, so every node stops writing its entries once it
    /// acknowledged the drop, and then its key space is purged (<see cref="PurgeIndexEntriesAsync"/>). An
    /// index that the compensation of its failed build already dropped is only purged. An index that a
    /// foreign key still uses is left until that constraint is removed.</item>
    /// </list>
    /// The caller must not hold the DDL gate: this method takes it for its proposals.
    /// <para>Returns true when the element is out of the schema, also when its entries or its record could
    /// not be removed yet. False when a step on the schema failed, and for an index that a foreign key still
    /// uses.</para>
    /// </summary>
    internal async Task<bool> RemoveOwnedElementAsync(DatabaseDescriptor database, PersistedCoordinatorJob persisted)
    {
        TransactionSchemaScope.Suppress();

        TableSchema? table = FindTableById(database.Schema, persisted.TableId);

        if (table?.Name is { } tableName)
        {
            SchemaDdlGateHold gate = new(database.DdlGate, heldByCaller: false);
            try
            {
                await gate.AcquireAsync().ConfigureAwait(false);

                // Read again under the gate: another removal can have changed the table meanwhile.
                table = FindTableById(database.Schema, persisted.TableId) ?? table;

                switch (persisted.ElementKind)
                {
                    case SchemaElementKind.Column:
                        SchemaChangeJob removal = new(
                            database.Name, tableName, persisted.TableId, persisted.ElementName,
                            SchemaElementState.Absent, SchemaElementKind.Column, persisted.OwnerChangeSetId);

                        await RemoveColumnAsync(database, removal, persisted.ColumnDefaultSequenceId, term: 0).ConfigureAwait(false);

                        // It never throws, and keeps the record while the column is still there.
                        return FindTableById(database.Schema, persisted.TableId)?.Columns?.Exists(
                            c => string.Equals(c.Name, persisted.ElementName, StringComparison.OrdinalIgnoreCase)) != true;

                    case SchemaElementKind.Check or SchemaElementKind.NotNull:
                        await RemoveRowConstraintAsync(database, new SchemaChangeJob(
                            database.Name, tableName, persisted.TableId, persisted.ElementName,
                            SchemaElementState.Absent, persisted.ElementKind, persisted.OwnerChangeSetId)).ConfigureAwait(false);
                        break;

                    case SchemaElementKind.ForeignKey:
                        if (GetCurrentElementState(database.Schema, tableName, persisted.ElementName, SchemaElementKind.ForeignKey) != SchemaElementState.Absent)
                            await catalogs.ReplicateElementStateAsync(
                                database, tableName, persisted.ElementName, SchemaElementState.Absent, SchemaElementKind.ForeignKey
                            ).ConfigureAwait(false);
                        break;

                    default:
                        TableIndexSchema? index = table.Indexes?.Find(ix =>
                            string.Equals(ix.Name, persisted.ElementName, StringComparison.OrdinalIgnoreCase)
                            || (persisted.IndexId is { } id && string.Equals(ix.Id, id, StringComparison.Ordinal)));

                        if (index is null)
                            break;

                        if (index.OwnerConstraintId is { } constraintId
                            && table.ForeignKeys?.Exists(fk => string.Equals(fk.Id, constraintId, StringComparison.Ordinal)) == true)
                        {
                            if (logger is not null && logger.IsEnabled(LogLevel.Information))
                                logger.LogInformation(
                                    "The owned index {Element} of table {Table} in database {Database} backs a foreign key that is not removed yet; a later removal drops it",
                                    persisted.ElementName, tableName, database.Name);
                            return false;
                        }

                        await catalogs.ReplicateDropIndexAsync(database, tableName, index.Name).ConfigureAwait(false);
                        break;
                }
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex,
                    "Could not remove the owned {Kind} {Element} of table {Table} in database {Database}; a later resume tries again",
                    persisted.ElementKind, persisted.ElementName, tableName, database.Name);
                return false;
            }
            finally
            {
                gate.Release();
            }

            if (persisted.ElementKind == SchemaElementKind.Index && persisted.IndexId is { } indexId && PurgeIndexEntriesAsync is { } purge)
            {
                try
                {
                    if (!await purge(database, table.EffectiveStorageId, indexId).ConfigureAwait(false))
                        return true;
                }
                catch (Exception ex)
                {
                    logger?.LogWarning(ex,
                        "Could not purge the entries of the removed index {Element} of table {Table} in database {Database}; a later resume tries again",
                        persisted.ElementName, tableName, database.Name);
                    return true;
                }
            }
        }

        try
        {
            await catalogs.DeleteOwnedCoordinatorJobAsync(
                database, persisted.TableId, persisted.ElementName, persisted.ElementKind, persisted.OwnerChangeSetId!).ConfigureAwait(false);
            ClearBackoff(database, persisted);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex, "Could not delete the record of the removed owned {Kind} {Element}; a later resume deletes it",
                persisted.ElementKind, persisted.ElementName);
        }

        return true;
    }

    private static TableSchema? FindTableById(Schema schema, string tableId) =>
        schema.Tables.Values.FirstOrDefault(t => string.Equals(t.Id, tableId, StringComparison.Ordinal));

    /// <summary>The element a job changes, for the gate's hold and its log lines.</summary>
    private static string DescribeElement(SchemaChangeJob job) =>
        $"{job.ElementKind.ToString().ToLowerInvariant()} '{job.ElementName}'";

    /// <summary>What the long phase before <c>Public</c> does for an element kind, for log lines.</summary>
    private static string PhaseName(SchemaElementKind kind) => kind switch
    {
        SchemaElementKind.Column => "fill",
        SchemaElementKind.Index => "backfill",
        _ => "validation",
    };

    /// <summary>
    /// Waits until every live node acknowledged the schema version that holds the element in
    /// <c>WriteOnly</c>, before the backfill or the validation pass reads the table.
    ///
    /// <para><b>What the acknowledgement means here.</b> A node reports the version as applied at once,
    /// and reports the commits that were in flight on it, and that wrote the table without the new
    /// element, as a fence on the table until each has a terminal outcome
    /// (<c>DatabaseDescriptor.PublishSchemaApplied</c>). This wait asks for the version and for no
    /// fence that covers the table. Every later commit of such a write is refused by the write-shape
    /// fence. So once every live node answered, each write planned without the element is either
    /// committed, and the read that follows sees it, or it can never commit. Without this wait a commit could land after the backfill read its key range,
    /// and leave a row with no index entry, or an orphan under a validated foreign key.</para>
    ///
    /// <para><b>Full convergence, not the quorum backstop.</b> The post-commit gate of the
    /// <c>WriteOnly</c> step may have returned on a majority. A node outside that majority can still
    /// hold such a commit, so a majority is not enough to read.</para>
    ///
    /// <para><b>A commit with no outcome fails this wait, and only this one.</b> A commit that its
    /// client left without an outcome keeps its fence until the node that holds it learns the outcome.
    /// That node asks again itself about a second after the client's last attempt
    /// (<c>KvTransactionsManager.FollowUpFinalizeAsync</c>), so once every node runs, the fence
    /// usually ends within seconds. A change that must read this table is refused here meanwhile, while
    /// every other schema change of the database goes on. Once the node marked the fence as stalled
    /// the refusal comes at once (<see cref="SchemaAckOutcome.Stalled"/>), so the statement does not
    /// hold the transaction's DDL lock for the whole timeout; before that it comes at the timeout.</para>
    ///
    /// <para><b>The refusal is retryable</b> (<see cref="CamusDBErrorCodes.TransactionMustRetry"/>)
    /// because the statement keeps nothing: each caller that answers a client takes the element back
    /// on this failure (a column, an index, a CHECK or a NOT NULL), and the owner's rollback removes an
    /// element that a transaction staged. Run again, the statement passes once the commit has its
    /// outcome. A foreign key that no transaction owns is the exception
    /// (<see cref="StaysForResumeWhenWritersUnsettled"/>), and its refusal says so.</para>
    ///
    /// <para>On a refusal the element stays in <c>WriteOnly</c>, which is a safe resting state, until
    /// the caller's compensation or a resume of its persisted job.</para>
    /// </summary>
    private static async Task RequireEarlierWritersSettledAsync(DatabaseDescriptor database, SchemaChangeJob job)
    {
        long version = database.Schema.SchemaVersion;

        // The fences that cover this table, of this version and of earlier ones: on a resume the step to
        // WriteOnly is an earlier version than the one the node has now.
        SchemaGateResult gate = await database.Kahuna.WaitForSchemaGateAsync(
            database.Id,
            version,
            database.Kahuna.SchemaAckWaitTimeout,
            enforceFullConvergence: true,
            cancellationToken: CancellationToken.None,
            scope: SchemaAckScope.ForTables([job.TableId])
        ).ConfigureAwait(false);

        if (gate.Passed)
            return;

        string element = DescribeElement(job);
        string nodes = gate.Laggards.Count == 0 ? "none named" : string.Join(", ", gate.Laggards);
        bool staysForResume = StaysForResumeWhenWritersUnsettled(job);
        string code = staysForResume ? CamusDBErrorCodes.InvalidInternalOperation : CamusDBErrorCodes.TransactionMustRetry;

        string next = staysForResume
            ? $". The {element} stays enforced in WriteOnly, and its job validates and publishes it once that commit has an outcome; do not run the statement again"
            : job.OwnerChangeSetId is not null
                ? ". The element is removed with the transaction: roll it back and run it again"
                : ". The element is taken back: run the statement again";

        // The gate did not wait: the commits it needs an outcome of were left by their clients.
        if (gate.Outcome == SchemaAckOutcome.Stalled)
            throw new CamusDBException(
                code,
                $"Table '{job.TableName}' of database '{database.Name}' cannot be read for {element} yet (schema version {version}): " +
                "a commit that wrote it before the element existed was left without an outcome by its client, and the node that " +
                $"holds it asks for the outcome again (nodes that hold such a commit: {nodes})" + next
            );

        throw new CamusDBException(
            code,
            $"Timed out waiting for every live node to settle the transactions that wrote table '{job.TableName}' of database " +
            $"'{database.Name}' before {element} existed (schema version {version}); a node has not applied the change, or a " +
            $"commit that began before it has no outcome yet (nodes: {nodes})" + next
        );
    }

    /// <summary>
    /// Whether a refusal of <see cref="RequireEarlierWritersSettledAsync"/> leaves the element of
    /// <paramref name="job"/> in place for a resume instead of having it removed. True only for a
    /// foreign key that no transaction owns: its statement does not take it back, the constraint stays
    /// enforced in <c>WriteOnly</c>, and the coordinator's resume of the persisted job validates and
    /// publishes it later. A retryable code would send the client to run a statement whose change
    /// still lands. Every other job has its element taken back by the statement, or removed by the
    /// rollback of the transaction that owns it.
    /// </summary>
    private static bool StaysForResumeWhenWritersUnsettled(SchemaChangeJob job) =>
        job.ElementKind == SchemaElementKind.ForeignKey && job.OwnerChangeSetId is null;

    /// <summary>
    /// Waits for the earlier writers, then fills the existing rows of a column that is in
    /// <c>WriteOnly</c>. On any failure, takes the column back (<see cref="TakeBackColumnAsync"/>) and
    /// rethrows.
    ///
    /// <para><b>Why any failure, and not only a violation.</b> A column left in <c>WriteOnly</c> is
    /// invisible to queries, but its name is taken, so the same ADD COLUMN cannot run again, and a
    /// resume would only retry it after a leader change. A NOT NULL column over a row that would hold
    /// NULL fails on every retry. A fill that failed for a transient reason (a timeout, a lost
    /// leadership) can simply run again once the column is gone.</para>
    /// </summary>
    /// <para><b>Not after a leadership change.</b> A fill that failed because this node lost the
    /// schema leadership (its cancellation, a refused step, or any failure that came with a change of
    /// the term) is not taken back: the job is the current leader's, whose resume fills the column or
    /// takes it back itself, and this driver's statement waits for that outcome
    /// (<see cref="RunJobAsync"/>). A take-back that a newer term refuses is reported as the takeover
    /// it is, in place of the fill's own failure.</para>
    /// </summary>
    private async Task SettleAndFillColumnOrTakeBackAsync(
        DatabaseDescriptor database, SchemaChangeJob job, ColumnInfo? columnDefinition, int attempts, long term, SchemaDdlGateHold gate, CancellationToken cancellationToken)
    {
        try
        {
            await RequireEarlierWritersSettledAsync(database, job).ConfigureAwait(false);

            if (BackfillAsync is not null && columnDefinition is not null)
                await BackfillAsync(database, job.TableName, columnDefinition, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // A cancelled fill is a lost leadership too, also when no newer term is visible yet.
            if (JobWasHandedOver(database, term, ex) || (ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
            {
                if (logger?.IsEnabled(LogLevel.Information) == true)
                {
                    string element = DescribeElement(job);
                    Log.LogFillStoppedByLeadershipLoss(logger, element, job.TableName, database.Name, term);
                }
                throw;
            }

            await TakeBackColumnAsync(database, job, columnDefinition, attempts, term, ex, gate).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Removes a column whose existing rows were not filled. Never throws: the caller is already
    /// failing, and its own error is the one to report.
    ///
    /// <para><b>The intent is durable before the removal starts.</b> The job is written again with the
    /// target <c>Absent</c>. A leader that finds the job after a crash, a lost leadership or a failed
    /// job delete then finishes the removal (<see cref="RemoveColumnAsync"/>). With the original target
    /// <c>Public</c> still recorded, that leader would add the column again, which no statement asked
    /// for. When the intent cannot be recorded, nothing is removed: the column stays in a state no query
    /// reads, under a job that still describes it.</para>
    ///
    /// <para>The intent records <paramref name="cause"/>, the error that failed the fill, so that a
    /// driver whose job this node took over can answer its client with that reason. A removal that a
    /// newer term refuses throws <see cref="CoordinatorJobTakenOverException"/>: the job is that
    /// leader's, and the caller reports the takeover rather than the fill's failure.</para>
    /// </summary>
    internal async Task TakeBackColumnAsync(DatabaseDescriptor database, SchemaChangeJob job, ColumnInfo? columnDefinition, int attempts, long term, Exception cause, SchemaDdlGateHold gate)
    {
        SchemaChangeJob removal = job with { TargetState = SchemaElementState.Absent };

        // The removal proposes deltas, so it runs under the gate, which the fill released.
        await gate.AcquireAsync().ConfigureAwait(false);

        try
        {
            PersistedCoordinatorJob intent = BuildPersistedJob(removal, columnDefinition, indexBuildInfo: null, attempts, term);
            intent.FailureCode = (cause as CamusDBException)?.Code ?? CamusDBErrorCodes.InvalidInternalOperation;
            intent.FailureMessage = cause.Message;

            await catalogs.PersistCoordinatorJobAsync(database, intent).ConfigureAwait(false);
        }
        catch (CoordinatorJobTakenOverException ex)
        {
            if (logger?.IsEnabled(LogLevel.Information) == true)
                logger.LogInformation(ex.Message + "; the unfilled column {ElementName} of {TableName} is that leader's to fill or to remove",
                    job.ElementName, job.TableName);
            throw;
        }
        catch (Exception ex)
        {
            logger?.LogError(ex,
                "Could not record the removal of the unfilled column {ElementName} of {TableName}; it stays unreadable " +
                "under its add job for the next schema leader",
                job.ElementName, job.TableName);
            return;
        }

        await RemoveColumnAsync(database, removal, columnDefinition?.DefaultSequenceId, term).ConfigureAwait(false);
    }

    /// <summary>
    /// Drives a column down its staged states (<c>WriteOnly → DeleteOnly → Absent</c>), releases the
    /// sequence an identity column owned, and deletes the job, whose target is already <c>Absent</c>.
    /// Never throws. The job is deleted only when the column is gone; until then it is what lets the
    /// next leader finish the removal. Safe to run again at every step. The caller holds the DDL gate:
    /// every step here proposes a delta. The job delete carries <paramref name="term"/>, the remover's
    /// schema-leader term, and is refused when a newer term owns the record.
    ///
    /// <para>A column with an <c>UP</c> expression of an edition block also has an outcome key, where the writes of
    /// other transactions recorded the failures of the expression (<see cref="Editions.PendingUsingOutcome"/>). The key
    /// is named by the column id, so the id is read before the column leaves the schema, and the key is deleted after.
    /// A write with an older plan can record a failure after the delete; that key names a column id that is never used
    /// again.</para>
    /// </summary>
    private async Task RemoveColumnAsync(DatabaseDescriptor database, SchemaChangeJob job, string? defaultSequenceId, long term)
    {
        string? usingColumnId = FindTableById(database.Schema, job.TableId)?.Columns?.Find(
            column => string.Equals(column.Name, job.ElementName, StringComparison.OrdinalIgnoreCase))
            is { UsingExpression.Direction: ColumnUsingDirection.Up } usingColumn ? usingColumn.Id : null;

        // A published column is never taken down by a removal job. The failed add never published it,
        // so a Public column of that name belongs to a later statement, and the job is stale.
        if (GetCurrentElementState(database.Schema, job.TableName, job.ElementName, SchemaElementKind.Column) == SchemaElementState.Public)
        {
            logger?.LogWarning(
                "Column {ElementName} of {TableName} is published; its stale removal job is deleted and the column stays",
                job.ElementName, job.TableName);

            try { await DeleteRemovalJobAsync(database, job, term).ConfigureAwait(false); }
            catch (Exception ex) { logger?.LogWarning(ex, "Could not delete the stale removal job of column {ElementName} of {TableName}", job.ElementName, job.TableName); }

            return;
        }

        try
        {
            SchemaElementState state = GetCurrentElementState(database.Schema, job.TableName, job.ElementName, SchemaElementKind.Column);

            if (state == SchemaElementState.WriteOnly)
            {
                await catalogs.ReplicateElementStateAsync(
                    database, job.TableName, job.ElementName, SchemaElementState.DeleteOnly, SchemaElementKind.Column
                ).ConfigureAwait(false);

                state = SchemaElementState.DeleteOnly;
            }

            if (state == SchemaElementState.DeleteOnly)
                await catalogs.ReplicateElementStateAsync(
                    database, job.TableName, job.ElementName, SchemaElementState.Absent, SchemaElementKind.Column
                ).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex,
                "Could not remove the unfilled column {ElementName} of {TableName}",
                job.ElementName, job.TableName);
        }

        if (GetCurrentElementState(database.Schema, job.TableName, job.ElementName, SchemaElementKind.Column) != SchemaElementState.Absent)
        {
            logger?.LogError(
                "The unfilled column {ElementName} of {TableName} is still in the schema; its removal job stays for the next schema leader",
                job.ElementName, job.TableName);
            return;
        }

        if (usingColumnId is not null)
            await Editions.PendingUsingOutcome.DeleteAfterRemovalAsync(database, job.TableId, usingColumnId, logger).ConfigureAwait(false);

        if (defaultSequenceId is not null && ReleaseOwnedSequenceAsync is not null)
        {
            try
            {
                await ReleaseOwnedSequenceAsync(database, job.TableId, defaultSequenceId).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // The job stays, so the next leader releases it. A sequence left behind is owned by the
                // table and goes when the table goes.
                logger?.LogWarning(ex,
                    "Could not drop the sequence of the removed column {ElementName} of {TableName}",
                    job.ElementName, job.TableName);
                return;
            }
        }

        try
        {
            await DeleteRemovalJobAsync(database, job, term).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The job targets Absent, so the next leader finds the column gone and only deletes it.
            logger?.LogWarning(ex,
                "Could not delete the removal job of column {ElementName} of {TableName}; the next schema leader deletes it",
                job.ElementName, job.TableName);
        }
    }

    /// <summary>
    /// Deletes the record of a column removal: under the term fence, or, for a column that a transaction
    /// staged, only while the record is still that transaction's.
    /// </summary>
    private Task DeleteRemovalJobAsync(DatabaseDescriptor database, SchemaChangeJob job, long term) =>
        job.OwnerChangeSetId is { } owner
            ? catalogs.DeleteOwnedCoordinatorJobAsync(database, job.TableId, job.ElementName, job.ElementKind, owner)
            : catalogs.DeleteCoordinatorJobAsync(database, job.TableId, job.ElementName, term);

    /// <summary>
    /// Takes back an index whose build failed: removes it from the schema of every node, deletes its job and
    /// purges the entries the backfill wrote. Never throws: the caller is already failing or giving up, and
    /// its own error is the one to report.
    ///
    /// <para><b>The intent is durable before the removal starts</b>, as for a column
    /// (<see cref="TakeBackColumnAsync"/>). The job is written again with the target <c>Absent</c> and the
    /// error in <paramref name="cause"/>. A drop that fails, because a node does not acknowledge, and a crash
    /// in the middle then leave a job that a resume finishes by removing the index. With the target
    /// <c>Public</c> still recorded, the resume would build the index that the statement reported as not
    /// created; with no record, the index would stay <c>WriteOnly</c> for good, where its name is taken and
    /// no query reads it. When the intent cannot be recorded, nothing is removed, and the job that is
    /// recorded still describes the index.</para>
    ///
    /// <para>A record that a newer term owns is that leader's to drive, and nothing is done. The caller holds
    /// the DDL gate, which is released for the purge and held again on return.</para>
    /// </summary>
    internal Task TakeBackIndexAsync(DatabaseDescriptor database, SchemaChangeJob job, IndexBuildInfo indexBuildInfo, long term, Exception cause)
    {
        SchemaChangeJob removal = job with { TargetState = SchemaElementState.Absent };
        PersistedCoordinatorJob intent = BuildPersistedJob(removal, columnDefinition: null, indexBuildInfo, attempts: 0, term);

        return TakeBackIndexAsync(database, removal, intent, indexBuildInfo.IndexId, term, cause, keepPublished: false);
    }

    /// <summary>
    /// <see cref="TakeBackIndexAsync(DatabaseDescriptor, SchemaChangeJob, IndexBuildInfo, long, Exception)"/>
    /// with the removal job and the record to write for it.
    /// </summary>
    private async Task TakeBackIndexAsync(DatabaseDescriptor database, SchemaChangeJob removal, PersistedCoordinatorJob intent, string indexId, long term, Exception cause, bool keepPublished)
    {
        intent.FailureCode = (cause as CamusDBException)?.Code ?? CamusDBErrorCodes.InvalidInternalOperation;
        intent.FailureMessage = cause.Message;

        try
        {
            // The key names a table and an element name only. When it holds the drop of another index of
            // that name, the drop's purge depends on that job, and this take-back leaves both alone.
            if (await catalogs.TryLoadCoordinatorJobAsync(database, removal.TableId, removal.ElementName).ConfigureAwait(false) is { IndexDrop: true } drop
                && !string.Equals(drop.IndexId, indexId, StringComparison.Ordinal))
            {
                logger?.LogWarning(
                    "The failed index {ElementName} of {TableName} is not taken back: its job key holds the drop of an earlier index of that name",
                    removal.ElementName, removal.TableName);
                return;
            }

            await catalogs.PersistCoordinatorJobAsync(database, intent).ConfigureAwait(false);
        }
        catch (CoordinatorJobTakenOverException ex)
        {
            if (logger?.IsEnabled(LogLevel.Information) == true)
                logger.LogInformation(ex.Message + "; the failed index {ElementName} of {TableName} is that leader's to build or to remove",
                    removal.ElementName, removal.TableName);
            return;
        }
        catch (Exception ex)
        {
            logger?.LogError(ex,
                "Could not record the removal of the failed index {ElementName} of {TableName}; it stays unreadable under its add job for the next resume",
                removal.ElementName, removal.TableName);
            return;
        }

        await RemoveIndexAsync(database, removal, indexId, term, keepPublished).ConfigureAwait(false);
    }

    /// <summary>
    /// Removes the index <paramref name="indexId"/> of a failed build from the schema, deletes the removal
    /// job, and purges the key space of the index. Never throws. The job is deleted only when the index is
    /// gone; until then it is what lets a resume finish the removal. Safe to run again at every step.
    ///
    /// <para>The index is found by id, so a later index of the same name is never removed: the job is stale
    /// then, and is deleted. With <paramref name="keepPublished"/> the index itself is kept when it is
    /// <c>Public</c>, and its job is deleted: a resume runs long after the statement, and a client can have
    /// found the index readable meanwhile. The statement's own removal, right after its failure, passes
    /// false. The purge comes last, with the DDL gate released: the key space of a failed
    /// build can be large, and nothing reads or writes it any more, because the index id is never used
    /// again. A crash before it leaves unreachable entries, which go with the table.</para>
    ///
    /// <para>The caller holds the DDL gate, and holds it again on return.</para>
    /// </summary>
    private async Task RemoveIndexAsync(DatabaseDescriptor database, SchemaChangeJob job, string indexId, long term, bool keepPublished)
    {
        if (keepPublished && FindIndexById(database.Schema, job.TableId, indexId).Index is { State: SchemaElementState.Public })
        {
            logger?.LogWarning(
                "Index {ElementName} of {TableName} is published; its stale job is deleted and the index stays",
                job.ElementName, job.TableName);

            try { await catalogs.DeleteCoordinatorJobAsync(database, job.TableId, job.ElementName, term).ConfigureAwait(false); }
            catch (Exception ex) { logger?.LogWarning(ex, "Could not delete the stale job of index {ElementName} of {TableName}", job.ElementName, job.TableName); }

            return;
        }

        try
        {
            // A change set that is publishing refuses the drop for a moment; the drop waits for it, and looks
            // the index up by id again on every attempt.
            if (FindIndexById(database.Schema, job.TableId, indexId).Index is not null)
                await ProposeStepAsync(database, new SchemaDdlGateHold(database.DdlGate, heldByCaller: true), () =>
                    FindIndexById(database.Schema, job.TableId, indexId) is ({ Name: { } tableName }, { } index)
                        ? catalogs.ReplicateDropIndexAsync(database, tableName, index.Name)
                        : Task.CompletedTask).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex, "Could not remove the failed index {ElementName} of {TableName}", job.ElementName, job.TableName);
        }

        (TableSchema? table, TableIndexSchema? remaining) = FindIndexById(database.Schema, job.TableId, indexId);

        if (remaining is not null)
        {
            logger?.LogError(
                "The failed index {ElementName} of {TableName} is still in the schema as {State}; its removal job stays for the next resume",
                job.ElementName, job.TableName, remaining.State);
            return;
        }

        try
        {
            await catalogs.DeleteCoordinatorJobAsync(database, job.TableId, job.ElementName, term).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // The job targets Absent, so the next resume finds the index gone, deletes the job and purges.
            logger?.LogWarning(ex,
                "Could not delete the removal job of index {ElementName} of {TableName}; the next resume deletes it",
                job.ElementName, job.TableName);
            return;
        }

        // A dropped table's purge removes the key space of every index it ever had.
        if (table is null || PurgeIndexEntriesAsync is not { } purge)
            return;

        SchemaDdlGateHold gate = new(database.DdlGate, heldByCaller: true);
        gate.Release();
        try
        {
            if (!await purge(database, table.EffectiveStorageId, indexId).ConfigureAwait(false))
                logger?.LogWarning(
                    "The entries of the failed index {ElementName} of {TableName} could not be purged completely; they are unreachable but remain in storage",
                    job.ElementName, job.TableName);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex,
                "Failed to purge the entries of the failed index {ElementName} of {TableName}; they are unreachable but remain in storage",
                job.ElementName, job.TableName);
        }
        finally
        {
            await gate.RestoreAsync().ConfigureAwait(false);
        }
    }

    /// <summary>The live table <paramref name="tableId"/> and its index <paramref name="indexId"/>, each null when it is gone.</summary>
    private static (TableSchema? Table, TableIndexSchema? Index) FindIndexById(Schema schema, string tableId, string indexId)
    {
        TableSchema? table = FindTableById(schema, tableId);
        return (table, table?.Indexes?.Find(ix => string.Equals(ix.KvId, indexId, StringComparison.Ordinal)));
    }

    /// <summary>
    /// Drops the index <paramref name="indexId"/> of a <c>DROP INDEX</c> outside a transaction: it goes
    /// down <c>Public → WriteOnly → DeleteOnly → Absent</c>, one replicated <c>SetElementState</c> delta
    /// at a time, and then a <see cref="DeferredPurgeRecord"/> replaces the job and the purge of its entries
    /// starts in the background (<see cref="SchedulePurge"/>). Returns when the index is gone from the
    /// schema; the time and the memory do not depend on the number of entries.
    ///
    /// <para><b>The ladder.</b> Two adjacent states can be in use on two nodes at once, and each pair is
    /// safe. A node at <c>Public</c> reads the index while a node at <c>WriteOnly</c> still writes every
    /// entry, so the index stays complete for that reader. At <c>DeleteOnly</c> no node reads it and no
    /// write adds an entry. The step to <c>Absent</c> is proposed only after every live node applied
    /// <c>DeleteOnly</c> and settled the commits planned before it (the pre-proposal gate, with the
    /// write-shape fence of the <c>DeleteOnly</c> step), so no entry can land in the key space once the
    /// index is gone, and the purge that follows leaves nothing behind.</para>
    ///
    /// <para><b>No local edit of the schema.</b> The index leaves the schema of each node only when that
    /// node applies the deltas, this one included. A failure at any point leaves the schema of this node as
    /// it is persisted.</para>
    ///
    /// <para><b>A failure is finished by a resume.</b> The job (<see cref="PersistedCoordinatorJob.IndexDrop"/>)
    /// is written before the first delta. A failed step leaves it, and the next resume drives the index the
    /// rest of the way down (<see cref="ResumeIndexDropAsync"/>): once the index is <c>WriteOnly</c>, no
    /// query reads it, and the only way forward is down. The one exception is a foreign key that claimed the
    /// index while it was still <c>Public</c>, before the first step: the drop is then given up
    /// (<see cref="StartIndexDropAsync"/>). A job that the next schema leader took over is answered from its
    /// outcome, by index id (<see cref="AnswerFromHandedOverIndexDropAsync"/>).</para>
    ///
    /// <para><b>Returns once every live node applied the removal.</b> The last step is followed by a wait with
    /// no quorum backstop, and only then does the purge record replace the job.</para>
    ///
    /// <para>The gate and the table: as in <see cref="RunJobAsync"/>, with <paramref name="gateHeldByCaller"/>.
    /// The table is held for the whole drop, and the gate is taken for each step and released between two
    /// steps, so DDL on other tables does not wait for the drop. <paramref name="tableHeldByCaller"/> is true
    /// when the caller is a job that holds the table already, such as a foreign key whose validation failed
    /// and whose own index goes with it; that caller's gate stays held throughout.</para>
    /// </summary>
    public async Task RunIndexDropAsync(
        DatabaseDescriptor database,
        SchemaChangeJob job,
        string indexId,
        string storageId,
        bool gateHeldByCaller = false,
        bool tableHeldByCaller = false)
    {
        SchemaDdlGateHold gate = new(database.DdlGate, gateHeldByCaller);
        long term = ReadLeaderTerm(database);
        LeaderTerm = term;
        StepsProposed = 0;

        try
        {
            await gate.AcquireAsync().ConfigureAwait(false);

            if (await catalogs.TryLoadCoordinatorJobAsync(database, job.TableId, job.ElementName).ConfigureAwait(false) is { } existing
                && !(existing.IndexDrop && string.Equals(existing.IndexId, indexId, StringComparison.Ordinal)))
                await RequireReplaceableByIndexDropAsync(database, existing, job, term).ConfigureAwait(false);

            PersistedCoordinatorJob record = BuildPersistedJob(job, columnDefinition: null, indexBuildInfo: null, attempts: 0, term);
            record.IndexId = indexId;
            record.IndexDrop = true;
            record.IndexStorageId = storageId;

            await catalogs.PersistCoordinatorJobAsync(database, record).ConfigureAwait(false);

            if (TestInterceptAfterIndexDropRecorded is { } recorded)
                await recorded().ConfigureAwait(false);

            await DriveIndexDropAsync(database, job, indexId, storageId, term, gate, tableHeldByCaller).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            if (!JobWasHandedOver(database, term, ex))
                throw;

            await AnswerFromHandedOverIndexDropAsync(database, job, indexId, term, ex, gate).ConfigureAwait(false);
        }
        finally
        {
            await gate.RestoreAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// <see cref="AnswerFromHandedOverJobAsync"/> for a <c>DROP INDEX</c>, followed by index id rather than by
    /// name. The successor finishes the drop and can be followed at once by a <c>CREATE INDEX</c> of the same
    /// name, whose job takes the same key and whose index takes the same name. So the wait ends when the key no
    /// longer holds the drop of this index, and the outcome is whether the index with this id is gone. The
    /// gate is released while this waits, and held again on return.
    /// </summary>
    private async Task AnswerFromHandedOverIndexDropAsync(DatabaseDescriptor database, SchemaChangeJob job, string indexId, long term, Exception failure, SchemaDdlGateHold gate)
    {
        if (logger?.IsEnabled(LogLevel.Information) == true)
        {
            string element = DescribeElement(job);
            Log.LogSchemaChangeHandedOver(logger, element, job.TableName, database.Name, term, failure.Message);
        }

        gate.Release();

        try
        {
            DateTime deadline = DateTime.UtcNow.Add(HandoverOutcomeWait);

            while (true)
            {
                PersistedCoordinatorJob? record = await catalogs.TryLoadCoordinatorJobAsync(database, job.TableId, job.ElementName).ConfigureAwait(false);

                if (record is not { IndexDrop: true } || !string.Equals(record.IndexId, indexId, StringComparison.Ordinal))
                    break;

                if (await ThisNodeShouldDriveAsync(database, job, record).ConfigureAwait(false))
                    await ResumeJobsAsync(database, CoordinatorResumeTrigger.HandoverWait).ConfigureAwait(false);

                if (DateTime.UtcNow >= deadline)
                    throw new SchemaChangeHandedOverException(
                        CamusDBErrorCodes.InvalidInternalOperation,
                        $"The drop of {DescribeElement(job)} of table '{job.TableName}' was handed over to the schema leader that followed " +
                        $"this node and is still in progress after {HandoverOutcomeWait.TotalSeconds:0} s; it completes in the background");

                await Task.Delay(HandoverOutcomePoll).ConfigureAwait(false);
            }

            // The record is gone, or names something else: the drop of this index ended. The local schema can
            // trail the last delta by an acknowledgement.
            DateTime settledBy = DateTime.UtcNow.Add(database.Kahuna.SchemaAckWaitTimeout);
            while (FindIndexById(database.Schema, job.TableId, indexId).Index is { } remaining)
            {
                if (DateTime.UtcNow >= settledBy)
                    throw new SchemaChangeHandedOverException(
                        CamusDBErrorCodes.InvalidInternalOperation,
                        $"The drop of {DescribeElement(job)} of table '{job.TableName}' was handed over to the schema leader that followed " +
                        $"this node, and the index is still {remaining.State} here; see that node's log");

                await Task.Delay(HandoverOutcomePoll).ConfigureAwait(false);
            }

            if (logger?.IsEnabled(LogLevel.Information) == true)
            {
                string element = DescribeElement(job);
                Log.LogSchemaChangeCompletedBySuccessor(logger, element, job.TableName, database.Name);
            }
        }
        finally
        {
            await gate.AcquireAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Refuses a drop that would replace a job it must not replace, and settles the job of an earlier drop
    /// of another index with the same name. A job of the same index (a failed or stopped build of it) is
    /// replaced: the drop removes that index anyway. The caller holds the DDL gate.
    /// </summary>
    private async Task RequireReplaceableByIndexDropAsync(DatabaseDescriptor database, PersistedCoordinatorJob existing, SchemaChangeJob job, long term)
    {
        if (existing.OwnerChangeSetId is not null)
            throw new CamusDBException(
                CamusDBErrorCodes.ConcurrentSchemaChange,
                $"Index '{job.ElementName}' of table '{job.TableName}' is staged by a transaction that has not ended; it cannot be dropped until that transaction commits or rolls back");

        if (existing.ElementKind != SchemaElementKind.Index)
            throw new CamusDBException(
                CamusDBErrorCodes.ConcurrentSchemaChange,
                $"Cannot drop index '{job.ElementName}' of table '{job.TableName}': a change to the {existing.ElementKind.ToString().ToLowerInvariant()} '{existing.ElementName}' is still in progress. Retry when it finishes");

        if (existing.IndexDrop)
            await SettleEarlierIndexDropAsync(database, existing, term).ConfigureAwait(false);
    }

    /// <summary>
    /// Finishes the job of a <c>DROP INDEX</c> of an earlier index, which a crash or a lost leadership left
    /// under a key that a new statement now needs. When that index is gone from the schema, its purge record
    /// replaces the job (<see cref="FinishIndexDropAsync"/>). When it is still there, the drop is still to be
    /// driven, by the next resume, and the new statement is refused with
    /// <see cref="CamusDBErrorCodes.ConcurrentSchemaChange"/>. The caller holds the DDL gate.
    /// </summary>
    private async Task SettleEarlierIndexDropAsync(DatabaseDescriptor database, PersistedCoordinatorJob earlier, long term)
    {
        if (earlier.IndexId is not { } indexId)
            return;

        (TableSchema? table, TableIndexSchema? index) = FindIndexById(database.Schema, earlier.TableId, indexId);

        if (index is not null)
            throw new CamusDBException(
                CamusDBErrorCodes.ConcurrentSchemaChange,
                $"A DROP INDEX of index '{index.Name}' of table '{table?.Name ?? earlier.TableName}' is still in progress; run the statement again when it finished");

        string storageId = earlier.IndexStorageId ?? table?.EffectiveStorageId ?? earlier.TableId;

        await FinishIndexDropAsync(database, earlier.TableId, earlier.ElementName, indexId, storageId, term).ConfigureAwait(false);
    }

    /// <summary>
    /// The steps of a drop (<see cref="RunIndexDropAsync"/>), from whatever state the index is in now, then
    /// <see cref="FinishIndexDropAsync"/>. The index is found by id at every step, so a rename before the
    /// first step does not hide it, and a later index of the same name is never touched. Each step reads the
    /// index and proposes its delta under the gate, and the gate is released between steps unless
    /// <paramref name="tableHeldByCaller"/>; the table is held for the whole drop unless the caller holds it.
    /// A step that the schema log refuses while a committing transaction's change set is pending waits for
    /// that change set, as a step of a staged add does (<see cref="ProposeStepAsync"/>), and is taken again.
    /// It returns with the gate held; after a failure the gate can be in either state, and the caller
    /// restores it. Safe to run again at every point.
    /// </summary>
    private async Task DriveIndexDropAsync(
        DatabaseDescriptor database,
        SchemaChangeJob job,
        string indexId,
        string storageId,
        long term,
        SchemaDdlGateHold gate,
        bool tableHeldByCaller)
    {
        await gate.AcquireAsync().ConfigureAwait(false);

        using SchemaDdlGate.StagedTableHold? tableHold = tableHeldByCaller
            ? null
            : database.DdlGate.HoldTable(job.TableId, job.TableName, DescribeElement(job));

        long pendingDeadline = PendingChangeSetDeadline(database);

        while (true)
        {
            await gate.AcquireAsync().ConfigureAwait(false);

            (TableSchema? table, TableIndexSchema? index) = FindIndexById(database.Schema, job.TableId, indexId);

            // A dropped table took every index key space with it, and its drop deleted this job.
            if (table?.Name is not { } tableName)
                return;

            if (index is null)
                break;

            long version = database.Schema.SchemaVersion;

            try
            {
                if (index.State == SchemaElementState.Absent)
                {
                    // An entry kept in the list with no state to step down from: a plain drop removes it.
                    await catalogs.ReplicateDropIndexAsync(database, tableName, index.Name).ConfigureAwait(false);
                }
                else if (index.State == SchemaElementState.Public)
                {
                    await StartIndexDropAsync(database, job, table, index, term).ConfigureAwait(false);
                    StepsProposed++;
                }
                else
                {
                    SchemaElementState next = NextDropState(index.State);

                    await catalogs.ReplicateElementStateAsync(database, tableName, index.Name, next, SchemaElementKind.Index).ConfigureAwait(false);

                    StepsProposed++;
                }
            }
            catch (CamusDBException ex) when (IsRefusedForPendingChangeSet(database, ex, version, pendingDeadline))
            {
                // The schema log refused the step because a committing transaction's change set is not
                // published yet, as in ProposeStepAsync. The job is recorded, so a resume would finish the drop
                // that a refusal here reported as not done: wait for the publish, and step again from the state
                // the index is in then, found by id, as a rename in the change set leaves it.
                await WaitForPendingChangeSetAsync(database, gate, pendingDeadline).ConfigureAwait(false);
                continue;
            }

            pendingDeadline = PendingChangeSetDeadline(database);

            // Between two proposals the drop needs only its table: DDL on the other tables of the database
            // runs meanwhile, and DDL on this table waits for the hold. A caller that holds the table holds
            // the gate for its own job, and keeps it.
            if (!tableHeldByCaller)
                gate.Release();

            if (OnStepCompleted is not null && index.State != SchemaElementState.Absent)
                await OnStepCompleted(NextDropState(index.State), database.Schema.SchemaVersion).ConfigureAwait(false);
        }

        // The statement reports the index gone, and the purge removes its entries, only once every live
        // node applied the removal. The gate of each step settles the previous one on every node, but the
        // last step is settled by a majority only.
        if (!tableHeldByCaller)
            gate.Release();

        await RequireEveryLiveNodeAppliedAsync(database, job).ConfigureAwait(false);

        await gate.AcquireAsync().ConfigureAwait(false);

        await FinishIndexDropAsync(database, job.TableId, job.ElementName, indexId, storageId, term).ConfigureAwait(false);
    }

    /// <summary>
    /// The first step of a drop, <c>Public → WriteOnly</c>. A foreign key can have claimed the index since the
    /// statement checked, when an earlier attempt stopped before this step: the rule is checked again here,
    /// under the gate, and the delta applier checks it once more in log order. When a constraint uses the
    /// index, the drop is given up: the index stays <c>Public</c>, the job is deleted, and the refusal is
    /// thrown. This is the one point where a drop stops without finishing: no node has stopped reading the
    /// index yet. The caller holds the gate.
    /// </summary>
    private async Task StartIndexDropAsync(DatabaseDescriptor database, SchemaChangeJob job, TableSchema table, TableIndexSchema index, long term)
    {
        try
        {
            Apply.ForeignKeyDependencyRules.RequireIndexNotInForeignKey(database.Schema, table, index.Name);

            await catalogs.ReplicateElementStateAsync(database, table.Name!, index.Name, SchemaElementState.WriteOnly, SchemaElementKind.Index).ConfigureAwait(false);
        }
        catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.DependentObjectsExist)
        {
            logger?.LogWarning(
                "The drop of index {IndexName} of table {TableName} in database {Database} is given up: {Reason}",
                index.Name, table.Name, database.Name, ex.Message);

            try
            {
                await catalogs.DeleteCoordinatorJobAsync(database, job.TableId, job.ElementName, term).ConfigureAwait(false);
            }
            catch (Exception deleteFailure)
            {
                logger?.LogWarning(deleteFailure,
                    "Could not delete the job of the given-up drop of index {IndexName} of table {TableName}; the next resume gives it up again",
                    index.Name, table.Name);
            }

            throw;
        }
    }

    /// <summary>
    /// Waits until every live node acknowledged the schema version this node has now, with no quorum
    /// backstop, and throws when they do not within the acknowledgement timeout. A drop calls it after its
    /// last step. A timeout leaves the job, and the next resume waits again.
    /// </summary>
    private static async Task RequireEveryLiveNodeAppliedAsync(DatabaseDescriptor database, SchemaChangeJob job)
    {
        long version = database.Schema.SchemaVersion;

        bool settled = await database.Kahuna.WaitForSchemaAcksAsync(
            database.Id,
            version,
            database.Kahuna.SchemaAckWaitTimeout,
            liveNodeLease: null,
            enforceFullConvergence: true,
            cancellationToken: CancellationToken.None,
            scope: SchemaAckScope.Applied
        ).ConfigureAwait(false);

        if (!settled)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Timed out waiting for every live node to apply the removal of {DescribeElement(job)} of table '{job.TableName}' " +
                $"in database '{database.Name}' (schema version {version}); no node reads the index, and the drop finishes in the background");
    }

    /// <summary>The state a drop takes an index to from <paramref name="state"/>: one step down the ladder.</summary>
    private static SchemaElementState NextDropState(SchemaElementState state) => state switch
    {
        SchemaElementState.Public => SchemaElementState.WriteOnly,
        SchemaElementState.WriteOnly => SchemaElementState.DeleteOnly,
        _ => SchemaElementState.Absent,
    };

    /// <summary>
    /// Replaces the job of a dropped index with the record that purges its key space, in one KV transaction
    /// (<see cref="CatalogsManager.CompleteIndexDropAsync"/>), and starts the purge. Call it only when the
    /// index is gone from this node's schema: every live node applied <c>DeleteOnly</c> before the step to
    /// <c>Absent</c> was proposed, so no write can add an entry any more. The record is due from this
    /// node's schema version on. A record that a newer term owns throws
    /// <see cref="CoordinatorJobTakenOverException"/>.
    /// </summary>
    private async Task FinishIndexDropAsync(DatabaseDescriptor database, string tableId, string elementName, string indexId, string storageId, long term)
    {
        DeferredPurgeRecord purge = DeferredPurgeRecord.ForDroppedIndex(tableId, storageId, indexId, database.SharedSchema.SchemaVersion);

        if (TestInterceptBeforeIndexDropRecord is { } beforeRecord)
            await beforeRecord().ConfigureAwait(false);

        await catalogs.CompleteIndexDropAsync(database, tableId, elementName, purge, term).ConfigureAwait(false);

        if (SchedulePurge is { } schedule)
            schedule(database, purge);
        else
            database.MarkDeferredPurgesDue();
    }

    /// <summary>
    /// Finishes the job of a <c>DROP INDEX</c> that a previous leader, or a failed statement, left: drives
    /// the index the rest of the way down and replaces the job with its purge record
    /// (<see cref="DriveIndexDropAsync"/>). The attempt is recorded first, as for every resumed job. A drop
    /// is never abandoned: an index left between states would keep its name taken, and only the drop can
    /// end that, so a failure waits for its backoff and runs again. A failure is logged, not thrown.
    /// </summary>
    private async Task ResumeIndexDropAsync(DatabaseDescriptor database, PersistedCoordinatorJob persisted, SchemaChangeJob job, string indexId, TableSchema liveTable, long term)
    {
        SchemaDdlGateHold gate = new(database.DdlGate, heldByCaller: false);

        try
        {
            await gate.AcquireAsync().ConfigureAwait(false);

            if (!await IsStillToDriveAsync(database, persisted, job.TableName).ConfigureAwait(false))
                return;

            persisted.Attempts++;
            persisted.LeaderTerm = term;
            await catalogs.PersistCoordinatorJobAsync(database, persisted).ConfigureAwait(false);

            if (logger is not null)
                Log.LogResumingCoordinatorJob(logger, job.TableName, persisted.ElementName, persisted.TargetState, database.Name, persisted.Attempts);

            await DriveIndexDropAsync(
                database, job, indexId, persisted.IndexStorageId ?? liveTable.EffectiveStorageId, term, gate, tableHeldByCaller: false).ConfigureAwait(false);

            ClearBackoff(database, persisted);
        }
        catch (CoordinatorJobTakenOverException ex)
        {
            logger?.LogInformation(ex.Message + "; this resume leaves the drop to that leader");
            ClearBackoff(database, persisted);
        }
        catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.DependentObjectsExist)
        {
            // A foreign key claimed the index before the drop's first step; StartIndexDropAsync gave the
            // drop up and deleted its job.
            ClearBackoff(database, persisted);
        }
        catch (Exception ex)
        {
            logger?.LogError(ex,
                "Coordinator resume failed to drop index {ElementName} of {TableName} on database {DbName}; a later resume tries again",
                persisted.ElementName, job.TableName, database.Name);
            RecordFailedAttempt(database, persisted, job.TableName);
        }
        finally
        {
            gate.Release();
        }
    }

    /// <summary>
    /// Runs the foreign-key validation pass. On a violation, removes the constraint on every node and
    /// deletes the job before rethrowing: a constraint that failed validation must neither stay
    /// half-rolled-out nor be retried by a resume, which would fail the same way.
    /// </summary>
    private async Task ValidateForeignKeyOrRemoveAsync(DatabaseDescriptor database, SchemaChangeJob job, SchemaDdlGateHold gate)
    {
        if (ForeignKeyValidationAsync is null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Foreign key '{job.ElementName}' on table '{job.TableName}' cannot be published: no validation pass is wired");

        try
        {
            await ForeignKeyValidationAsync(database, job.TableName, job.ElementName).ConfigureAwait(false);
        }
        catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.ForeignKeyViolation)
        {
            // The removal proposes a delta and drops an index, so it runs under the gate, which the
            // validation pass released.
            await gate.AcquireAsync().ConfigureAwait(false);

            // Read before the removal: the same delta clears the index's owner, and afterwards nothing
            // tells the index the engine built apart from one the user made.
            string? ownedIndexName = FindOwnedIndexName(database.Schema, job.TableName, job.ElementName);

            await ProposeStepAsync(database, gate, () => catalogs.ReplicateElementStateAsync(
                database, job.TableName, job.ElementName, SchemaElementState.Absent, SchemaElementKind.ForeignKey
            )).ConfigureAwait(false);

            if (ownedIndexName is not null)
                await DropReleasedIndexAsync(database, job.TableName, ownedIndexName).ConfigureAwait(false);

            await catalogs.DeleteCoordinatorJobAsync(database, job.TableId, job.ElementName).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Validates the existing rows against a CHECK or a NOT NULL constraint that is already enforced on
    /// every node, then deletes the job that <paramref name="job"/> names. The proposer of
    /// <c>ADD CONSTRAINT ... CHECK</c> and <c>SET NOT NULL</c> calls it after the replication, and a new
    /// leader calls it for a job it finds.
    ///
    /// <para><b>The order is the point.</b> It first waits until every live node settled the commits
    /// that wrote the table before the constraint existed (<see cref="RequireEarlierWritersSettledAsync"/>),
    /// so the read that follows sees each such row, and each later write was checked by its own
    /// statement. A read before the enforcement can miss a write that commits between the two.</para>
    ///
    /// <para><b>Any failure takes the constraint back</b>, not only a violation. The wait or the read can
    /// also fail on a timeout or a lost leadership, and the statement then reports an error. A constraint
    /// left in place would be enforced and shown as valid over rows nobody proved, and the same statement
    /// could not run again, because its name would be taken. So the constraint is removed on every node
    /// and the job is deleted (<see cref="TakeBackRowConstraintAsync"/>). Only when the removal itself
    /// fails does the job stay, for the next leader. The original error is rethrown either way.</para>
    ///
    /// <para>After a read that passed, a failure to delete the job is logged, not thrown: the constraint
    /// is proven, and a job left behind only makes the next leader read the rows again.</para>
    ///
    /// <para>The table is held for the whole call and the DDL gate is released while the rows are read,
    /// exactly as <see cref="RunJobAsync"/> does for a backfill; <paramref name="gateHeldByCaller"/>
    /// has the same meaning as there.</para>
    /// </summary>
    public async Task ValidateRowConstraintAsync(DatabaseDescriptor database, SchemaChangeJob job, bool gateHeldByCaller = false)
    {
        SchemaDdlGateHold gate = new(database.DdlGate, gateHeldByCaller);
        SchemaDdlGate.StagedTableHold? tableHold = null;

        try
        {
            await gate.AcquireAsync().ConfigureAwait(false);
            tableHold = database.DdlGate.HoldTable(job.TableId, job.TableName, DescribeElement(job));

            try
            {
                if (RowConstraintValidationAsync is null)
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInternalOperation,
                        $"Constraint '{job.ElementName}' on table '{job.TableName}' cannot be validated: no row validation pass is wired");

                // The read proposes nothing and visits every row; see RunJobAsync.
                gate.Release();

                if (logger?.IsEnabled(LogLevel.Debug) == true)
                {
                    string element = DescribeElement(job);
                    string phase = PhaseName(job.ElementKind);
                    Log.LogStagedChangeReleasesDdlGate(logger, element, job.TableName, phase, database.Name);
                }

                await RequireEarlierWritersSettledAsync(database, job).ConfigureAwait(false);

                await RowConstraintValidationAsync(database, job.TableName, job.ElementKind, job.ElementName).ConfigureAwait(false);
            }
            catch
            {
                await gate.AcquireAsync().ConfigureAwait(false);
                await TakeBackRowConstraintAsync(database, job).ConfigureAwait(false);
                throw;
            }

            await gate.AcquireAsync().ConfigureAwait(false);

            // An owned job keeps its record: the owner's commit deletes it, and its rollback removes the
            // constraint.
            if (job.OwnerChangeSetId is not null)
                return;

            try
            {
                await catalogs.DeleteCoordinatorJobAsync(database, job.TableId, job.ElementName).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger?.LogWarning(ex,
                    "Constraint {ElementName} on {TableName} was validated, but its job could not be deleted; the next leader validates it again",
                    job.ElementName, job.TableName);
            }
        }
        finally
        {
            tableHold?.Dispose();
            await gate.RestoreAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Removes a CHECK or NOT NULL constraint whose rows were not proven, then deletes its job. A
    /// constraint that is already gone needs no removal. Never throws: every caller is already
    /// failing or giving up, and its own error is the one to report.
    ///
    /// <para><b>The job is deleted only when the constraint is gone.</b> If the removal fails (for
    /// example, the node lost the schema leadership), the constraint is still enforced and still
    /// unproven, and the job is what makes the next leader finish it. A replication that committed
    /// but failed on its acknowledgements still counts as gone, because the local schema shows the
    /// removal.</para>
    ///
    /// <para>The caller holds the DDL gate: the removal proposes a delta.</para>
    /// </summary>
    internal async Task TakeBackRowConstraintAsync(DatabaseDescriptor database, SchemaChangeJob job)
    {
        try
        {
            await RemoveRowConstraintAsync(database, job).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex,
                "Could not remove the unproven {ElementKind} constraint {ElementName} on {TableName}",
                job.ElementKind, job.ElementName, job.TableName);
        }

        if (database.Schema.Tables.TryGetValue(job.TableName, out TableSchema? table)
            && RowConstraintExists(table, job.ElementKind, job.ElementName))
        {
            logger?.LogError(
                "The unproven {ElementKind} constraint {ElementName} on {TableName} is still enforced; its job stays for the next schema leader",
                job.ElementKind, job.ElementName, job.TableName);
            return;
        }

        try
        {
            await catalogs.DeleteCoordinatorJobAsync(database, job.TableId, job.ElementName).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex,
                "Could not delete the job of constraint {ElementName} on {TableName}; the next leader finds no constraint and deletes it",
                job.ElementName, job.TableName);
        }
    }

    /// <summary>
    /// Takes back a CHECK or NOT NULL constraint that failed validation. A constraint that is already
    /// gone needs nothing. A NOT NULL job exists only for a column that was nullable before, so the
    /// column becomes nullable again, with no constraint name.
    /// </summary>
    private async Task RemoveRowConstraintAsync(DatabaseDescriptor database, SchemaChangeJob job)
    {
        if (!database.Schema.Tables.TryGetValue(job.TableName, out TableSchema? table))
            return;

        if (job.ElementKind == SchemaElementKind.Check)
        {
            if (table.CheckConstraints?.Exists(c => string.Equals(c.Name, job.ElementName, StringComparison.OrdinalIgnoreCase)) == true)
                await catalogs.ReplicateDropCheckConstraintAsync(database, job.TableName, job.ElementName).ConfigureAwait(false);

            return;
        }

        TableColumnSchema? column = table.Columns?.Find(
            c => c.NotNull && string.Equals(c.NotNullConstraintName, job.ElementName, StringComparison.OrdinalIgnoreCase));

        if (column is not null)
            await catalogs.ReplicateSetColumnNotNullAsync(database, job.TableName, column.Name, notNull: false, constraintName: null).ConfigureAwait(false);
    }

    /// <summary>
    /// True when <paramref name="table"/> still holds the CHECK or NOT NULL constraint that a job of
    /// <paramref name="kind"/> names. A resumed job whose constraint is gone has nothing to validate.
    /// </summary>
    private static bool RowConstraintExists(TableSchema table, SchemaElementKind kind, string constraintName) =>
        kind == SchemaElementKind.Check
            ? table.CheckConstraints?.Exists(c => string.Equals(c.Name, constraintName, StringComparison.OrdinalIgnoreCase)) == true
            : table.Columns?.Exists(c => c.NotNull && string.Equals(c.NotNullConstraintName, constraintName, StringComparison.OrdinalIgnoreCase)) == true;

    /// <summary>
    /// The name of the index that the foreign key <paramref name="constraintName"/> of
    /// <paramref name="tableName"/> owns, or null when the constraint reuses an index the user made.
    /// </summary>
    internal static string? FindOwnedIndexName(Schema schema, string tableName, string constraintName)
    {
        if (!schema.Tables.TryGetValue(tableName, out TableSchema? table))
            return null;

        ForeignKeySchema? foreignKey = table.ForeignKeys?.Find(fk => string.Equals(fk.Name, constraintName, StringComparison.OrdinalIgnoreCase));
        if (foreignKey is null)
            return null;

        return table.Indexes?.Find(ix => string.Equals(ix.OwnerConstraintId, foreignKey.Id, StringComparison.Ordinal))?.Name;
    }

    /// <summary>
    /// Best effort: the constraint is already gone, so a failure here must not hide the violation the
    /// caller is about to report. An index left behind is an ordinary index; it still serves queries.
    /// </summary>
    private async Task DropReleasedIndexAsync(DatabaseDescriptor database, string tableName, string indexName)
    {
        try
        {
            if (DropIndexAsync is not null)
                await DropIndexAsync(database, tableName, indexName).ConfigureAwait(false);
            else
                await catalogs.ReplicateDropIndexAsync(database, tableName, indexName).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(
                ex,
                "A foreign key on {TableName} failed validation and was removed, but its index {IndexName} could not be dropped",
                tableName,
                indexName);
        }
    }

    private static PersistedCoordinatorJob BuildPersistedJob(SchemaChangeJob job, ColumnInfo? columnDefinition, IndexBuildInfo? indexBuildInfo, int attempts, long leaderTerm) => new()
    {
        LeaderTerm = leaderTerm,
        TableName = job.TableName,
        TableId = job.TableId,
        ElementName = job.ElementName,
        TargetState = job.TargetState,
        ElementKind = job.ElementKind,
        ColumnType = columnDefinition?.Type,
        ColumnNotNull = columnDefinition?.NotNull ?? false,
        ColumnDefault = columnDefinition?.Default,
        ColumnMaxLength = columnDefinition?.MaxLength,
        ColumnIntegerBits = columnDefinition?.IntegerBits,
        ColumnArrayElementType = columnDefinition?.ArrayElementType,
        ColumnDefaultFunction = columnDefinition?.DefaultFunction,
        ColumnDefaultSequenceId = columnDefinition?.DefaultSequenceId,
        ColumnIdentityAlways = columnDefinition?.IdentityAlways ?? false,
        ColumnNotNullConstraintName = columnDefinition?.NotNullConstraintName,
        ColumnComment = columnDefinition?.Comment,
        ColumnStorage = columnDefinition?.Storage,
        IndexId = indexBuildInfo?.IndexId,
        IndexColumnIds = indexBuildInfo?.ColumnIds,
        IndexType = indexBuildInfo?.IndexType,
        IndexIncludeColumnIds = indexBuildInfo?.IncludeColumnIds,
        IndexColumnDirections = indexBuildInfo?.ColumnDirections,
        IndexKeyExpressions = indexBuildInfo?.KeyExpressions,
        Attempts = attempts,
        OwnerChangeSetId = job.OwnerChangeSetId,
    };

    /// <summary>
    /// Resumes the persisted jobs of <paramref name="database"/> as the schema leader callback does
    /// (<see cref="CoordinatorResumeTrigger.LeaderElected"/>).
    /// </summary>
    public Task ResumeJobsAsync(DatabaseDescriptor database)
        => ResumeJobsAsync(database, CoordinatorResumeTrigger.LeaderElected);

    /// <summary>
    /// Loads all persisted coordinator jobs for <paramref name="database"/> and drives each to its
    /// target state. Called when this node wins the schema leadership, when a database opens on a node
    /// that leads already, on the leader's periodic sweep, and by a statement waiting for a job it
    /// handed over (<see cref="CoordinatorResumeTrigger"/>).
    ///
    /// <para>One resume runs at a time per database. A call that finds one running returns at once,
    /// and the running resume reads the jobs again before it ends, so a job recorded or made visible
    /// while it ran is not missed. The caller that was turned away therefore cannot assume the work is
    /// done when its call returns; a caller that needs the outcome polls the record, as the handover
    /// wait does.</para>
    ///
    /// <para><paramref name="cancellationToken"/> ends the read of the job records, which waits for a
    /// partition leader, and stops the resume before its next job. A job already being driven runs to
    /// its own end. A stopping node's sweep passes its token here; a cancelled resume can drop a request
    /// that another caller queued on it, which the next resume serves.</para>
    /// </summary>
    public async Task ResumeJobsAsync(
        DatabaseDescriptor database, CoordinatorResumeTrigger trigger, CancellationToken cancellationToken = default)
    {
        ResumeRun run = resumeRuns.GetOrAdd(database.Id, static _ => new ResumeRun());

        while (true)
        {
            if (trigger == CoordinatorResumeTrigger.LeaderElected)
                Interlocked.Exchange(ref run.AwaitVisibility, 1);

            Interlocked.Exchange(ref run.Pending, 1);

            // Somebody else runs the resume: it reads Pending before it lets the gate go, and goes
            // round once more for this request.
            if (!await run.Gate.WaitAsync(0).ConfigureAwait(false))
                return;

            try
            {
                while (Interlocked.Exchange(ref run.Pending, 0) == 1)
                {
                    bool awaitVisibility = Interlocked.Exchange(ref run.AwaitVisibility, 0) == 1;
                    await ResumeJobsOnceAsync(database, trigger, awaitVisibility, cancellationToken).ConfigureAwait(false);
                }
            }
            finally
            {
                run.Gate.Release();
            }

            // A request that landed between the last read of Pending and the release was turned
            // away by the gate; it is served by going round again. At worst one extra resume runs,
            // and it finds nothing to do.
            if (Volatile.Read(ref run.Pending) == 0)
                return;
        }
    }

    /// <summary>The single-flight state of one database's resume, see <see cref="resumeRuns"/>.</summary>
    private sealed class ResumeRun
    {
        public readonly SemaphoreSlim Gate = new(1, 1);

        /// <summary>1 while a resume is requested and not yet started.</summary>
        public int Pending;

        /// <summary>1 when a pending request came from the leader election and wants the empty list re-read.</summary>
        public int AwaitVisibility;
    }

    /// <summary>The key of a job in <see cref="retryNotBefore"/>.</summary>
    private static string RetryKey(DatabaseDescriptor database, string tableId, string elementName)
        => string.Concat(database.Id, "|", tableId, "|", elementName);

    /// <summary>
    /// Records that an attempt of a job failed on this node, so the next resume leaves it alone until
    /// its backoff is over. The wait doubles with the attempts the record counts, from
    /// <see cref="ResumeRetryBackoff"/> up to <see cref="ResumeRetryBackoffMax"/>.
    /// </summary>
    private void RecordFailedAttempt(DatabaseDescriptor database, PersistedCoordinatorJob persisted, string tableName)
    {
        double factor = Math.Pow(2, Math.Clamp(persisted.Attempts - 1, 0, 16));
        TimeSpan backoff = TimeSpan.FromTicks((long)Math.Min(ResumeRetryBackoffMax.Ticks, ResumeRetryBackoff.Ticks * factor));

        retryNotBefore[RetryKey(database, persisted.TableId, persisted.ElementName)] = DateTime.UtcNow.Add(backoff);

        if (logger is not null)
            Log.LogResumeRetryScheduled(logger, tableName, persisted.ElementName, persisted.TargetState, database.Name, persisted.Attempts, backoff);
    }

    /// <summary>
    /// True when a job failed on this node recently enough that this resume must not drive it yet.
    /// </summary>
    private bool IsInBackoff(DatabaseDescriptor database, PersistedCoordinatorJob persisted, string tableName)
    {
        string key = RetryKey(database, persisted.TableId, persisted.ElementName);

        if (!retryNotBefore.TryGetValue(key, out DateTime notBefore))
            return false;

        if (DateTime.UtcNow < notBefore)
        {
            if (logger is not null)
                Log.LogResumeDeferredByBackoff(logger, tableName, persisted.ElementName, database.Name, notBefore);

            return true;
        }

        retryNotBefore.TryRemove(key, out _);
        return false;
    }

    /// <summary>Forgets the backoff of a job that finished, was deleted, or belongs to another leader now.</summary>
    private void ClearBackoff(DatabaseDescriptor database, PersistedCoordinatorJob persisted)
        => retryNotBefore.TryRemove(RetryKey(database, persisted.TableId, persisted.ElementName), out _);

    /// <summary>
    /// Number of times the leader-election resume re-reads an empty job list, 100 ms apart. The
    /// leader callback fires before the KV state machine has applied every committed entry on the new
    /// leader, so the record written by the previous driver may not be visible on the first read.
    /// </summary>
    private const int VisibilityReadAttempts = 10;

    /// <summary>One resume, see <see cref="ResumeJobsAsync(DatabaseDescriptor, CoordinatorResumeTrigger, CancellationToken)"/>.</summary>
    private async Task ResumeJobsOnceAsync(
        DatabaseDescriptor database, CoordinatorResumeTrigger trigger, bool awaitVisibility, CancellationToken cancellationToken)
    {
        int readAttempts = awaitVisibility ? VisibilityReadAttempts : 1;
        List<PersistedCoordinatorJob> jobs = [];

        for (int attempt = 0; attempt < readAttempts; attempt++)
        {
            try
            {
                jobs = await catalogs.LoadCoordinatorJobsAsync(database, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                // The sweep, or the next trigger, reads again.
                logger?.LogWarning(ex, "Failed to load coordinator jobs for database {DbName} on {Trigger} resume; skipping", database.Name, trigger);
                return;
            }

            if (jobs.Count > 0 || attempt == readAttempts - 1)
                break;

            await Task.Delay(100, cancellationToken).ConfigureAwait(false);
        }

        if (jobs.Count == 0)
        {
            // Said out loud on every trigger but the sweep, so a resume that saw nothing shows in the
            // log next to the election or the open that caused it.
            if (trigger != CoordinatorResumeTrigger.Sweep && logger is not null)
                Log.LogNoCoordinatorJobsToResume(logger, database.Name, trigger);

            return;
        }

        // Every record write of this resume carries the term this node leads in now, so a driver that
        // lost the leadership to this node is refused at its next write (CoordinatorJobStore).
        long term = ReadLeaderTerm(database);
        LeaderTerm = term;

        // The staged elements of an owner that ended are removed below, one job at a time, so they come in the
        // order of their removal. The sort is stable: every other job keeps its place.
        foreach (PersistedCoordinatorJob persisted in jobs.OrderBy(static job => job.OwnerChangeSetId is null ? 0 : RemovalOrder(job.ElementKind)))
        {
            cancellationToken.ThrowIfCancellationRequested();

            // Anchor resolution on the immutable table id. Find the live table whose schema
            // id matches. If no table matches, or the table named in the record now has a different
            // id (drop + recreate under the same name), the job is stale — delete it and skip.
            TableSchema? liveTable = database.Schema.Tables.Values
                .FirstOrDefault(t => t.Id == persisted.TableId);

            if (liveTable is null)
            {
                logger?.LogWarning(
                    "Deleting stale coordinator job {TableName}.{ElementName}: table id '{TableId}' no longer exists in the schema (table was dropped)",
                    persisted.TableName, persisted.ElementName, persisted.TableId);
                try { await catalogs.DeleteCoordinatorJobAsync(database, persisted.TableId, persisted.ElementName).ConfigureAwait(false); }
                catch (Exception ex) { logger?.LogWarning(ex, "Failed to delete stale coordinator job for database {DbName}", database.Name); }
                continue;
            }

            // Use the live table's current name for all schema operations (name-based API).
            string liveTableName = liveTable.Name ?? persisted.TableName;
            SchemaChangeJob job = new(database.Name, liveTableName, persisted.TableId, persisted.ElementName, persisted.TargetState, persisted.ElementKind);

            // A table a staged change holds on this node is being driven right now, by the statement
            // that started it: this node kept or regained the leadership while the job ran. Driving the
            // job a second time would run two backfills over the same rows and fight over the job
            // record; the running statement finishes it, or its compensation removes it.
            if (database.DdlGate.IsTableHeld(liveTableName))
            {
                if (logger is not null)
                    Log.LogResumeSkipsHeldTable(logger, liveTableName, persisted.ElementName, database.Name);
                continue;
            }

            // A job that failed on this node a moment ago waits its backoff out; the sweep comes back.
            if (IsInBackoff(database, persisted, liveTableName))
                continue;

            // A job an explicit transaction owns is decided by that transaction's change set, never
            // driven. A removal it recorded after a failed fill is finished by the removal below, which
            // is always safe to run.
            if (persisted.OwnerChangeSetId is not null && persisted.TargetState != SchemaElementState.Absent)
            {
                await ResumeOwnedJobAsync(database, persisted, liveTableName).ConfigureAwait(false);
                continue;
            }

            // A DROP INDEX is finished, whatever its attempts: it has no way back, and its own steps
            // find the index by id.
            if (persisted is { IndexDrop: true, IndexId: { } droppedIndexId })
            {
                await ResumeIndexDropAsync(database, persisted, job, droppedIndexId, liveTable, term).ConfigureAwait(false);
                continue;
            }

            // A CHECK or NOT NULL job applies its own attempt limit: abandoning it must remove the
            // constraint, not just delete the job.
            if (persisted.ElementKind is SchemaElementKind.Check or SchemaElementKind.NotNull)
            {
                await ResumeRowConstraintJobAsync(database, persisted, liveTable, job, term).ConfigureAwait(false);
                continue;
            }

            // Abandon a job that keeps failing across leader changes rather than retry it on
            // every election forever. A terminal failure (unreachable invariant, persistent
            // validation error) burns one attempt per resume; once the budget is spent we
            // delete + log loudly instead of looping. An index build is taken back: left WriteOnly, its
            // name would be taken and every write would maintain it, and nothing would ever read it.
            if (persisted.Attempts >= MaxResumeAttempts)
            {
                if (persisted is { ElementKind: SchemaElementKind.Index, IndexId: not null })
                {
                    logger?.LogError(
                        "Abandoning the build of index {ElementName} of {TableName} on database {DbName} after {Attempts} resume attempts; an index that is not published is removed",
                        persisted.ElementName, liveTableName, database.Name, persisted.Attempts);

                    await RunRemovalUnderGateAsync(database, persisted, liveTableName, () => TakeBackResumedIndexAsync(
                        database, persisted, job, term,
                        new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"The build was abandoned after {persisted.Attempts} resume attempts"))).ConfigureAwait(false);
                    ClearBackoff(database, persisted);
                    continue;
                }

                logger?.LogError(
                    "Abandoning coordinator job {TableName}.{ElementName} → {TargetState} on database {DbName} after {Attempts} resume attempts; " +
                    "the {ElementKind} stays in its current state and must be dropped by hand before it can be created again",
                    liveTableName, persisted.ElementName, persisted.TargetState, database.Name, persisted.Attempts, persisted.ElementKind);
                try { await catalogs.DeleteCoordinatorJobAsync(database, persisted.TableId, persisted.ElementName).ConfigureAwait(false); }
                catch (Exception ex) { logger?.LogWarning(ex, "Failed to delete abandoned coordinator job for database {DbName}", database.Name); }
                ClearBackoff(database, persisted);
                continue;
            }

            // A column job whose target is Absent records an ADD COLUMN that failed. It is finished by
            // removing the column, never by adding it, and a removal is always safe to run again. Its
            // steps propose deltas, so it runs under the gate, like every proposal.
            if (persisted.ElementKind == SchemaElementKind.Column && persisted.TargetState == SchemaElementState.Absent)
            {
                await RunRemovalUnderGateAsync(database, persisted, liveTableName,
                    () => RemoveColumnAsync(database, job, persisted.ColumnDefaultSequenceId, term)).ConfigureAwait(false);
                continue;
            }

            // The same for an index job whose target is Absent: it records a build that failed.
            if (persisted is { ElementKind: SchemaElementKind.Index, TargetState: SchemaElementState.Absent, IndexId: { } removedIndexId })
            {
                await RunRemovalUnderGateAsync(database, persisted, liveTableName,
                    () => RemoveIndexAsync(database, job, removedIndexId, term, keepPublished: true)).ConfigureAwait(false);
                continue;
            }

            ColumnInfo? columnDefinition = persisted.ColumnType.HasValue
                ? new ColumnInfo(
                    persisted.ElementName,
                    persisted.ColumnType.Value,
                    persisted.ColumnNotNull,
                    persisted.ColumnDefault,
                    maxLength: persisted.ColumnMaxLength,
                    arrayElementType: persisted.ColumnArrayElementType,
                    defaultFunction: persisted.ColumnDefaultFunction,
                    notNullConstraintName: persisted.ColumnNotNullConstraintName,
                    comment: persisted.ColumnComment,
                    storage: persisted.ColumnStorage,
                    defaultSequenceId: persisted.ColumnDefaultSequenceId,
                    identityAlways: persisted.ColumnIdentityAlways,
                    integerBits: persisted.ColumnIntegerBits)
                : null;

            IndexBuildInfo? indexBuildInfo = null;
            if (persisted.ElementKind == SchemaElementKind.Index &&
                persisted.IndexId is not null &&
                persisted.IndexColumnIds is not null &&
                persisted.IndexType.HasValue)
            {
                // An expression position gets its hidden key name, never the marker id: the backfill reads
                // the key by these names.
                string[] columnNames = persisted.IndexKeyExpressions is { Length: > 0 }
                    ? CommandsExecutor.Controllers.DDL.IndexExpressionBinder.BindKey(
                        persisted.IndexColumnIds,
                        persisted.IndexKeyExpressions,
                        CommandsExecutor.Controllers.DDL.IndexExpressionBinder.ColumnsOf(liveTable.Columns),
                        liveTable.Name,
                        id => liveTable.Columns?.FirstOrDefault(c => c.Id == id)?.Name ?? id).Names
                    : ResolveColumnNames(liveTable, persisted.IndexColumnIds);
                string[]? includeColumnNames = persisted.IndexIncludeColumnIds is { Length: > 0 }
                    ? ResolveColumnNames(liveTable, persisted.IndexIncludeColumnIds)
                    : null;
                indexBuildInfo = new(persisted.IndexId, persisted.ElementName, persisted.IndexColumnIds, columnNames, persisted.IndexType.Value, ColumnDirections: persisted.IndexColumnDirections, IncludeColumnIds: persisted.IndexIncludeColumnIds, IncludeColumnNames: includeColumnNames, KeyExpressions: persisted.IndexKeyExpressions);
            }

            // The resume holds nothing when it starts; the gate is taken for the state read and for each
            // delta, and released for the backfill, exactly as RunJobAsync does for a statement.
            SchemaDdlGateHold gate = new(database.DdlGate, heldByCaller: false);

            try
            {
                await gate.AcquireAsync().ConfigureAwait(false);

                if (!await IsStillToDriveAsync(database, persisted, liveTableName).ConfigureAwait(false))
                    continue;

                SchemaElementState current = GetCurrentElementState(database.Schema, liveTableName, job.ElementName, job.ElementKind);
                SchemaElementState[] path = ComputePathFor(job.ElementKind, current, job.TargetState);

                if (path.Length == 0)
                {
                    // Already at target — e.g. the previous leader completed the last step but
                    // crashed before deleting the record. Clean it up rather than leave it.
                    await catalogs.DeleteCoordinatorJobAsync(database, persisted.TableId, job.ElementName).ConfigureAwait(false);
                    ClearBackoff(database, persisted);
                    continue;
                }

                // Record this resume attempt durably BEFORE driving, so a crash mid-resume still
                // counts against the budget and the job can't be retried indefinitely. The write
                // stamps this node's term on the record: from here on the previous driver's writes
                // are refused, and a resume of a leader newer than this node refuses this one.
                persisted.Attempts++;
                persisted.LeaderTerm = term;
                await catalogs.PersistCoordinatorJobAsync(database, persisted).ConfigureAwait(false);

                if (logger is not null)
                    Log.LogResumingCoordinatorJob(logger, liveTableName, persisted.ElementName, persisted.TargetState, database.Name, persisted.Attempts);

                await DriveToTargetAsync(database, job, columnDefinition, indexBuildInfo, persisted.StartOffset, current, path, persisted.Attempts, term, gate, CancellationToken.None)
                    .ConfigureAwait(false);

                ClearBackoff(database, persisted);
            }
            catch (CoordinatorJobTakenOverException ex)
            {
                logger?.LogInformation(ex.Message + "; this resume leaves the job to that leader");
                ClearBackoff(database, persisted);
            }
            catch (Exception ex)
            {
                logger?.LogError(ex,
                    "Coordinator resume failed for {TableName}.{ElementName} → {TargetState} on database {DbName}",
                    liveTableName, persisted.ElementName, persisted.TargetState, database.Name);

                // Two rows hold the same key: every later attempt fails the same way, and meanwhile the
                // index refuses the writes it would refuse once it is there.
                if (persisted is { ElementKind: SchemaElementKind.Index, IndexId: not null }
                    && ex is CamusDBException { Code: CamusDBErrorCodes.DuplicateUniqueKeyValue })
                {
                    await gate.AcquireAsync().ConfigureAwait(false);
                    await TakeBackResumedIndexAsync(database, persisted, job, term, ex).ConfigureAwait(false);
                    ClearBackoff(database, persisted);
                    continue;
                }

                RecordFailedAttempt(database, persisted, liveTableName);
            }
            finally
            {
                gate.Release();
            }
        }
    }

    /// <summary>
    /// Takes back the index of a resumed job: the record becomes the removal job of the index, which
    /// <see cref="RemoveIndexAsync"/> then finishes. An index that is already <c>Public</c> stays, and only
    /// its job is deleted: the last attempt published it and could not delete the record. The caller holds
    /// the DDL gate.
    /// </summary>
    private Task TakeBackResumedIndexAsync(DatabaseDescriptor database, PersistedCoordinatorJob persisted, SchemaChangeJob job, long term, Exception cause)
    {
        string indexId = persisted.IndexId!;

        if (FindIndexById(database.Schema, persisted.TableId, indexId).Index is { State: SchemaElementState.Public })
            return RemoveIndexAsync(database, job, indexId, term, keepPublished: true);

        persisted.TargetState = SchemaElementState.Absent;
        persisted.Attempts = 0;
        persisted.LeaderTerm = term;

        return TakeBackIndexAsync(database, job with { TargetState = SchemaElementState.Absent }, persisted, indexId, term, cause, keepPublished: true);
    }

    /// <summary>
    /// Runs the removal of an element that a resumed job records, under the DDL gate, because its steps
    /// propose deltas, and only when the job is still the resume's (<see cref="IsStillToDriveAsync"/>).
    /// A failure is logged and leaves the job for the next resume.
    /// </summary>
    private async Task RunRemovalUnderGateAsync(DatabaseDescriptor database, PersistedCoordinatorJob persisted, string tableName, Func<Task> removal)
    {
        SchemaDdlGateHold gate = new(database.DdlGate, heldByCaller: false);

        try
        {
            await gate.AcquireAsync().ConfigureAwait(false);

            if (await IsStillToDriveAsync(database, persisted, tableName).ConfigureAwait(false))
                await removal().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogWarning(ex,
                "Could not finish the removal of the {ElementKind} {ElementName} of {TableName} on database {DbName}; a later resume tries again",
                persisted.ElementKind, persisted.ElementName, tableName, database.Name);
        }
        finally
        {
            gate.Release();
        }
    }

    /// <summary>
    /// Finishes a CHECK or NOT NULL job that a previous leader left: the constraint is enforced, but its
    /// existing rows were not proven. A job whose constraint is gone is deleted. Otherwise the attempt
    /// is recorded first, as for every resumed job, and the rows are validated. A failure is logged,
    /// not thrown, so one job cannot stop the resume of the others.
    ///
    /// <para><b>An abandoned job removes its constraint.</b> Once <see cref="MaxResumeAttempts"/> is
    /// spent, the rows are not read again, and the constraint is taken back
    /// (<see cref="TakeBackRowConstraintAsync"/>). Deleting only the job, as a foreign-key
    /// job does, would be wrong here: that element stays in a non-public state that shows the
    /// problem, but a CHECK or NOT NULL has no state, so it would stay enforced and shown as valid over
    /// rows nobody proved. A job outlives a successful statement only when its delete failed after the
    /// read passed; then each resume reads rows that already satisfy the constraint and finishes, so
    /// in practice an abandoned job belongs to a statement that reported an error.</para>
    /// </summary>
    private async Task ResumeRowConstraintJobAsync(DatabaseDescriptor database, PersistedCoordinatorJob persisted, TableSchema liveTable, SchemaChangeJob job, long term)
    {
        SchemaDdlGateHold gate = new(database.DdlGate, heldByCaller: false);

        try
        {
            // Under the gate from here on: a statement records the job before it replicates the constraint,
            // both under the gate, so a constraint that is absent here is gone and not about to appear.
            await gate.AcquireAsync().ConfigureAwait(false);

            if (!await IsStillToDriveAsync(database, persisted, job.TableName).ConfigureAwait(false))
                return;

            if (!RowConstraintExists(liveTable, persisted.ElementKind, persisted.ElementName))
            {
                await catalogs.DeleteCoordinatorJobAsync(database, persisted.TableId, persisted.ElementName).ConfigureAwait(false);
                return;
            }

            if (persisted.Attempts >= MaxResumeAttempts)
            {
                logger?.LogError(
                    "Abandoning {ElementKind} constraint {TableName}.{ElementName} on database {DbName} after {Attempts} resume attempts; the constraint is removed",
                    persisted.ElementKind, job.TableName, persisted.ElementName, database.Name, persisted.Attempts);

                await TakeBackRowConstraintAsync(database, job).ConfigureAwait(false);
                return;
            }

            persisted.Attempts++;
            persisted.LeaderTerm = term;
            await catalogs.PersistCoordinatorJobAsync(database, persisted).ConfigureAwait(false);

            if (logger is not null)
                Log.LogResumingCoordinatorJob(logger, job.TableName, persisted.ElementName, persisted.TargetState, database.Name, persisted.Attempts);

            // Releases the gate while the rows are read and holds it again on return.
            await ValidateRowConstraintAsync(database, job, gateHeldByCaller: true).ConfigureAwait(false);
            ClearBackoff(database, persisted);
        }
        catch (Exception ex)
        {
            logger?.LogError(ex,
                "Coordinator resume failed to validate {ElementKind} constraint {TableName}.{ElementName} on database {DbName}",
                persisted.ElementKind, job.TableName, persisted.ElementName, database.Name);
            RecordFailedAttempt(database, persisted, job.TableName);
        }
        finally
        {
            gate.Release();
        }
    }

    /// <summary>
    /// Whether a job that a resume read from the list is still the resume's to drive, checked under the DDL
    /// gate. The list is read without the gate, and the resume can then wait for it while the statement that
    /// recorded the job runs. By the time the resume has the gate, that statement holds the table and drives
    /// the job itself, or it ended and deleted the record. A resume that went on from the stale record would
    /// burn an attempt against the held table, or build again an element whose statement already failed and
    /// removed it.
    /// </summary>
    private async Task<bool> IsStillToDriveAsync(DatabaseDescriptor database, PersistedCoordinatorJob persisted, string tableName)
    {
        if (database.DdlGate.IsTableHeld(tableName))
        {
            if (logger is not null)
                Log.LogResumeSkipsHeldTable(logger, tableName, persisted.ElementName, database.Name);
            return false;
        }

        PersistedCoordinatorJob? current = await catalogs.TryLoadCoordinatorJobAsync(database, persisted.TableId, persisted.ElementName).ConfigureAwait(false);

        return current is not null
            && current.ElementKind == persisted.ElementKind
            && current.TargetState == persisted.TargetState
            && current.IndexDrop == persisted.IndexDrop
            && string.Equals(current.IndexId, persisted.IndexId, StringComparison.Ordinal)
            && string.Equals(current.OwnerChangeSetId, persisted.OwnerChangeSetId, StringComparison.Ordinal);
    }

    /// <summary>
    /// Maximum number of resume attempts before a job is abandoned. An attempt is one pickup, by a
    /// leader election, an open, the sweep or a handover wait. A transient failure (a leadership flap,
    /// a peer down during the ack wait) normally completes within one or two attempts; exhausting
    /// this budget means the job is genuinely stuck, so it is deleted and logged rather than retried
    /// forever. The sweep retries a failed job after a backoff that doubles per attempt
    /// (<see cref="ResumeRetryBackoff"/>, <see cref="ResumeRetryBackoffMax"/>), so with the defaults
    /// a job that fails every time is abandoned after some six minutes of retries, not after six
    /// ticks. A CHECK or NOT NULL job also removes its constraint at this point
    /// (<see cref="ResumeRowConstraintJobAsync"/>), and an index job its index
    /// (<see cref="TakeBackResumedIndexAsync"/>).
    /// </summary>
    internal const int MaxResumeAttempts = 8;

    // ── Helpers ──────────────────────────────────────────────────────────────

    private static SchemaElementState GetCurrentElementState(Schema schema, string tableName, string elementName, SchemaElementKind kind)
    {
        if (!schema.Tables.TryGetValue(tableName, out TableSchema? tableSchema))
            return SchemaElementState.Absent;

        if (kind == SchemaElementKind.Index)
        {
            TableIndexSchema? index = tableSchema.Indexes?.FirstOrDefault(ix => string.Equals(ix.Name, elementName, StringComparison.OrdinalIgnoreCase));
            return index?.State ?? SchemaElementState.Absent;
        }

        if (kind == SchemaElementKind.ForeignKey)
        {
            ForeignKeySchema? foreignKey = tableSchema.ForeignKeys?.FirstOrDefault(fk => string.Equals(fk.Name, elementName, StringComparison.OrdinalIgnoreCase));
            return foreignKey?.State ?? SchemaElementState.Absent;
        }

        TableColumnSchema? column = tableSchema.Columns?.FirstOrDefault(c => string.Equals(c.Name, elementName, StringComparison.OrdinalIgnoreCase));
        return column?.State ?? SchemaElementState.Absent;
    }

    private static string[] ResolveColumnNames(TableSchema table, string[] columnIds)
    {
        string[] names = new string[columnIds.Length];
        for (int i = 0; i < columnIds.Length; i++)
        {
            TableColumnSchema? col = table.Columns?.FirstOrDefault(c => c.Id == columnIds[i]);
            names[i] = col?.Name ?? columnIds[i];
        }
        return names;
    }

    /// <summary>
    /// The transition path for an element of <paramref name="kind"/>. A foreign key moves in one step
    /// (see <see cref="Apply.ElementStateApplier.ValidateForeignKeyStateTransition"/>), and a constraint
    /// that is already Absent has nothing left to drive: it was removed — by a failed validation, or
    /// by a DROP — and is never re-added by a job.
    /// </summary>
    internal static SchemaElementState[] ComputePathFor(SchemaElementKind kind, SchemaElementState from, SchemaElementState to)
    {
        if (kind != SchemaElementKind.ForeignKey)
            return ComputeTransitionPath(from, to);

        if (from == to || from == SchemaElementState.Absent)
            return [];

        return [to];
    }

    /// <summary>
    /// Returns the ordered sequence of states the element must pass through to
    /// reach <paramref name="to"/> from <paramref name="from"/>, excluding
    /// <paramref name="from"/> itself and including <paramref name="to"/>.
    /// Returns an empty array when already at the target.
    /// </summary>
    internal static SchemaElementState[] ComputeTransitionPath(SchemaElementState from, SchemaElementState to)
    {
        if (from == to)
            return [];

        int fromIdx = Array.IndexOf(StateOrder, from);
        int toIdx = Array.IndexOf(StateOrder, to);

        if (fromIdx < toIdx)
        {
            // Forward direction: Absent → DeleteOnly → WriteOnly → Public
            return StateOrder[(fromIdx + 1)..(toIdx + 1)];
        }
        else
        {
            // Reverse direction: Public → WriteOnly → DeleteOnly → Absent
            SchemaElementState[] path = new SchemaElementState[fromIdx - toIdx];
            for (int i = 0; i < path.Length; i++)
                path[i] = StateOrder[fromIdx - 1 - i];
            return path;
        }
    }
}

/// <summary>
/// Describes a single online-schema-change target.
/// </summary>
/// <param name="DatabaseName">The database the table belongs to.</param>
/// <param name="TableName">The table whose element is being transitioned.</param>
/// <param name="ElementName">The column or index name.</param>
/// <param name="TargetState">The desired final state for the element.</param>
/// <param name="ElementKind">Whether the element is a column (default) or an index.</param>
/// <param name="OwnerChangeSetId">
/// The change set of the explicit transaction that owns the job, or null. An owned job runs every step up
/// to and including the fill or backfill, then stops before <c>Public</c> and keeps its record; see
/// <see cref="PersistedCoordinatorJob.OwnerChangeSetId"/>.
/// </param>
public sealed record SchemaChangeJob(
    string DatabaseName,
    string TableName,
    string TableId,
    string ElementName,
    SchemaElementState TargetState,
    SchemaElementKind ElementKind = SchemaElementKind.Column,
    string? OwnerChangeSetId = null
);

/// <summary>
/// Carries the immutable metadata needed to (re)build an index during coordinator-driven
/// backfill. Passed to <see cref="SchemaChangeCoordinator.IndexBackfillAsync"/> on both
/// the initial run and any leader-change resume.
/// </summary>
/// <param name="IndexId">Immutable index ID (used to locate the schema entry).</param>
/// <param name="IndexName">Index name (KV key prefix for <c>PutIndexEntry</c>).</param>
/// <param name="ColumnIds">Immutable column IDs covered by the index.</param>
/// <param name="ColumnNames">Resolved column names, populated from the table schema.</param>
/// <param name="IndexType">Whether the index enforces uniqueness.</param>
/// <param name="ColumnDirections">
/// Per-column sort direction, positionally aligned with <paramref name="ColumnIds"/>; null means
/// all-ascending. Carried through the staged cluster add so the replicated index definition
/// records the same directions the proposer parsed.
/// </param>
/// <param name="KeyExpressions">
/// The expression key parts of an expression index, in the stored form; null for an index whose key
/// holds only columns. At each part's position <paramref name="ColumnIds"/> holds
/// <see cref="IndexKeyExpression.ColumnIdMarker"/> and <paramref name="ColumnNames"/> the hidden key
/// name. Persisted with the job, so a leader-change resume builds the same keys.
/// </param>
public sealed record IndexBuildInfo(
    string IndexId,
    string IndexName,
    string[] ColumnIds,
    string[] ColumnNames,
    IndexType IndexType,
    OrderType[]? ColumnDirections = null,
    string[]? IncludeColumnIds = null,
    string[]? IncludeColumnNames = null,
    IndexKeyExpression[]? KeyExpressions = null
);
