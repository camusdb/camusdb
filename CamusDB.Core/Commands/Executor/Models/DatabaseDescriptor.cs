
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Nito.AsyncEx;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using System.Collections.Concurrent;
using System.Text;

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// Scoped handle returned by <see cref="DatabaseDescriptor.Use"/>.
/// Holds a use-reference on the descriptor; the reference is released when
/// <see cref="Dispose"/> is called (i.e. at the end of a <c>using</c> block).
/// </summary>
internal sealed class DatabaseUseHandle : IDisposable
{
    private DatabaseDescriptor? _db;

    internal DatabaseUseHandle(DatabaseDescriptor db) => _db = db;

    public void Dispose()
    {
        DatabaseDescriptor? db = Interlocked.Exchange(ref _db, null);
        db?.Release();
    }
}

public sealed record DatabaseDescriptor : IDisposable
{
    public string Id { get; }

    /// <summary>
    /// <see cref="Id"/> as UTF-8, encoded once when the descriptor is built. Every committed
    /// schema-log entry delivered to this database's subscriber carries the owning database's id
    /// in its byte frame, and the subscriber compares the two to decide whether the entry is its
    /// own. Re-encoding the id for that comparison would allocate on every delivery, including the
    /// deliveries the subscriber exists only to drop. The array is never handed out.
    /// </summary>
    private readonly byte[] idUtf8;

    /// <summary>UTF-8 view of <see cref="Id"/> for allocation-free comparison against frame bytes.</summary>
    internal ReadOnlySpan<byte> IdUtf8 => idUtf8;

    // Schema-log entries this database's subscriber actually deserialized, as opposed to skipped
    // from the entry's byte frame. Test-only instrumentation: the skip paths are cheap precisely
    // because they never decode, and nothing but a test can observe the difference.
    private long schemaEntriesDecoded;

    /// <summary>
    /// How many schema-log entries this database decoded since it was opened. Test-only: it exists
    /// so a test can assert that a foreign-database entry, or one this node already applied, costs
    /// no decode, and that a proposer decodes its own entry once rather than once per delivery.
    /// </summary>
    internal long SchemaEntriesDecoded => Interlocked.Read(ref schemaEntriesDecoded);

    /// <summary>Counts one decode. Called by the schema replicator, never by production readers.</summary>
    internal void CountSchemaEntryDecode() => Interlocked.Increment(ref schemaEntriesDecoded);

    /// <summary>
    /// The schema version the last applied delta produced, paired with a digest of the entry bytes
    /// it was carried in. Held as one object so a reader outside the schema lock cannot observe the
    /// version of one delta next to the digest of another.
    /// </summary>
    private sealed record AppliedSchemaEntry(long ToVersion, ulong Fingerprint);

    private AppliedSchemaEntry? lastAppliedSchemaEntry;

    /// <summary>
    /// Records which delta this node most recently applied. Called from the schema apply and
    /// restore paths with the lock held, so the two fields always move together.
    /// </summary>
    internal void RecordAppliedSchemaEntry(long toVersion, ulong fingerprint)
    {
        Volatile.Write(ref lastAppliedSchemaEntry, new AppliedSchemaEntry(toVersion, fingerprint));
    }

    /// <summary>
    /// True when the given entry is the one this node last applied, so re-applying it would do
    /// nothing. The proposer of a DDL change is delivered its own entry twice — once through
    /// replication and once through the local apply that lets it observe the change before it
    /// returns — and this is what lets the second delivery be dropped without deserializing it.
    ///
    /// <para>The digest is what makes the answer safe. Two different deltas can claim the same
    /// target version when two nodes propose against the same base; that case must reach the apply
    /// path and fail as out-of-order, and it does, because its digest differs. A false answer here
    /// is therefore only ever "no", which costs a decode and nothing else.</para>
    /// </summary>
    internal bool WasSchemaEntryApplied(long toVersion, ulong fingerprint)
    {
        AppliedSchemaEntry? applied = Volatile.Read(ref lastAppliedSchemaEntry);
        return applied is not null && applied.ToVersion == toVersion && applied.Fingerprint == fingerprint;
    }

    /// <summary>
    /// Configuration of the engine this database belongs to. Carried here so per-table and per-scan
    /// code — which always has a descriptor in hand — reads its engine's settings without threading
    /// options through every call, and without reaching for a process-wide value. Swapped in place
    /// by <see cref="ApplyOptions"/> when the engine publishes a new snapshot; readers pin it once
    /// per operation, so an in-flight operation keeps the record it started with.
    /// </summary>
    public CamusDBOptions Options { get; private set; }

    /// <summary>
    /// Forwards a newly published configuration snapshot to this database and everything long-lived
    /// it owns: the transactions manager and every already-opened table store, each of which
    /// captured the record at construction. Only table descriptors whose lazy open has completed
    /// are touched — one still opening captures the descriptor's current options when it finishes,
    /// which is this same snapshot or a newer one.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next)
    {
        Options = next;
        Transactions.ApplyOptions(next);

        foreach (KeyValuePair<string, AsyncLazy<TableDescriptor>> table in tableDescriptors)
        {
            // IsStarted first: reading AsyncLazy.Task starts the factory, and a swap must never
            // force-open a table that nothing has asked for.
            if (table.Value.IsStarted && table.Value.Task.IsCompletedSuccessfully)
                table.Value.Task.Result.Store.ApplyOptions(next);
        }
    }

    private volatile string _name;

    /// <summary>
    /// The database's current <b>display</b> name — for logs, error text, and diagnostics.
    ///
    /// <para>Never use it as a lookup key. Request-scoped code that needs a name to resolve something
    /// must take it from <c>ticket.DatabaseName</c> (the name the caller actually asked for), and code
    /// that already holds this descriptor should pass the descriptor itself — e.g.
    /// <c>CommandExecutor.OpenTableWithDescriptor</c> rather than the by-name
    /// <c>CommandExecutor.OpenTable</c>. Feeding this value back into a by-name resolution is what
    /// broke INSERT after a RENAME DATABASE.</para>
    ///
    /// <para>A rename keeps this descriptor alive — the cache is keyed by the immutable id, and
    /// evicting it would orphan the running Kahuna node — and refreshes this field in place via
    /// <see cref="SetName"/>. It is <c>volatile</c> because logging and diagnostics on other threads
    /// read it while a rename is running.</para>
    /// </summary>
    public string Name => _name;

    /// <summary>
    /// Refreshes the display name after a committed RENAME DATABASE. Called only by the rename path,
    /// which has already durably swapped the registry binding, so this cannot fail the statement.
    /// Does not touch the id, the key space, or any cached table descriptor — none of which a rename
    /// changes.
    /// </summary>
    internal void SetName(string name)
    {
        _name = name;

        // A rename is a use. The path that lands here resolves the descriptor by id and never takes a
        // use-reference, so without this a database renamed moments ago would still look untouched to
        // the idle sweep.
        Touch();
    }

    public EmbeddedKahuna Kahuna { get; }

    // Lazily resolved by SchemaLogPartition. 0 means "not yet resolved" — it is the reserved
    // partition and EmbeddedKahuna.SchemaLogPartition never returns it. Benign race: concurrent
    // resolvers compute the same value.
    private int _schemaLogPartition;

    /// <summary>
    /// The single Raft partition that carries all schema-log traffic for this database, resolved
    /// once and cached. The schema-apply subscription compares every incoming entry's partition
    /// against this value to skip deserializing entries that cannot belong to this database —
    /// with many databases open, most replicated schema entries arrive on other partitions.
    /// </summary>
    public int SchemaLogPartition
    {
        get
        {
            int partition = _schemaLogPartition;
            if (partition == 0)
                _schemaLogPartition = partition = Kahuna.SchemaLogPartition(Id);
            return partition;
        }
    }

    public KvTransactionsManager Transactions { get; }

    /// <summary>
    /// The lease under which this node runs statements against this database in cluster mode. A statement
    /// checks it before it binds a table (<c>TableOpener</c>) and a writing transaction at its commit.
    /// See <see cref="NodeSchemaLease"/>.
    /// </summary>
    internal NodeSchemaLease SchemaLease { get; }

    /// <summary>
    /// The DDL gate of this database on this node: the semaphore that serializes schema proposals and
    /// "resolve, then mutate" sequences, plus the tables a staged change holds while its backfill or
    /// validation runs outside that semaphore. A DDL that names a table enters through
    /// <see cref="SchemaDdlGate.EnterAsync(string, Microsoft.Extensions.Logging.ILogger?)"/>, so it
    /// waits for a staged change on that table and on no other.
    /// </summary>
    public SchemaDdlGate DdlGate { get; }

    /// <summary>
    /// The semaphore of <see cref="DdlGate"/>, for the callers that take it directly around a short
    /// metadata change that names no table.
    /// </summary>
    public SemaphoreSlim SchemaDdlSemaphore => DdlGate.Semaphore;

    /// <summary>
    /// The share of this node's schema statements in the DDL lock of the database, when transactional DDL is
    /// on; see <see cref="Catalogs.Transactional.StatementDdlLock"/>.
    /// </summary>
    internal Catalogs.Transactional.StatementDdlLock StatementDdlLock { get; } = new();

    /// <summary>
    /// The line of this node's acquisitions of the DDL lock of the database, which serves them in the order
    /// in which they arrived; see <see cref="Catalogs.Transactional.DdlLockQueue"/>.
    /// </summary>
    internal Catalogs.Transactional.DdlLockQueue DdlLockQueue { get; } = new();

    public SemaphoreSlim SystemSchemaSemaphore { get; } = new(1, 1);

    // The highest schema version whose checkpoint this node failed to write, or 0 when it lost none.
    private long _lostCheckpointVersion;

    /// <summary>
    /// True while this node refuses schema changes because it could not write the checkpoint of a version it
    /// proposed (<see cref="LostCheckpointVersion"/>). The coordinator job sweep writes the full schema under the
    /// version key's lock and then clears it (<see cref="TryClearSchemaSubsystemDegraded"/>), and the full
    /// checkpoint after a log replay clears it at the next open. A node never accepts its own schema changes
    /// while a version it applied may be missing from the checkpoint.
    /// </summary>
    public bool SchemaSubsystemDegraded => Volatile.Read(ref _lostCheckpointVersion) != 0;

    /// <summary>The highest schema version whose checkpoint this node failed to write; 0 when it lost none.</summary>
    internal long LostCheckpointVersion => Volatile.Read(ref _lostCheckpointVersion);

    /// <summary>
    /// Records that this node failed to write the checkpoint of <paramref name="lostVersion"/>. Keeps the highest
    /// version marked, so a repair that covers an earlier loss does not clear a later one.
    /// </summary>
    public void MarkSchemaSubsystemDegraded(long lostVersion)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(lostVersion, 1);

        long current = Volatile.Read(ref _lostCheckpointVersion);

        while (current < lostVersion)
        {
            long seen = Interlocked.CompareExchange(ref _lostCheckpointVersion, lostVersion, current);

            if (seen == current)
                return;

            current = seen;
        }
    }

    /// <summary>
    /// Clears the degraded state whatever version was lost. Only the full checkpoint after a log replay calls
    /// it: that checkpoint holds every version the replay reached.
    /// </summary>
    public void ClearSchemaSubsystemDegraded()
        => Interlocked.Exchange(ref _lostCheckpointVersion, 0);

    /// <summary>
    /// Clears the degraded state when every lost version is at or below <paramref name="persistedThrough"/>, the
    /// version of a full checkpoint that was committed. A loss marked after that checkpoint read the schema
    /// stays marked. Returns true when the state was cleared.
    /// </summary>
    internal bool TryClearSchemaSubsystemDegraded(long persistedThrough)
    {
        long current = Volatile.Read(ref _lostCheckpointVersion);

        while (current != 0 && current <= persistedThrough)
        {
            long seen = Interlocked.CompareExchange(ref _lostCheckpointVersion, 0, current);

            if (seen == current)
                return true;

            current = seen;
        }

        return false;
    }

    // Step-down is deferred until the in-flight DDL transaction's CommitAsync completes,
    // so the KV commit succeeds before leadership changes (important when schema and KV share a
    // single Raft partition, as in single-partition test clusters).
    private volatile int _deferredSchemaStepDown;

    public bool DeferredSchemaStepDown => _deferredSchemaStepDown != 0;

    public void RequestDeferredSchemaStepDown()
        => Interlocked.Exchange(ref _deferredSchemaStepDown, 1);

    public void ClearDeferredSchemaStepDown()
        => Interlocked.Exchange(ref _deferredSchemaStepDown, 0);

    /// <summary>
    /// If a deferred step-down was requested due to checkpoint-persist exhaustion, clears the flag and
    /// steps down schema-partition leadership. Throws on step-down failure — callers should
    /// catch and log with their own logger. No-op if no step-down was requested.
    /// </summary>
    internal async Task FireDeferredSchemaStepDownAsync()
    {
        if (!DeferredSchemaStepDown)
            return;

        ClearDeferredSchemaStepDown();
        await Kahuna.StepDownSchemaPartitionAsync(Id, CancellationToken.None).ConfigureAwait(false);
    }

    private int _schemaProposalsInFlight;

    /// <summary>
    /// How many schema-log proposals of this node are between their send and the end of their entry checkpoint.
    /// While one is, the stored checkpoint can be below the applied version because that checkpoint is still
    /// being written, and the schema leader's catch-up of the checkpoint
    /// (<see cref="CatalogsManager.CatchUpSchemaCheckpointAsync"/>) leaves it to the proposal.
    /// </summary>
    internal int SchemaProposalsInFlight => Volatile.Read(ref _schemaProposalsInFlight);

    /// <summary>Counts a proposal in <see cref="SchemaProposalsInFlight"/>; pair with <see cref="ExitSchemaProposal"/> in a finally block.</summary>
    internal void EnterSchemaProposal() => Interlocked.Increment(ref _schemaProposalsInFlight);

    /// <summary>Ends a proposal counted by <see cref="EnterSchemaProposal"/>.</summary>
    internal void ExitSchemaProposal() => Interlocked.Decrement(ref _schemaProposalsInFlight);

    // Schema freshness reconciliation gate: makes the checkpoint-staleness probe single-flight
    // per descriptor and rate-limits repeated probes. A probe is one KV read of the version key;
    // the gate exists so a burst of misses against a nonexistent table cannot multiply that read.
    private long _lastSchemaFreshnessCheckTicks;

    private int _schemaFreshnessCheckInFlight;

    /// <summary>
    /// Tries to claim the schema freshness probe for this descriptor. Returns false when another
    /// probe is in flight, or when the last probe started less than <paramref name="cooldownMs"/>
    /// ago (0 disables the cooldown but keeps the single-flight guarantee). A successful claim
    /// must be released with <see cref="ExitSchemaFreshnessCheck"/> in a finally block.
    /// </summary>
    internal bool TryEnterSchemaFreshnessCheck(long cooldownMs)
    {
        long now = Environment.TickCount64;

        if (cooldownMs > 0)
        {
            long last = Volatile.Read(ref _lastSchemaFreshnessCheckTicks);
            if (last != 0 && now - last < cooldownMs)
                return false;
        }

        if (Interlocked.CompareExchange(ref _schemaFreshnessCheckInFlight, 1, 0) != 0)
            return false;

        Volatile.Write(ref _lastSchemaFreshnessCheckTicks, now);
        return true;
    }

    /// <summary>Releases the claim taken by <see cref="TryEnterSchemaFreshnessCheck"/>.</summary>
    internal void ExitSchemaFreshnessCheck()
        => Interlocked.Exchange(ref _schemaFreshnessCheckInFlight, 0);

    // Fence: highest schema-log entry ToVersion received by this node (committed in Raft,
    // delivered to ApplyAsync or RestoreAsync), regardless of whether it has been applied to the
    // in-memory schema yet. Monotonically increasing; updated before the schema lock is acquired.
    // The gap HeadSchemaVersion − Schema.SchemaVersion > 1 means at least two schema deltas are
    // in the apply pipeline but not yet materialised. DML is fenced until the node catches up so
    // it does not decode rows with a stale schema. See SchemaReplicator.ApplyAsync/RestoreAsync
    // and TableOpener.Open (where the fence is checked).
    private long _headSchemaVersion;

    public long HeadSchemaVersion => Volatile.Read(ref _headSchemaVersion);

    /// <summary>
    /// Records that a schema-log entry with <paramref name="entryVersion"/> has been received
    /// (committed in Raft) but may not yet be applied to <see cref="Schema"/>. Updates
    /// <see cref="HeadSchemaVersion"/> monotonically — lower values are silently ignored.
    /// Thread-safe; called from the schema apply / restore pipeline before acquiring the lock.
    /// </summary>
    internal void ObserveSchemaEntryHead(long entryVersion)
    {
        long current;
        do
        {
            current = Volatile.Read(ref _headSchemaVersion);
            if (entryVersion <= current)
                return;
        }
        while (Interlocked.CompareExchange(ref _headSchemaVersion, entryVersion, current) != current);
    }

    /// <summary>
    /// The clock of the write-shape fence for this database on this node. See
    /// <see cref="Catalogs.WriteShapeClock"/> for the protocol and the order it depends on.
    /// </summary>
    internal Catalogs.WriteShapeClock WriteShape { get; } = new();

    /// <summary>
    /// Stamps every table of <paramref name="tables"/> with a new write-shape epoch, and returns the
    /// fence of the commits in flight on this node that wrote one of them under an earlier epoch: a
    /// task that completes when each of them has a terminal outcome, and the ids of the tables.
    /// Returns null when there is no such commit.
    ///
    /// <para>Call it after the new index or constraint is fully visible to new statements on this
    /// node, and before anything reads the table to backfill or validate. After the task completes,
    /// each write planned without the new obligation is either committed, and so visible to that
    /// read, or can never commit.</para>
    /// </summary>
    internal PendingWriteFence? FenceWritersPlannedBefore(IReadOnlyList<Catalogs.Models.TableSchema> tables)
    {
        long epoch = WriteShape.Advance(tables);

        if (Transactions.WaitForCommitsPlannedBeforeAsync(tables, epoch) is not { } drain)
            return null;

        // A table without an id cannot be named to a gate that asks about tables, so the fence then
        // counts for every table.
        List<string>? tableIds = new(tables.Count);

        for (int i = 0; i < tables.Count; i++)
        {
            if (tables[i].Id is not { Length: > 0 } tableId)
            {
                tableIds = null;
                break;
            }

            tableIds.Add(tableId);
        }

        return new PendingWriteFence(drain.Settled, tableIds, drain.Stalled);
    }

    /// <summary>
    /// The commit timestamp of the last transaction whose schema changes this node published, or the fork
    /// timestamp of a branch when that is later, or Zero when this node published none since it opened the
    /// database. The published schema describes rows that are visible from this timestamp on, so a read
    /// statement whose snapshot the server picks reads above it. The transactions manager holds the value and
    /// applies it to every snapshot it mints (<see cref="KvTransactionsManager.SnapshotFloor"/>).
    /// </summary>
    internal Kommander.Time.HLCTimestamp SchemaSnapshotFloor => Transactions.SnapshotFloor;

    /// <summary>
    /// Raises <see cref="SchemaSnapshotFloor"/> for a change set that this node is about to publish, so every
    /// snapshot this node mints from now on shows the transaction's rows. The local clock moves past the
    /// commit, unless the commit is past the clock offset limit: a statement that needs a snapshot is then
    /// refused with a retryable error until real time is within the limit
    /// (<see cref="KvTransactionsManager.RaiseSnapshotFloor"/>). <paramref name="commitTimestamp"/> is the
    /// commit timestamp of the transaction; when the publish entry does not carry it (Zero), the reading of
    /// the local clock stands in, which is above the commit unless this node's clock is behind the clock that
    /// stamped it.
    ///
    /// <para><b>Call it before the published schema is installed.</b> A statement that waited for the
    /// change set wakes when the pending change set is cleared, and takes its new snapshot from this
    /// floor at once.</para>
    /// </summary>
    internal void RaiseSchemaSnapshotFloor(Kommander.Time.HLCTimestamp commitTimestamp) =>
        Transactions.RaiseSnapshotFloor(commitTimestamp, Diagnostics.ServerDiagnostics.Tags.ClockSource.SchemaPublish);

    private readonly Catalogs.Transactional.ChangeSetActivityLog changeSetActivityLog = new();

    /// <summary>
    /// A counter that moves each time this node applies the announcement, the publish or the abort of a
    /// transaction's schema changes, and each time it reloads the schema from the checkpoint. A read
    /// statement compares two readings to learn whether the schema it bound, and the rows it read,
    /// straddle such a commit (<c>ConsistentSelectCursor</c>).
    /// </summary>
    internal long ChangeSetActivity => changeSetActivityLog.Sequence;

    /// <summary>
    /// Moves <see cref="ChangeSetActivity"/> and records which relations the change set changes:
    /// <paramref name="relationNames"/>, or every relation when it is null. See
    /// <see cref="Catalogs.Transactional.ChangeSetActivityLog.Add"/> for when to call it.
    /// </summary>
    internal void NoteChangeSetActivity(IReadOnlySet<string>? relationNames) => changeSetActivityLog.Add(relationNames);

    /// <summary>
    /// Adds to <paramref name="into"/> the names of the relations changed by the change sets this node
    /// applied since the reading <paramref name="since"/> of <see cref="ChangeSetActivity"/>. False when
    /// every relation may have changed; see
    /// <see cref="Catalogs.Transactional.ChangeSetActivityLog.TryCollectSince"/>.
    /// </summary>
    internal bool TryCollectChangeSetRelationsSince(long since, HashSet<string> into) => changeSetActivityLog.TryCollectSince(since, into);

    private readonly Lock appliedAckSync = new();

    // The highest version this node reported as applied. Guarded by appliedAckSync.
    private long appliedAckVersion = -1;

    // The fences that still wait for commits in flight, in version order. Guarded by appliedAckSync.
    // Replaced, never changed in place: a report holds the list it was built with.
    private List<SchemaWriteFence> unsettledFences = [];

    /// <summary>
    /// Tells the schema ack gate that this node applied <paramref name="version"/>, at once. When
    /// <paramref name="fence"/> is given, the report also names it as a fence that waits, and a second
    /// report follows when its commits in flight ended.
    ///
    /// <para><b>The applied version never waits for a commit.</b> The proposal of the next schema
    /// version needs only that every live node uses this one. A commit in flight that was planned
    /// before it concerns the readers of the tables it wrote: a backfill, a validation pass, a purge,
    /// the commit of a transaction's schema changes. Those ask the gate for the fence
    /// (<see cref="SchemaAckScope"/>). A commit whose coordinator died, and whose client never asks
    /// again, has no outcome until its session can no longer be alive
    /// (<see cref="KvTransactionsManager.WaitForCommitsPlannedBeforeAsync"/>). Holding the
    /// applied version back for that time stopped every schema change of the database, the abort of
    /// a pending change set included, so its tables stayed closed to every statement.</para>
    ///
    /// <para><b>A fence that cannot end soon says so.</b> When every commit a fence waits for was left
    /// without an outcome by its client, a further report marks the fence as stalled
    /// (<see cref="SchemaWriteFence.Stalled"/>), and a gate that needs it refuses at once.</para>
    ///
    /// <para><b>It never blocks.</b> The schema apply calls it from inside the commit pipeline of the
    /// schema partition, where a wait for a commit could wait on that same partition. The second
    /// report is sent by a task that this descriptor owns. It is not sent when the wait is cancelled,
    /// which happens when the database is closed; the fence then stays in the last report, and a gate
    /// that asks for it decides by its own timeout.</para>
    /// </summary>
    internal void PublishSchemaApplied(long version, PendingWriteFence? fence = null)
    {
        lock (appliedAckSync)
        {
            if (version > appliedAckVersion)
                appliedAckVersion = version;

            // A fence whose commits were all left by their clients before it was created is stalled
            // in its first report, so a gate never waits for it.
            if (fence is { } created)
                unsettledFences = [.. unsettledFences, new SchemaWriteFence(version, created.TableIds, created.Stalled.IsCompleted)];

            // Under the lock, so the local record, which answers a peer's probe, never moves back to a
            // report that an earlier call built.
            Kahuna.RecordAndPublishSchemaApplied(Id, new SchemaAckReport(appliedAckVersion, unsettledFences));
        }

        if (fence is { } pending)
        {
            _ = PublishFenceSettledAsync(version, pending.Settled);

            if (!pending.Stalled.IsCompleted)
                _ = PublishFenceStalledAsync(version, pending);
        }
    }

    /// <summary>
    /// The fences of this node that still wait for commits in flight, as of this call. For diagnostics and tests.
    /// </summary>
    internal IReadOnlyList<SchemaWriteFence> UnsettledWriteFences
    {
        get
        {
            lock (appliedAckSync)
                return unsettledFences;
        }
    }

    /// <summary>
    /// Reports the fence of <paramref name="version"/> as stalled once every commit it still waits for
    /// was left without an outcome, unless it ended first. A gate that needs the fence then gives up at
    /// once (<see cref="SchemaAckAnswer.Stalled"/>).
    /// </summary>
    private async Task PublishFenceStalledAsync(long version, PendingWriteFence fence)
    {
        // Never faults: nothing observes this task. A fence that ends as cancelled is not stalled.
        try
        {
            await Task.WhenAny(fence.Stalled, fence.Settled).ConfigureAwait(false);

            if (!fence.Stalled.IsCompletedSuccessfully)
                return;

            lock (appliedAckSync)
            {
                int at = unsettledFences.FindIndex(known => known.Version == version && !known.Stalled);
                if (at < 0)
                    return;

                List<SchemaWriteFence> marked = [.. unsettledFences];
                marked[at] = marked[at] with { Stalled = true };
                unsettledFences = marked;

                Kahuna.RecordAndPublishSchemaApplied(Id, new SchemaAckReport(appliedAckVersion, unsettledFences));
            }
        }
        catch (Exception ex)
        {
            Diagnostics.SchemaDiag.Log(
                $"FENCE-STALL-UNREPORTED node={Kahuna.Raft.GetLocalEndpoint()} db={Name} ver={version} ex={ex.GetType().Name}:{ex.Message}");
        }
    }

    private async Task PublishFenceSettledAsync(long version, Task settled)
    {
        // Never faults: nothing observes this task.
        try
        {
            await settled.ConfigureAwait(false);

            lock (appliedAckSync)
            {
                unsettledFences = unsettledFences.FindAll(fence => fence.Version != version);

                Kahuna.RecordAndPublishSchemaApplied(Id, new SchemaAckReport(appliedAckVersion, unsettledFences));
            }
        }
        catch (Exception ex)
        {
            Diagnostics.SchemaDiag.Log(
                $"FENCE-KEPT node={Kahuna.Raft.GetLocalEndpoint()} db={Name} ver={version} ex={ex.GetType().Name}:{ex.Message}");
        }
    }

    /// <summary>
    /// Immutable branch ancestry chain inherited from the registry entry at open time,
    /// nearest parent first.  Empty for root databases.  The full read lineage at
    /// query-execution time is <c>[(this.Id, tx.ReadTimestamp)] + Ancestors</c>; the
    /// self-level timestamp is transaction-dependent and resolved by the storage layer.
    /// </summary>
    public IReadOnlyList<DatabaseBranchAncestor> Ancestors { get; }

    /// <summary>
    /// Fail-closed verifier of this branch's snapshot-hold chain, shared by every ancestor-level
    /// table store the branch opens. Null for root databases — their reads use live MVCC snapshots
    /// and depend on no retention pin. Built by <see cref="Controllers.DatabaseOpener"/> at load
    /// time; see <see cref="BranchSnapshotHoldGuard"/> for why every ancestor read must pass it.
    /// </summary>
    public BranchSnapshotHoldGuard? SnapshotProtection { get; }

    private readonly Schema schema = new();

    /// <summary>
    /// The schema of this database as the current flow sees it. Inside a statement of an explicit
    /// transaction that changed the schema with transactional DDL, it is that transaction's private
    /// schema; everywhere else it is <see cref="SharedSchema"/>. See
    /// <see cref="Catalogs.Transactional.TransactionSchemaScope"/>.
    /// </summary>
    public Schema Schema =>
        Catalogs.Transactional.TransactionSchemaScope.OverlayFor(this)?.Schema
        ?? Catalogs.Editions.EditionScope.ViewFor(this)?.Schema
        ?? schema;

    // The last views of the previous edition, strict and implicit. Each is valid for one shared schema
    // version and one set of edition records; see EditionViewAsync.
    private Catalogs.Editions.EditionView? previousEditionView;
    private Catalogs.Editions.EditionView? implicitEditionView;

    /// <summary>
    /// The view of the previous edition of the live migration, built again when the shared schema moved
    /// since the last build. Returns null when the edition records are no longer
    /// <paramref name="selectedFrom"/>, the records that the caller selected the edition from: a lifecycle
    /// step ran between the selection and the build, and the caller must select again.
    ///
    /// <para>The build reads the shared maps and the edition records under the schema lock, so it copies one
    /// generation and no apply changes it during the copy. The cache is checked again and written under the
    /// same lock: statements that miss at the same time wait, and the first build serves them all.</para>
    /// </summary>
    internal async ValueTask<Catalogs.Editions.EditionView?> EditionViewAsync(bool isImplicit, Catalogs.Editions.SchemaEditions selectedFrom)
    {
        Catalogs.Editions.EditionView? cached = CachedEditionView(isImplicit, selectedFrom);
        if (cached is not null)
            return cached;

        await schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            if (!ReferenceEquals(schema.Editions, selectedFrom) || selectedFrom.Migration is null)
                return null;

            cached = CachedEditionView(isImplicit, selectedFrom);
            if (cached is not null)
                return cached;

            Catalogs.Editions.EditionView built = Catalogs.Editions.EditionView.Build(schema, selectedFrom, isImplicit);

            if (isImplicit)
                Volatile.Write(ref implicitEditionView, built);
            else
                Volatile.Write(ref previousEditionView, built);

            return built;
        }
        finally
        {
            schema.ReleaseLock();
        }
    }

    private Catalogs.Editions.EditionView? CachedEditionView(bool isImplicit, Catalogs.Editions.SchemaEditions selectedFrom)
    {
        Catalogs.Editions.EditionView? cached = isImplicit ? Volatile.Read(ref implicitEditionView) : Volatile.Read(ref previousEditionView);

        return cached is not null && cached.BuiltAtVersion == schema.SchemaVersion && ReferenceEquals(cached.BuiltFrom, selectedFrom)
            ? cached
            : null;
    }

    /// <summary>
    /// Lets the views of the last migration go once no migration is live, so a database does not keep two
    /// copies of its catalog after a completion or a rollback. Called by a statement that finds no live
    /// migration; a statement that still reads a view holds its own reference.
    /// </summary>
    internal void ReleaseEditionViews()
    {
        if (Volatile.Read(ref previousEditionView) is not null)
            Volatile.Write(ref previousEditionView, null);

        if (Volatile.Read(ref implicitEditionView) is not null)
            Volatile.Write(ref implicitEditionView, null);
    }

    /// <summary>
    /// The replicated schema every node shares, whatever the current flow. Code that must never read a
    /// transaction's private schema (the schema-log apply, a checkpoint) may use it directly.
    /// </summary>
    internal Schema SharedSchema => schema;

    private SystemSchema systemSchema = new();

    /// <summary>
    /// The legacy system schema, redirected to a transaction's private copy as <see cref="Schema"/> is.
    /// The setter always replaces the shared one; only the schema load calls it.
    /// </summary>
    public SystemSchema SystemSchema
    {
        get => Catalogs.Transactional.TransactionSchemaScope.OverlayFor(this)?.SystemSchema ?? systemSchema;
        set => systemSchema = value;
    }

    /// <summary>
    /// The query result cache of this node, or null when the cache is disabled. Set by
    /// <see cref="Controllers.DatabaseOpener"/> when the database is first loaded.
    /// Passed to <see cref="KvTransactionsManager"/> so DML commit hooks can drive the
    /// <see cref="CachePublishGate"/> write protocol (mark in-flight → invalidate → commit).
    /// DDL paths call <see cref="IQueryResultCache.InvalidateByTableId"/> directly after
    /// each successful schema commit because schema meta keys do not match the row/index
    /// keyspace bucket pattern used by the automatic key-based invalidation.
    ///
    /// <para>Every eviction uses this property. It is the same cache in every flow, also in a flow that reads a
    /// private schema, so an eviction of such a flow reaches the entries of all other readers. A statement that
    /// reads or stores an entry uses <see cref="FindStatementCache"/>.</para>
    /// </summary>
    public IQueryResultCache? Cache { get; internal set; }

    /// <summary>
    /// The cache that a <c>SELECT</c> of the current flow can read and store entries in, or null with the reason in
    /// <paramref name="bypass"/>.
    ///
    /// <para>A statement that reads a transaction's private schema uses no entry: its answers depend on a schema that
    /// no other transaction can see. A statement bound to the previous edition of a live migration does not either:
    /// the same SQL text names other relations and columns in the shared schema.</para>
    /// </summary>
    internal IQueryResultCache? FindStatementCache(out QueryCacheBypassReason bypass)
    {
        bypass = Cache is null ? QueryCacheBypassReason.CacheDisabled
            : Catalogs.Transactional.TransactionSchemaScope.OverlayFor(this) is not null ? QueryCacheBypassReason.InTransaction
            : Catalogs.Editions.EditionScope.ViewFor(this) is not null ? QueryCacheBypassReason.PreviousEdition
            : QueryCacheBypassReason.None;

        return bypass == QueryCacheBypassReason.None ? Cache : null;
    }

    /// <summary>
    /// Evicts one relation's cached statistics on this node, by relation id. Set by the engine that
    /// owns the statistics manager.
    ///
    /// <para>It exists as a hook because the replicated schema-apply callback — the one path that runs
    /// on <b>every</b> node — has the descriptor but not the statistics manager. Anything a refresh
    /// must invalidate cluster-wide has to be reachable from there; invalidating only where the
    /// statement was issued leaves every other node serving plans costed against contents that no
    /// longer exist.</para>
    /// </summary>
    public Action<string>? EvictTableStatistics { get; internal set; }

    private readonly ConcurrentDictionary<string, AsyncLazy<TableDescriptor>> tableDescriptors;

    /// <summary>
    /// The open table descriptors, redirected to a transaction's private map as <see cref="Schema"/> is,
    /// so a descriptor built from a private schema never reaches another transaction.
    /// </summary>
    public ConcurrentDictionary<string, AsyncLazy<TableDescriptor>> TableDescriptors =>
        Catalogs.Transactional.TransactionSchemaScope.OverlayFor(this)?.TableDescriptors
        ?? Catalogs.Editions.EditionScope.ViewFor(this)?.TableDescriptors
        ?? tableDescriptors;

    /// <summary>
    /// Contents generations this node's schema apply has detached from a live relation but has not yet
    /// made recoverable on disk. Drained by the checkpoint that follows the apply, and by the
    /// reconciliation that follows a WAL restore.
    ///
    /// <para>The list exists because apply may not write: it runs inside the schema partition's commit
    /// pipeline, and a KV write from there deadlocks the partition. Entries are appended in retirement
    /// order, so several generations retired between two checkpoints are persisted in that order.</para>
    /// </summary>
    private readonly List<Catalogs.Models.ContentsRetirementIntent> pendingContentsRetirements = [];

    /// <summary>Records a detached contents generation for the next durable checkpoint to write.</summary>
    internal void AddContentsRetirement(Catalogs.Models.ContentsRetirementIntent intent)
    {
        lock (pendingContentsRetirements)
            pendingContentsRetirements.Add(intent);
    }

    /// <summary>
    /// The retirements still waiting to be written, oldest first.
    /// </summary>
    /// <remarks>
    /// Deliberately a snapshot rather than a drain. The caller writes these inside a transaction that
    /// may still fail or time out, and an intent removed before its commit succeeded would leave a
    /// retired key-space with no record — unreachable and never reclaimed. The caller calls
    /// <see cref="CompleteContentsRetirements"/> only after the commit returns.
    /// </remarks>
    internal Catalogs.Models.ContentsRetirementIntent[] PendingContentsRetirements()
    {
        lock (pendingContentsRetirements)
            return [.. pendingContentsRetirements];
    }

    /// <summary>Drops the retirements whose durable record is now committed.</summary>
    internal void CompleteContentsRetirements(IReadOnlyList<Catalogs.Models.ContentsRetirementIntent> written)
    {
        lock (pendingContentsRetirements)
        {
            foreach (Catalogs.Models.ContentsRetirementIntent intent in written)
                pendingContentsRetirements.Remove(intent);
        }
    }

    /// <summary>
    /// Tables this node's schema apply removed whose checkpoint this node has not written: the delete of the
    /// meta key, and the orphan or purge record. Drained by every checkpoint this node writes, and by the
    /// reconciliation that follows a WAL restore; see <see cref="Catalogs.Models.DroppedTableIntent"/>.
    ///
    /// <para>On a node that never writes a checkpoint the list keeps one small entry per drop it applied,
    /// as the list of contents retirements does. The checkpoint skips an entry whose drop is already on disk
    /// after one read of the table's meta key.</para>
    /// </summary>
    private readonly List<Catalogs.Models.DroppedTableIntent> pendingDroppedTables = [];

    /// <summary>Records a removed table for the next durable checkpoint of this node to write.</summary>
    internal void AddDroppedTable(Catalogs.Models.DroppedTableIntent intent)
    {
        lock (pendingDroppedTables)
            pendingDroppedTables.Add(intent);
    }

    /// <summary>
    /// The removed tables still waiting for their checkpoint, oldest first. A snapshot, not a drain, for the
    /// reason <see cref="PendingContentsRetirements"/> gives: the caller completes them only after its
    /// commit returned.
    /// </summary>
    internal Catalogs.Models.DroppedTableIntent[] PendingDroppedTables()
    {
        lock (pendingDroppedTables)
            return [.. pendingDroppedTables];
    }

    /// <summary>Drops the removed tables whose checkpoint is now committed.</summary>
    internal void CompleteDroppedTables(IReadOnlyList<Catalogs.Models.DroppedTableIntent> written)
    {
        lock (pendingDroppedTables)
        {
            foreach (Catalogs.Models.DroppedTableIntent intent in written)
                pendingDroppedTables.Remove(intent);
        }
    }

    /// <summary>
    /// True while this node holds a removed table <paramref name="tableId"/> whose checkpoint it has not
    /// committed. A drop statement starts the purge of its data only when this is false: until then the
    /// purge record may not be on disk.
    /// </summary>
    internal bool HasPendingDroppedTable(string tableId)
    {
        lock (pendingDroppedTables)
        {
            foreach (Catalogs.Models.DroppedTableIntent intent in pendingDroppedTables)
            {
                if (string.Equals(intent.TableId, tableId, StringComparison.Ordinal))
                    return true;
            }

            return false;
        }
    }

    /// <summary>
    /// 1 while a deferred purge record of this database may exist that no run on this node finished; see
    /// <see cref="Catalogs.Models.DeferredPurgeRecord"/>. Starts at 1, so the first run after an open looks
    /// for records a crash left. A publish of a change set sets it again on every node, and a node that wins
    /// the schema leadership sets it for the record of a dropped index that the previous leader did not
    /// finish. A run scans the meta bucket only while it is 1, so a database with no pending purge costs no
    /// scan.
    /// </summary>
    private int deferredPurgesDue = 1;

    /// <summary>Notes that a deferred purge record may exist; see <see cref="deferredPurgesDue"/>.</summary>
    internal void MarkDeferredPurgesDue() => Volatile.Write(ref deferredPurgesDue, 1);

    /// <summary>
    /// Clears the flag and returns its value. A run that leaves a record behind marks it again, and a
    /// publish that lands during the run sets it again, so no record is forgotten.
    /// </summary>
    internal bool TakeDeferredPurgesDue() => Interlocked.Exchange(ref deferredPurgesDue, 0) == 1;

    /// <summary>
    /// Bound SELECT statements reusable across executions of the same cached SQL text, keyed by the
    /// parse-cache <see cref="SQLParser.NodeAst"/> instance. Lives on the descriptor so that closing,
    /// dropping, or evicting this database releases every cached binding with it — a slot must never
    /// outlive the descriptor whose tables it references. See <see cref="Queries.BoundQueryCache"/>
    /// for the validation contract each hit must pass.
    /// </summary>
    internal Queries.BoundQueryCache BoundQueries =>
        Catalogs.Transactional.TransactionSchemaScope.OverlayFor(this)?.BoundQueries
        ?? Catalogs.Editions.EditionScope.ViewFor(this)?.BoundQueries
        ?? boundQueries;

    private readonly Queries.BoundQueryCache boundQueries = new();

    // -----------------------------------------------------------------------
    // Drop-quiesce: atomic ref-count + drain
    //
    // MarkDropped() — called by Drop before disposing the node:
    //   Sets the dropped flag; if nobody holds a ref the drain TCS is completed
    //   immediately so Drop can proceed without waiting.
    //
    // AddRef() / Release() — called at every database-operation entry point:
    //   AddRef increments the count (or throws DatabaseDoesntExist if the
    //   database is already being dropped).  Release decrements; when the last
    //   ref is released after a drop, the TCS is completed and Drop unblocks.
    //   The dropped flag is re-checked AFTER the increment: MarkDropped can set
    //   it and observe useCount == 0 in the window between AddRef's pre-check and
    //   its CAS, which would let Drop drain and dispose while AddRef still acquired
    //   a ref. Re-checking post-increment (and backing the ref out if dropped) closes
    //   that race so a successful AddRef can never coexist with a completed drain.
    //
    // WhenDrainedAsync() — awaited by Drop after MarkDropped:
    //   Returns when all in-flight AddRef holders have called Release.
    // -----------------------------------------------------------------------
    private int _useCount;
    private volatile int _dropped;
    private readonly TaskCompletionSource _drainedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public bool IsDropped => _dropped != 0;

    /// <summary>
    /// True while at least one caller holds a use-reference. Read by idle eviction, which must never
    /// dispose a descriptor somebody is working through.
    /// </summary>
    internal bool HasLiveUses => Volatile.Read(ref _useCount) > 0;

    // Monotonic tick of the last time this descriptor was resolved or used. Environment.TickCount64
    // is deliberate: this measures how long a local object has sat unused, which is a local wall-clock
    // question and involves no cross-node ordering — an HLC timestamp would say nothing more here.
    private long _lastUsedTicks = Environment.TickCount64;

    /// <summary>
    /// Milliseconds since this descriptor was last resolved or used.
    ///
    /// <para>This is the value idle eviction is safe by. A caller that resolves a descriptor stamps it
    /// <em>before</em> it can acquire a use-reference, so the gap between "resolved" and "referenced" —
    /// a few instructions with no await in it — is always covered by a fresh stamp. An eviction that
    /// insists on minutes of idleness therefore cannot be racing a caller in that gap: if one were
    /// there, this value would be near zero.</para>
    /// </summary>
    internal long IdleMilliseconds => Environment.TickCount64 - Volatile.Read(ref _lastUsedTicks);

    /// <summary>
    /// Marks the descriptor as used right now. Called when it is resolved and whenever a use-reference
    /// is taken or released, so a long-running operation leaves it looking fresh at both ends.
    /// </summary>
    internal void Touch() => Volatile.Write(ref _lastUsedTicks, Environment.TickCount64);

    internal void MarkDropped()
    {
        Interlocked.Exchange(ref _dropped, 1);
        if (Volatile.Read(ref _useCount) == 0)
            _drainedTcs.TrySetResult();
    }

    internal void AddRef()
    {
        int current;
        do {
            current = Volatile.Read(ref _useCount);
            if (_dropped != 0)
                throw new CamusDBException(
                    CamusDBErrorCodes.DatabaseDoesntExist,
                    $"Database '{Name}' is being dropped");
        } while (Interlocked.CompareExchange(ref _useCount, current + 1, current) != current);

        // Re-check after the increment. If MarkDropped set _dropped (and possibly already
        // observed useCount == 0 and completed the drain) between the pre-check above and the
        // CAS, our ref must not stand — Drop may already be disposing the node. Back the ref
        // out, completing the drain if we were the last holder, and refuse the use.
        if (_dropped != 0)
        {
            if (Interlocked.Decrement(ref _useCount) == 0)
                _drainedTcs.TrySetResult();
            throw new CamusDBException(
                CamusDBErrorCodes.DatabaseDoesntExist,
                $"Database '{Name}' is being dropped");
        }

        Touch();
    }

    internal void Release()
    {
        // Stamped on the way out as well as in: an operation that ran for an hour leaves the
        // descriptor freshly used, not idle since the moment it started.
        Touch();

        if (Interlocked.Decrement(ref _useCount) == 0 && _dropped != 0)
            _drainedTcs.TrySetResult();
    }

    internal Task WhenDrainedAsync() => _drainedTcs.Task;

    /// <summary>
    /// Acquires a use-reference and returns an <see cref="IDisposable"/> handle
    /// that releases it on <see cref="IDisposable.Dispose"/>.  Use with <c>using</c>
    /// in every operation entry point that accesses the database.
    /// Throws <see cref="CamusDBException"/> (<c>DatabaseDoesntExist</c>) if the
    /// database is already being dropped.
    /// </summary>
    internal DatabaseUseHandle Use()
    {
        AddRef();
        return new DatabaseUseHandle(this);
    }

    private IDisposable? schemaReplicationSubscription;

    // Cancelled when the descriptor is disposed. Background work the descriptor owns (the watcher of a
    // pending change set) stops on it.
    private readonly CancellationTokenSource lifetime = new();

    /// <summary>Cancelled when this descriptor is disposed; background work it owns observes it.</summary>
    internal CancellationToken Lifetime => lifetime.Token;

    private int pendingChangeSetWatcher;

    /// <summary>
    /// Claims the one watcher of this database's pending change set. False when a watcher already runs;
    /// see <see cref="Catalogs.SchemaReplicator"/>.
    /// </summary>
    internal bool TryStartPendingChangeSetWatcher() => Interlocked.CompareExchange(ref pendingChangeSetWatcher, 1, 0) == 0;

    /// <summary>Releases the claim of <see cref="TryStartPendingChangeSetWatcher"/>.</summary>
    internal void EndPendingChangeSetWatcher() => Volatile.Write(ref pendingChangeSetWatcher, 0);

    public DatabaseDescriptor(
        string id,
        string name,
        EmbeddedKahuna kahuna,
        KvTransactionsManager transactions,
        ConcurrentDictionary<string, AsyncLazy<TableDescriptor>> tableDescriptors,
        CamusDBOptions options,
        IReadOnlyList<DatabaseBranchAncestor>? ancestors = null,
        BranchSnapshotHoldGuard? snapshotProtection = null
    )
    {
        Options = options;
        Id = id;
        idUtf8 = Encoding.UTF8.GetBytes(id);
        _name = name;
        Kahuna = kahuna;
        Transactions = transactions;
        SchemaLease = new NodeSchemaLease(kahuna, id, name, logger: null);

        if (transactions is not null)
        {
            transactions.SchemaLease = SchemaLease;
            SchemaLease.KeepWhile = () => transactions.HasUnfinishedTransactions;
        }
        this.tableDescriptors = tableDescriptors;
        Ancestors = ancestors ?? [];
        SnapshotProtection = snapshotProtection;
        DdlGate = new SchemaDdlGate(this);
    }

    public void SetSchemaReplicationSubscription(IDisposable subscription)
    {
        ArgumentNullException.ThrowIfNull(subscription);

        IDisposable? previous = Interlocked.Exchange(ref schemaReplicationSubscription, subscription);
        previous?.Dispose();
    }

    public void Dispose()
    {
        // Not disposed: a background loop may still read the token after this point, and a cancelled
        // source holds nothing that needs releasing.
        lifetime.Cancel();

        IDisposable? subscription = Interlocked.Exchange(ref schemaReplicationSubscription, null);
        subscription?.Dispose();

        // So the schema leader does not wait for the lease of a database this node no longer serves.
        _ = SchemaLease.ReleaseAsync();

        // Cancel any outstanding range-lock heartbeat loops. Left running, each loop roots the
        // transactions manager and the Kahuna node it references, leaking the whole node.
        Transactions?.Dispose();

        // Release the cached bindings and the open tables now. The parser cache keeps the key of a
        // slot alive while its statement runs on another database, and a slot holds a table
        // descriptor with its table store and row-id cache. A statement that still runs here finds
        // no slot and binds again, and its next table open builds a new table descriptor.
        boundQueries.Clear();
        tableDescriptors.Clear();

        schema.Dispose();
        DdlGate?.Dispose();
        SystemSchemaSemaphore?.Dispose();
    }
}
