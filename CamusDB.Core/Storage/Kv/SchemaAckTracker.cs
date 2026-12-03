/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// How the schema-ack gate terminated.
/// </summary>
internal enum SchemaAckOutcome
{
    /// <summary>Every live node acked before the quorum backstop fired.</summary>
    FullConvergence,

    /// <summary>
    /// A quorum of live nodes acked within <c>quorumBackstopDelay</c>; one or more minority
    /// followers were still lagging but DDL is safe to proceed (the committed log is durable on
    /// the majority). This is the liveness path.
    /// </summary>
    QuorumBackstop,

    /// <summary>Neither full convergence nor quorum was reached before the gate timeout.</summary>
    Timeout,

    /// <summary>
    /// The gate gave up before its timeout: enough live nodes applied the version and hold a fence in
    /// the scope whose commits were all left without an outcome by their clients
    /// (<see cref="SchemaAckAnswer.Stalled"/>), so the gate cannot pass until such a client asks again
    /// or its session ends. The caller refuses as on a timeout, and holds nothing for the rest of it.
    /// </summary>
    Stalled,
}

/// <summary>
/// How one schema ack gate ended, and the live nodes that had not acknowledged in its scope when it did
/// (empty on full convergence).
/// </summary>
internal readonly record struct SchemaGateResult(SchemaAckOutcome Outcome, IReadOnlyList<string> Laggards)
{
    /// <summary>True when the gate passed, on every live node or on a majority.</summary>
    public bool Passed => Outcome is SchemaAckOutcome.FullConvergence or SchemaAckOutcome.QuorumBackstop;
}

/// <summary>
/// Tracks, per database and per node endpoint, the highest schema version each node has applied
/// ("acked"). This is the data behind the <b>two-version invariant</b>: a DDL proposer waits
/// via <see cref="WaitForAllLiveAsync"/> until every live node has acked the previous version
/// before proposing the next, so the cluster never spans more than two adjacent schema versions.
/// See the architecture documentation.
///
/// Live membership is sourced from Raft (<c>GetNodes()</c> + local endpoint) at query time,
/// not from a manual register set. This closes the gap where a deregistered-but-up node still
/// counted as live. A finite <c>liveNodeLease</c> additionally drops a live member from the gate
/// once its last ack is older than the lease (interim apply-derived liveness); the default lease
/// is infinite, so production blocks on every member until a real heartbeat is supplied.
///
/// <para>
/// <b>A record holds two facts.</b> The version the node applied, and the write-shape fences of the
/// node that still wait for commits in flight (<see cref="SchemaAckReport"/>). A gate names what it
/// needs with a <see cref="SchemaAckScope"/>: the proposal of the next version needs the applied
/// version only, and a reader of a table needs the fences that cover that table to have ended.
/// </para>
///
/// <para>
/// <b>Records arrive on two paths.</b> A node pushes its applied version after every apply
/// (<see cref="RecordApplied(string, string, SchemaAckReport)"/> through the ack transport), and the proposer pulls it from any
/// member it has no fresh record for while the gate waits (<c>SchemaAckProber</c>, which also
/// calls <see cref="RecordApplied(string, string, SchemaAckReport)"/>, or <see cref="RecordClosed"/> when the member answers that
/// it does not hold the database open). The tracker itself does not know which path a record came
/// from; the pull exists because the push alone leaves two holes the gate cannot see: a member
/// whose ack was lost or sent to a previous leader looks exactly like a member that never opened
/// the database, and both are skipped.
/// </para>
///
/// <para>
/// <b>Quorum backstop:</b> when <c>quorumBackstopDelay</c> is finite, the gate also accepts
/// once a majority (⌊N/2⌋+1) of live members have acked and the backstop delay has elapsed.
/// This bounds DDL latency to <c>quorumBackstopDelay</c> even when minority followers are slow
/// or unreachable — the committed Raft log already guarantees durability on the majority, so DDL
/// is safe to proceed. See <see cref="SchemaAckOutcome"/> and
///
/// </para>
///
/// <para>
/// <b>A gate that cannot pass gives up at once.</b> A node marks a fence as stalled when every commit it
/// waits for was left without an outcome by its client (<see cref="SchemaWriteFence.Stalled"/>). Such a
/// commit can stay for as long as its session can live. When the nodes that block a gate only through
/// such fences are enough to keep it from passing, <see cref="WaitForAllLiveAsync"/> answers
/// <see cref="SchemaAckOutcome.Stalled"/> and does not wait out its timeout. When the other nodes are a
/// majority and all acked, a gate with the quorum backstop passes on them without the backstop delay.
/// The caller often holds the DDL lock of the database, and every other schema change waits behind it.
/// </para>
/// </summary>
internal sealed class SchemaAckTracker
{
    // One entry per database, each carrying its own lock. A single tracker-wide lock would make DDL on
    // one database contend with DDL on every other — and the gate below is held for as long as a
    // cluster takes to converge, so that contention is measured in round-trips, not instructions.
    private readonly ConcurrentDictionary<string, DatabaseAcks> databases = new(StringComparer.Ordinal);

    /// <summary>
    /// Records that <paramref name="node"/> applied <paramref name="schemaVersion"/> with no fence that
    /// waits. This is the whole report of a node that predates <see cref="SchemaAckReport"/>.
    /// </summary>
    public void RecordApplied(string database, string node, long schemaVersion)
        => RecordApplied(database, node, SchemaAckReport.Settled(schemaVersion));

    /// <summary>
    /// Records a report of <paramref name="node"/>, merged with the one already held so that an older
    /// report arriving late changes nothing (<see cref="SchemaAckReport.Merge"/>).
    /// </summary>
    public void RecordApplied(string database, string node, SchemaAckReport report)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(database);
        ArgumentException.ThrowIfNullOrWhiteSpace(node);
        ArgumentNullException.ThrowIfNull(report.UnsettledFences);

        DatabaseAcks acks = databases.GetOrAdd(database, _ => new DatabaseAcks());

        lock (acks.Sync)
        {
            SchemaAckReport merged = acks.Nodes.TryGetValue(node, out NodeAck existing)
                ? SchemaAckReport.Merge(existing.Report, report)
                : report;

            // Always refresh LastSeen — every RecordApplied (even an idempotent re-apply of the
            // same version) is a liveness signal for the interim lease. A real heartbeat replaces
            // this apply-derived signal when one is available.
            acks.Nodes[node] = new NodeAck(merged, DateTime.UtcNow);
        }

        // Outside the lock: waking a waiter must not run continuations while this database's lock is
        // held. Signalled on every record, not only on a version advance — a refreshed LastSeen can
        // change a lease-expiry verdict too, and a waiter that wakes needlessly simply re-evaluates.
        acks.SignalAck();
    }

    /// <summary>
    /// How long the gate may sleep without being woken by an ack.
    ///
    /// <para>Acks wake it immediately, so this is <b>not</b> the convergence latency — it is the
    /// resolution at which the two conditions that change with no ack behind them are re-examined:
    /// a live member's lease expiring, and cluster membership changing. Both are states rather than
    /// events, so nothing can signal them; they have to be looked at. The fixed deadlines
    /// (the quorum backstop, the overall timeout) are not polled — the sleep is shortened to land
    /// exactly on whichever comes first.</para>
    /// </summary>
    private static readonly TimeSpan LivenessRecheckInterval = TimeSpan.FromMilliseconds(250);

    /// <summary>The shortest sleep of the gate: the resolution of <see cref="Task.Delay(TimeSpan)"/>.</summary>
    private static readonly TimeSpan MinimumSleep = TimeSpan.FromMilliseconds(1);

    /// <summary>
    /// Waits until every endpoint returned by <paramref name="getLiveMembers"/> has acked
    /// <paramref name="schemaVersion"/> (full convergence), OR — when
    /// <paramref name="quorumBackstopDelay"/> is finite — until a majority (⌊N/2⌋+1) of those
    /// members has acked and the backstop delay has elapsed (quorum backstop).
    ///
    /// <para><b>Woken by acks, not by polling.</b> Each iteration captures the database's ack signal
    /// <em>before</em> evaluating the condition, so an ack that lands during evaluation completes the
    /// captured signal and the next wait returns immediately — the ordering is what makes a lost
    /// wake-up impossible. A coarse timer still runs alongside it for the conditions no ack announces
    /// (see <see cref="LivenessRecheckInterval"/>); replacing the poll with a pure signal would hang a
    /// gate whose only remaining blocker is a silent node whose lease is about to expire.</para>
    ///
    /// <para>The entry is re-resolved every iteration rather than captured once, so a database whose
    /// state is forgotten and rebuilt underneath an in-flight gate is picked up rather than waited on
    /// forever. Between the two there is no entry and so no signal: the gate sleeps on the timer alone
    /// and sees the rebuilt entry within <see cref="LivenessRecheckInterval"/>.</para>
    /// </summary>
    /// <param name="quorumBackstopDelay">
    /// How long to wait for full convergence before accepting quorum. Pass
    /// <see cref="Timeout.InfiniteTimeSpan"/> to keep the original strict behaviour (every node
    /// must ack; no quorum shortcut).
    /// </param>
    /// <param name="scope">
    /// What counts as an ack of <paramref name="schemaVersion"/>. The default is the strictest scope:
    /// the node applied the version and none of its fences at or below it waits.
    /// </param>
    /// <param name="getMustAnswer">
    /// The members, among those of <paramref name="getLiveMembers"/>, that block the gate while this
    /// tracker holds no record of them. A member with no record is otherwise taken as not holding the
    /// database open. The caller names here the nodes it cannot reach and whose schema lease it does
    /// not hold: such a node may still be running statements.
    /// </param>
    public async Task<SchemaAckOutcome> WaitForAllLiveAsync(
        string database,
        long schemaVersion,
        TimeSpan timeout,
        Func<IReadOnlyCollection<string>> getLiveMembers,
        TimeSpan liveNodeLease,
        TimeSpan quorumBackstopDelay,
        CancellationToken cancellationToken,
        SchemaAckScope scope = default,
        Func<IReadOnlyCollection<string>>? getMustAnswer = null
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(database);
        ArgumentNullException.ThrowIfNull(getLiveMembers);

        DateTime deadline = DateTime.UtcNow.Add(timeout);

        bool backstopEnabled = quorumBackstopDelay != Timeout.InfiniteTimeSpan;
        DateTime backstopDeadline = backstopEnabled
            ? DateTime.UtcNow.Add(quorumBackstopDelay)
            : DateTime.MaxValue;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // Captured BEFORE the condition is evaluated. An ack recorded after the evaluation but
            // before the await completes this task, so the wait returns at once and re-evaluates.
            // Capturing it afterwards would drop exactly that ack and sleep through it.
            databases.TryGetValue(database, out DatabaseAcks? acks);
            // Null while the database has no entry: there is no signal to capture, only the timer.
            Task? ackArrived = acks?.AckArrived;

            IReadOnlyCollection<string> liveMembers = getLiveMembers();
            IReadOnlyCollection<string>? mustAnswer = getMustAnswer?.Invoke();
            DateTime now = DateTime.UtcNow;

            if (acks is null)
            {
                if (HasEveryLiveNodeAcked(null, schemaVersion, scope, liveMembers, liveNodeLease, now, mustAnswer))
                    return SchemaAckOutcome.FullConvergence;

                if (backstopEnabled && now >= backstopDeadline &&
                    HasQuorumAcked(null, schemaVersion, scope, liveMembers, liveNodeLease, now))
                    return SchemaAckOutcome.QuorumBackstop;
            }
            else
            {
                lock (acks.Sync)
                {
                    if (HasEveryLiveNodeAcked(acks, schemaVersion, scope, liveMembers, liveNodeLease, now, mustAnswer))
                        return SchemaAckOutcome.FullConvergence;

                    if (backstopEnabled && now >= backstopDeadline &&
                        HasQuorumAcked(acks, schemaVersion, scope, liveMembers, liveNodeLease, now))
                        return SchemaAckOutcome.QuorumBackstop;

                    if (DecideWhileStalled(acks, schemaVersion, scope, liveMembers, liveNodeLease, now, backstopEnabled) is { } decided)
                        return decided;
                }
            }

            if (now >= deadline)
                return SchemaAckOutcome.Timeout;

            // Sleep until the next thing that could change the answer: an ack (signalled), the
            // liveness re-check, or whichever fixed deadline comes first.
            TimeSpan delay = deadline - now;

            if (backstopEnabled && now < backstopDeadline && backstopDeadline - now < delay)
                delay = backstopDeadline - now;

            if (LivenessRecheckInterval < delay)
                delay = LivenessRecheckInterval;

            // Task.Delay drops the fraction of a millisecond, so a shorter wait would not wait at all and
            // the loop would run without a pause through the last part of the time to a deadline.
            if (delay < MinimumSleep)
                delay = MinimumSleep;

            // A no-op when the ack signal wins the race; the delay task is abandoned to the timer queue
            // either way, which is why the interval is coarse rather than 25 ms.
            Task recheck = Task.Delay(delay, cancellationToken);

            // Every wait must include a task that is still pending. A completed stand-in for the missing
            // signal would end each wait at once, and the loop would run without a pause until its
            // deadline, leaving one timer behind per iteration.
            await Task.WhenAny(ackArrived ?? recheck, recheck).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Drops the record of one node for one database, because that node answered that it does not
    /// hold the database open. A record outlives the open it describes whenever the node closes or
    /// evicts the database without the proposer hearing of it; a gate that kept it would wait for an
    /// ack from a node that has no schema to apply, until the quorum backstop or the timeout. The
    /// waiters are woken so a gate blocked on exactly this node re-evaluates at once.
    /// </summary>
    public void RecordClosed(string database, string node)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(database);
        ArgumentException.ThrowIfNullOrWhiteSpace(node);

        if (!databases.TryGetValue(database, out DatabaseAcks? acks))
            return;

        bool removed;
        lock (acks.Sync)
            removed = acks.Nodes.Remove(node);

        if (removed)
            acks.SignalAck();
    }

    /// <summary>
    /// Drops all ack state for a database this node is no longer holding open.
    ///
    /// <para>The map is keyed by database and only ever grows: every database that has had a single
    /// DDL applied here keeps an entry, with one node-ack record per cluster member, for the life of
    /// the process. On a node that has served thousands of databases that is pure residue, so the
    /// entry is released when the descriptor is.</para>
    ///
    /// <para>Safe to forget because the state is a cache of progress, not a source of truth: reopening
    /// the database re-records this node's applied version (see
    /// <c>EmbeddedKahuna.RecordAndPublishSchemaApplied</c>, called from schema-replicator
    /// registration), and a DDL gate consults live Raft membership for who must ack. Forgetting a
    /// database with a gate in flight makes that gate wait for acks to be re-reported, up to its
    /// timeout. Eviction never runs while DDL is in flight for that reason. An explicit close does not
    /// check, so a gate must stay cheap while its database has no entry.</para>
    /// </summary>
    public void Forget(string database)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(database);

        if (databases.TryRemove(database, out DatabaseAcks? removed))
        {
            // Wake anything waiting on the entry that was just detached. Its waiters hold a signal
            // belonging to an object no future ack will ever touch, so without this they would sit
            // until the liveness re-check rather than immediately re-resolving the live entry.
            removed.SignalAck();
        }
    }

    private static bool HasEveryLiveNodeAcked(
        DatabaseAcks? acks,
        long schemaVersion,
        SchemaAckScope scope,
        IReadOnlyCollection<string> liveMembers,
        TimeSpan liveNodeLease,
        DateTime now,
        IReadOnlyCollection<string>? mustAnswer = null)
    {
        // A finite lease lets a live Raft member that has gone silent (no ack within the lease)
        // be treated as down, so it stops blocking the gate. The default lease is infinite, so
        // production keeps the strict "wait for every member" behaviour until a real heartbeat is
        // supplied; only an explicit finite lease (tests / operators accepting the limitation)
        // activates apply-derived expiry.
        bool leaseFinite = liveNodeLease != Timeout.InfiniteTimeSpan;

        foreach (string node in liveMembers)
        {
            if (acks is null || !acks.Nodes.TryGetValue(node, out NodeAck ack))
            {
                // A node with no ack record for this database is taken as not holding it open.
                // That reading is only as good as the records: a node whose ack was lost, or went
                // to a previous leader, has no record either. The proposer therefore asks every
                // live member it holds no record for before and while this gate runs
                // (SchemaAckProber); a member that answers with a version gets a record here and
                // is waited for, and one that answers "not open" is genuinely skippable. A member
                // that does not answer is skipped as before, with Raft liveness as the only guard.
                // When a skipped node does open, it loads the durable checkpoint the proposer
                // persisted, and the freshness probes (open-time, miss-triggered, periodic sweep)
                // repair the case where the checkpoint had not yet landed at load time — the
                // committed delta itself is delivered only to registered subscribers, so an
                // unopened node never receives it. See SchemaFreshnessReconciler.
                // - schemaVersion == 0: the cluster is at version 0 (pre-first-DDL); all nodes
                //   are implicitly at 0 even without a record — gate must not block.
                // - acks != null: at least one node has opened the database and recorded an ack,
                //   so the node in question is taken as not holding it open — skip it.
                // - acks == null && schemaVersion > 0: shouldn't happen in normal operation (the
                //   proposing leader always acks before calling the gate), but return false as a
                //   conservative fallback so we don't silently pass a corrupted state.
                // - mustAnswer: the caller cannot reach the node and does not hold its schema lease, so the
                //   node may still be running statements with the schema it has. It blocks.
                if (mustAnswer is not null && mustAnswer.Contains(node))
                    return false;

                if (schemaVersion == 0 || acks is not null)
                    continue;
                return false;
            }

            if (ack.Report.Satisfies(schemaVersion, scope))
                continue; // acked the target version in the scope asked for.

            // Behind: keep blocking while the member still looks alive (acked within the lease).
            // If it has been silent longer than the lease, presume it down and don't block on it.
            if (leaseFinite && now - ack.LastSeen > liveNodeLease)
                continue;

            return false;
        }

        return true;
    }

    /// <summary>
    /// The outcome of a gate that has stalled members, when waiting longer cannot change it; null when
    /// the gate has none or must go on waiting. A stalled member applied <paramref name="schemaVersion"/>
    /// and blocks only through fences whose commits were all left without an outcome
    /// (<see cref="SchemaAckAnswer.Stalled"/>).
    ///
    /// <list type="bullet">
    /// <item>Without the quorum backstop the gate needs every live member, so one stalled member is
    /// enough: <see cref="SchemaAckOutcome.Stalled"/>.</item>
    /// <item>With the backstop the gate can pass on a majority. When the other members are fewer than
    /// a majority, it cannot: <see cref="SchemaAckOutcome.Stalled"/>.</item>
    /// <item>With the backstop, when every other member acked and they are a majority, the backstop
    /// delay has nobody left to wait for: <see cref="SchemaAckOutcome.QuorumBackstop"/> now.</item>
    /// </list>
    ///
    /// <para>A stalled member whose lease ran out does not count: the gate takes it as down and does
    /// not wait for it.</para>
    /// </summary>
    private static SchemaAckOutcome? DecideWhileStalled(
        DatabaseAcks acks,
        long schemaVersion,
        SchemaAckScope scope,
        IReadOnlyCollection<string> liveMembers,
        TimeSpan liveNodeLease,
        DateTime now,
        bool backstopEnabled)
    {
        if (scope.Kind == SchemaAckScopeKind.Applied)
            return null;

        bool leaseFinite = liveNodeLease != Timeout.InfiniteTimeSpan;
        int stalled = 0;
        int acked = 0;

        foreach (string node in liveMembers)
        {
            if (!acks.Nodes.TryGetValue(node, out NodeAck ack))
                continue;

            if (leaseFinite && now - ack.LastSeen > liveNodeLease)
                continue;

            switch (ack.Report.Evaluate(schemaVersion, scope))
            {
                case SchemaAckAnswer.Stalled:
                    stalled++;
                    break;

                case SchemaAckAnswer.Acked:
                    acked++;
                    break;
            }
        }

        if (stalled == 0)
            return null;

        if (!backstopEnabled)
            return SchemaAckOutcome.Stalled;

        int quorum = liveMembers.Count / 2 + 1;

        if (liveMembers.Count - stalled < quorum)
            return SchemaAckOutcome.Stalled;

        return acked >= quorum && acked + stalled == liveMembers.Count ? SchemaAckOutcome.QuorumBackstop : null;
    }

    /// <summary>
    /// Returns true when a majority (⌊N/2⌋+1) of <paramref name="liveMembers"/> have explicitly
    /// acked <paramref name="schemaVersion"/>. A node with no ack record at all is not counted as
    /// having acked — the backstop requires positive evidence of apply, not just absence of a
    /// blocking record. Nodes whose lease has expired are treated as not-acked so the backstop
    /// cannot be gamed by a disconnected node's stale record.
    /// </summary>
    private static bool HasQuorumAcked(
        DatabaseAcks? acks,
        long schemaVersion,
        SchemaAckScope scope,
        IReadOnlyCollection<string> liveMembers,
        TimeSpan liveNodeLease,
        DateTime now)
    {
        int quorum = liveMembers.Count / 2 + 1;

        if (acks is null)
        {
            // No records at all. Only satisfied if schemaVersion == 0 and every node implicitly
            // counts — but schemaVersion 0 is handled by HasEveryLiveNodeAcked before the backstop
            // fires, so this case should not arise in practice.
            return schemaVersion == 0 && liveMembers.Count >= quorum;
        }

        bool leaseFinite = liveNodeLease != Timeout.InfiniteTimeSpan;
        int ackedCount = 0;

        foreach (string node in liveMembers)
        {
            if (!acks.Nodes.TryGetValue(node, out NodeAck ack))
                continue; // no record → not acked

            if (leaseFinite && now - ack.LastSeen > liveNodeLease)
                continue; // lease expired → treat as not acked for quorum

            if (ack.Report.Satisfies(schemaVersion, scope))
                ackedCount++;
        }

        return ackedCount >= quorum;
    }

    /// <summary>
    /// Returns the endpoints in <paramref name="liveMembers"/> that have <b>not</b> acked
    /// <paramref name="schemaVersion"/> in <paramref name="scope"/> — i.e. no ack record at all, a
    /// recorded version still behind the target, or a fence in the scope that still waits. Used to name the laggards in the quorum-backstop / timeout warnings.
    /// Lease expiry is intentionally ignored here: this answers "who is behind?", which
    /// is exactly the set an operator wants named, independent of whether they are also presumed
    /// dead. A best-effort snapshot — a node may catch up between this call and the log line.
    /// </summary>
    public IReadOnlyList<string> GetLaggingNodes(
        string database,
        long schemaVersion,
        IReadOnlyCollection<string> liveMembers,
        SchemaAckScope scope = default)
    {
        List<string> lagging = [];

        if (!databases.TryGetValue(database, out DatabaseAcks? acks))
            return [.. liveMembers]; // nothing recorded: every member is behind

        lock (acks.Sync)
        {
            foreach (string node in liveMembers)
            {
                if (acks.Nodes.TryGetValue(node, out NodeAck ack) && ack.Report.Satisfies(schemaVersion, scope))
                    continue; // acked the target version or newer

                lagging.Add(node);
            }
        }

        return lagging;
    }

    /// <summary>
    /// The highest schema version <paramref name="node"/> reported as applied for <paramref name="database"/>
    /// on this tracker, or null when it never reported anything here. Read for the local node it
    /// answers a peer's pull probe: the local record is written when the database is registered for
    /// schema apply and dropped when it is closed or evicted, so "no record" means "not open here".
    /// Read for a remote node it is a test seam: the gate alone cannot show that an ack from a node
    /// outside the schema partition's replica set reached the leader.
    /// </summary>
    public long? TryGetAckedVersion(string database, string node)
    {
        if (!databases.TryGetValue(database, out DatabaseAcks? acks))
            return null;

        lock (acks.Sync)
            return acks.Nodes.TryGetValue(node, out NodeAck ack) ? ack.Report.AppliedVersion : null;
    }

    /// <summary>
    /// The report this tracker holds for <paramref name="node"/>, or null when it holds none. Read for
    /// the local node it is the answer to a peer's pull probe, fences included.
    /// </summary>
    public SchemaAckReport? TryGetReport(string database, string node)
    {
        if (!databases.TryGetValue(database, out DatabaseAcks? acks))
            return null;

        lock (acks.Sync)
            return acks.Nodes.TryGetValue(node, out NodeAck ack) ? ack.Report : null;
    }

    private readonly record struct NodeAck(SchemaAckReport Report, DateTime LastSeen);

    /// <summary>
    /// One database's ack records, the lock that guards them, and the signal that wakes its waiters.
    ///
    /// <para>The lock is per database precisely so that a DDL gate on one database — which is held
    /// open for as long as the cluster takes to converge — cannot delay an unrelated database's
    /// DDL.</para>
    /// </summary>
    private sealed class DatabaseAcks
    {
        public object Sync { get; } = new();

        public Dictionary<string, NodeAck> Nodes { get; } = new(StringComparer.Ordinal);

        // Completed (and replaced) on every recorded ack. Waiters capture it before testing their
        // condition, so an ack landing mid-test still wakes them. RunContinuationsAsynchronously
        // keeps a waiter's continuation off the thread that recorded the ack — that thread is on the
        // schema-apply path and must not be handed someone else's gate evaluation.
        private TaskCompletionSource ackSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task AckArrived => Volatile.Read(ref ackSignal).Task;

        /// <summary>
        /// Releases every current waiter and arms a fresh signal for the next round. The swap happens
        /// before the completion so a waiter that wakes and immediately re-captures gets the new
        /// signal rather than one that has already fired.
        /// </summary>
        public void SignalAck()
        {
            TaskCompletionSource previous = Interlocked.Exchange(
                ref ackSignal, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));

            previous.TrySetResult();
        }
    }
}
