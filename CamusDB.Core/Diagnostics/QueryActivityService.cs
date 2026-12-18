/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Globalization;
using CamusDB.Core.Auth;
using Kahuna;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;

namespace CamusDB.Core.Diagnostics;

/// <summary>
/// Answers the activity statements: <c>SHOW [CLUSTER] QUERIES</c>, <c>SHOW [CLUSTER]
/// CONNECTIONS</c>, <c>SHOW [CLUSTER] TRANSACTIONS</c>, <c>CANCEL QUERY</c> and <c>KILL
/// TRANSACTION</c>. The node-local forms read <see cref="QueryActivityRegistry"/> and the host's
/// <see cref="ITransactionActivitySource"/> directly; the cluster forms add the rows of every peer,
/// gathered through <see cref="IClusterActivityTransport"/>.
///
/// <para>It also gathers two values that each node has one of: its index counters, for <c>SHOW CLUSTER
/// INDEX USAGE</c>, and its disk, CPU and memory, for the dashboard. Every cluster read goes through
/// <see cref="AskPeersAsync"/>, so one timeout and one limit cover all of them.</para>
///
/// <para><b>A peer that fails does not fail the statement.</b> Each peer call has its own timeout
/// (<see cref="CamusDBOptions.ClusterActivityPeerTimeoutMs"/>), the calls run in parallel, and a peer
/// that fails or does not answer in time gives one row that names it and carries the error. An
/// operator runs these statements most often while something is wrong, and a list that fails
/// because one node is down fails exactly then.</para>
///
/// <para><b>Membership is Raft's view at the moment of the statement.</b> A node that joined a
/// moment ago may be missing and a node that left may still be asked; the second case gives an error
/// row, not a wrong answer.</para>
/// </summary>
public sealed class QueryActivityService
{
    private readonly QueryActivityRegistry registry;

    private readonly IClusterActivityTransport? transport;

    private readonly Func<IReadOnlyList<string>> peers;

    private readonly IndexUsageRegistry indexUsage;

    private CamusDBOptions options;

    /// <summary>Cluster fan-outs running now, for <see cref="CamusDBOptions.ClusterActivityMaxConcurrentFanOuts"/>.</summary>
    private int fanOutsInFlight;

    /// <summary>The host's open explicit transactions, or null on an engine with no host.</summary>
    private ITransactionActivitySource? transactions;

    /// <summary>Reads this node's disk, CPU and memory, or null on an engine whose host does not measure them.</summary>
    private Func<NodeStats>? nodeStats;

    /// <summary>The storage sessions this node holds, for the ones whose client node is gone; null on an engine
    /// with no storage node.</summary>
    private SessionSource? storageSessions;

    /// <summary>The node's Kahuna and the name of a database by its id, set together.</summary>
    private sealed record SessionSource(IKahuna Kahuna, Func<string, string?> DatabaseNameOfId);

    /// <param name="registry">This node's running statements and connections.</param>
    /// <param name="transport">The channel to peers, or null on an engine that has none.</param>
    /// <param name="peers">
    /// Returns the Raft endpoints of the other cluster members, not including this node. Returns an
    /// empty list in standalone mode, where Raft's node list holds only quorum witnesses.
    /// </param>
    /// <param name="indexUsage">This node's index counters.</param>
    /// <param name="options">The configuration snapshot in force when the engine is built.</param>
    public QueryActivityService(
        QueryActivityRegistry registry,
        IClusterActivityTransport? transport,
        Func<IReadOnlyList<string>> peers,
        IndexUsageRegistry indexUsage,
        CamusDBOptions options)
    {
        this.registry = registry;
        this.transport = transport;
        this.peers = peers;
        this.indexUsage = indexUsage;
        this.options = options;
    }

    /// <summary>This node's registry.</summary>
    public QueryActivityRegistry Registry => registry;

    internal void ApplyOptions(CamusDBOptions next) => options = next;

    /// <summary>
    /// Connects the host's registry of open explicit transactions, which <c>SHOW TRANSACTIONS</c> lists
    /// and <c>KILL TRANSACTION</c> acts on. The host builds its registry after the engine, because the
    /// registry needs the engine, so it attaches itself here instead of being passed to the constructor.
    /// One source per engine: a second call replaces the first.
    /// </summary>
    public void AttachTransactions(ITransactionActivitySource source) => Volatile.Write(ref transactions, source);

    /// <summary>
    /// Connects the host's reader of disk, CPU and memory. <see cref="NodeStatsCollector"/> needs the
    /// engine, so it is built after it and attaches itself here, as the transactions do. One reader per
    /// engine: a second call replaces the first.
    /// </summary>
    public void AttachNodeStats(Func<NodeStats> collect) => Volatile.Write(ref nodeStats, collect);

    /// <summary>
    /// Lets <c>SHOW TRANSACTIONS</c> list, and <c>KILL TRANSACTION</c> end, the storage sessions this node holds
    /// whose client node stopped renewing them (see <see cref="IsWithoutClient"/>). Such a session belongs to a
    /// transaction that another node ran and that node crashed or was cut off, so no host lists it, and until its
    /// lease runs out its locks block every writer of its rows. <paramref name="databaseNameOfId"/> names the
    /// database of a session from the id in its coordinator key, or returns null.
    /// </summary>
    public void AttachStorageSessions(IKahuna kahuna, Func<string, string?> databaseNameOfId) =>
        Volatile.Write(ref storageSessions, new SessionSource(kahuna, databaseNameOfId));

    /// <summary>
    /// The index counters of every member for one database, or for one table of it: this node's first,
    /// then one entry per peer. A standalone node gives its own entry only.
    ///
    /// <para>The caller must have checked that its user may read them. The peers answer without a
    /// viewer.</para>
    /// </summary>
    public async Task<List<NodeAnswer<NodeIndexUsage>>> GatherIndexUsageAsync(string databaseId, string? tableId, CancellationToken cancellationToken)
        => await GatherAsync(
            () => LocalIndexUsage(databaseId, tableId),
            (channel, target, token) => channel.GetIndexUsageAsync(target, databaseId, tableId, token),
            cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// The disk, CPU and memory of every member: this node's first, then one entry per peer. The caller
    /// must have checked its user with <see cref="NodeStatsCollector.EnsureAuthorized"/>. The peers do not
    /// check again, because the request carries no privileges.
    /// </summary>
    public async Task<List<NodeAnswer<NodeStats>>> GatherNodeStatsAsync(CancellationToken cancellationToken)
        => await GatherAsync(
            LocalNodeStats,
            static (channel, target, token) => channel.GetNodeStatsAsync(target, token),
            cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// The statements of each schema edition on this node; see <see cref="Catalogs.Editions.EditionUseRegistry"/>.
    /// The statement entry points count into it.
    /// </summary>
    internal Catalogs.Editions.EditionUseRegistry EditionUse { get; } = new();

    /// <summary>This node's own counts of edition use for a database. Opens no database.</summary>
    public Catalogs.Editions.NodeEditionUse LocalEditionUse(string databaseId) => EditionUse.Snapshot(databaseId);

    /// <summary>
    /// The edition use of every member for one database: this node's first, then one entry per peer. A standalone
    /// node gives its own entry only. A peer that does not answer gives an entry with an error, so a caller can tell
    /// "no use" from "not known".
    /// </summary>
    public async Task<List<NodeAnswer<Catalogs.Editions.NodeEditionUse>>> GatherEditionUseAsync(string databaseId, CancellationToken cancellationToken)
        => await GatherAsync(
            () => LocalEditionUse(databaseId),
            (channel, target, token) => channel.GetEditionUseAsync(target, databaseId, token),
            cancellationToken).ConfigureAwait(false);

    /// <summary>This node's own index counters. Opens no database. See <see cref="IndexUsageRegistry.Snapshot"/>.</summary>
    public NodeIndexUsage LocalIndexUsage(string databaseId, string? tableId) => indexUsage.Snapshot(databaseId, tableId);

    /// <summary>This node's own disk, CPU and memory.</summary>
    /// <exception cref="CamusDBException">The host of this engine does not measure them.</exception>
    public NodeStats LocalNodeStats()
        => Volatile.Read(ref nodeStats)?.Invoke()
            ?? throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "This node does not measure its resources");

    /// <summary>
    /// This node's answer and one answer per peer. Both kinds of failure become an entry with an error:
    /// a peer that did not answer, and this node when it cannot read its own value.
    /// </summary>
    private async Task<List<NodeAnswer<T>>> GatherAsync<T>(
        Func<T> local,
        Func<IClusterActivityTransport, string, CancellationToken, Task<T>> ask,
        CancellationToken cancellationToken) where T : class
    {
        List<NodeAnswer<T>> answers = [];

        try
        {
            answers.Add(new NodeAnswer<T>(registry.NodeLabel, local(), Error: null));
        }
        catch (Exception exception)
        {
            answers.Add(new NodeAnswer<T>(registry.NodeLabel, Value: null, exception.Message));
        }

        answers.AddRange(await AskPeersAsync(
            async (channel, target, token) => new NodeAnswer<T>(target, await ask(channel, target, token).ConfigureAwait(false), Error: null),
            static (target, error) => new NodeAnswer<T>(target, Value: null, error),
            cancellationToken).ConfigureAwait(false));

        return answers;
    }

    /// <summary>
    /// The open explicit transactions <paramref name="viewer"/> may see, on this node or on every
    /// member, oldest first.
    /// </summary>
    public async Task<List<TransactionActivityRow>> ListTransactionsAsync(bool cluster, ActivityViewer viewer, CancellationToken cancellationToken)
    {
        List<TransactionActivityRow> rows = SnapshotTransactions(viewer);

        if (!cluster)
            return rows;

        List<TransactionActivityRow>[] fromPeers = await AskPeersAsync(
            (channel, target, token) => channel.ListTransactionsAsync(target, viewer, token),
            static (target, error) => [TransactionErrorRow(target, error)],
            cancellationToken).ConfigureAwait(false);

        foreach (List<TransactionActivityRow> peerRows in fromPeers)
            rows.AddRange(peerRows);

        rows.Sort(static (a, b) => a.StartedAt.CompareTo(b.StartedAt));
        return rows;
    }

    /// <summary>
    /// This node's open explicit transactions that <paramref name="viewer"/> may see, oldest first, and the storage
    /// sessions this node holds for a client node that is gone (<see cref="AddSessionsWithoutClient"/>).
    ///
    /// <para>The SQL text is redacted before it is cut, as for <c>SHOW QUERIES</c>.</para>
    /// </summary>
    private List<TransactionActivityRow> SnapshotTransactions(ActivityViewer viewer)
    {
        List<TransactionActivityRow> rows = [];

        AddHostTransactions(rows, viewer);
        AddSessionsWithoutClient(rows, viewer);

        rows.Sort(static (a, b) => a.StartedAt.CompareTo(b.StartedAt));
        return rows;
    }

    /// <summary>Adds the open explicit transactions of this node's host that <paramref name="viewer"/> may see.
    /// An engine with no host has none.</summary>
    private void AddHostTransactions(List<TransactionActivityRow> rows, ActivityViewer viewer)
    {
        ITransactionActivitySource? source = Volatile.Read(ref transactions);
        if (source is null)
            return;

        List<TrackedTransaction> tracked = [];
        source.Snapshot(tracked);
        if (tracked.Count == 0)
            return;

        int maxSql = Math.Max(1, options.QueryActivityMaxSqlLength);
        string node = registry.NodeLabel;
        string prefix = registry.IdPrefix;
        Dictionary<Kommander.Time.HLCTimestamp, QueryActivityEntry> running = registry.OldestStatementByTransaction();

        foreach (TrackedTransaction item in tracked)
        {
            Transactions.KvTransaction tx = item.Transaction;
            if (tx.Activity is not { } activity || !activity.VisibleTo(viewer))
                continue;

            string? sql = activity.LastSqlFor(viewer);
            if (sql is not null && sql.Length > maxSql)
                sql = sql[..maxSql];

            rows.Add(new TransactionActivityRow(
                TransactionIdOf(prefix, tx.ClientId),
                node,
                activity.Database,
                activity.OwnerName,
                activity.ClientAddress,
                activity.Transport,
                tx.IsolationLevel.ToString(),
                tx.Locking.ToString(),
                tx.TransactionMode.ToString(),
                tx.StartTime,
                item.AgeMs,
                item.IdleMs,
                item.State,
                running.GetValueOrDefault(tx.ClientId)?.Id,
                sql,
                tx.ModifiedKeyCount,
                tx.SchemaChanges is { HoldsDdlLock: true },
                Error: null));
        }
    }

    /// <summary>
    /// True when the session's client node stopped renewing it: it has a client lease, and it heard nothing from its
    /// client for half of it. A live client node renews every quarter of the lease, so this is two missed renewals.
    /// The node that holds the session rolls it back once the whole lease passes.
    /// </summary>
    internal static bool IsWithoutClient(TransactionSessionInfo session) =>
        session.ClientLeaseMs > 0 && session.MsSinceClientContact >= session.ClientLeaseMs / 2;

    /// <summary>
    /// Adds a row for each storage session this node holds whose client node is gone (<see cref="IsWithoutClient"/>).
    /// Such a session has no owner this node knows, so only a viewer who sees every transaction sees it. The row
    /// names the client node in <c>client_address</c>, has the state <see cref="TransactionActivityStates.NoClient"/>,
    /// and an id that names this node (<see cref="SessionIdOf"/>), so <c>KILL TRANSACTION</c> reaches it here.
    /// </summary>
    private void AddSessionsWithoutClient(List<TransactionActivityRow> rows, ActivityViewer viewer)
    {
        SessionSource? source = Volatile.Read(ref storageSessions);
        if (source is null || !viewer.CanSee(null, null))
            return;

        IReadOnlyList<TransactionSessionInfo> sessions = source.Kahuna.GetLocalTransactionSessions();
        if (sessions.Count == 0)
            return;

        long nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        string node = registry.NodeLabel;
        string prefix = registry.IdPrefix;

        foreach (TransactionSessionInfo session in sessions)
        {
            if (!IsWithoutClient(session))
                continue;

            long startedMs = session.TransactionId.L;
            string? database = DatabaseIdOfSession(session.CoordinatorKey) is { } databaseId
                ? source.DatabaseNameOfId(databaseId) ?? databaseId
                : null;

            rows.Add(new TransactionActivityRow(
                SessionIdOf(prefix, session.TransactionId),
                node,
                database ?? "",
                UserName: null,
                ClientAddress: session.ClientNode,
                Transport: "storage",
                Isolation: "unknown",
                Locking: "unknown",
                Mode: "unknown",
                DateTime.UnixEpoch.AddMilliseconds(startedMs),
                AgeMs: Math.Max(0, nowMs - startedMs),
                IdleMs: session.MsSinceClientContact,
                TransactionActivityStates.NoClient,
                QueryId: null,
                LastSql: null,
                ModifiedKeys: 0,
                HoldsDdlLock: false,
                Error: null));
        }
    }

    /// <summary>
    /// The database id inside the coordinator key of a session that a transaction anchored to its first table:
    /// <c>{dbId}:{tableId}|tx/{uniqueId}</c>, maybe behind Kahuna's pinned prefix <c>"\u0001p/{partition}/"</c>.
    /// Null for a key of another shape, such as the bare id of an eagerly started transaction.
    /// </summary>
    internal static string? DatabaseIdOfSession(string coordinatorKey)
    {
        int anchor = coordinatorKey.IndexOf(Storage.Kv.KvKeyBuilder.SessionSpaceSuffix + "/", StringComparison.Ordinal);
        if (anchor <= 0)
            return null;

        ReadOnlySpan<char> group = coordinatorKey.AsSpan(0, anchor);
        int slash = group.LastIndexOf('/');
        if (slash >= 0)
            group = group[(slash + 1)..];

        int colon = group.IndexOf(':');
        return colon > 0 ? group[..colon].ToString() : null;
    }

    /// <summary>
    /// The id <c>SHOW TRANSACTIONS</c> reports for a storage session with no client node:
    /// <c>{nodeTag}{instanceTag}-s{N}.{L}.{C}</c>, the session's transaction id behind the prefix of the node that
    /// holds it. The prefix routes a kill to that node as for a transaction id (<see cref="TransactionIdOf"/>).
    /// </summary>
    internal static string SessionIdOf(string prefix, Kommander.Time.HLCTimestamp sessionId)
        => string.Create(CultureInfo.InvariantCulture, $"{prefix}-s{sessionId.N}.{sessionId.L}.{sessionId.C}");

    /// <summary>The session's transaction id inside a session id, or false when the text is not shaped like one.</summary>
    internal static bool TryParseSessionId(string id, out Kommander.Time.HLCTimestamp sessionId)
    {
        sessionId = Kommander.Time.HLCTimestamp.Zero;

        int start = ActivityIdMinter.PrefixLength + 2;
        if (id.Length <= start || id[ActivityIdMinter.PrefixLength] != '-' || id[ActivityIdMinter.PrefixLength + 1] != 's')
            return false;

        ReadOnlySpan<char> rest = id.AsSpan(start);
        int first = rest.IndexOf('.');
        if (first <= 0)
            return false;

        ReadOnlySpan<char> tail = rest[(first + 1)..];
        int second = tail.IndexOf('.');
        if (second <= 0)
            return false;

        if (!int.TryParse(rest[..first], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out int n) ||
            !long.TryParse(tail[..second], NumberStyles.None, CultureInfo.InvariantCulture, out long l) ||
            !uint.TryParse(tail[(second + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out uint c))
            return false;

        sessionId = new Kommander.Time.HLCTimestamp(n, l, c);
        return true;
    }

    /// <summary>
    /// Rolls back the storage session this node holds with the id in <paramref name="id"/>, when it has no client
    /// node (<see cref="IsWithoutClient"/>) and <paramref name="viewer"/> sees every transaction. Only a superuser
    /// may end it: the session has no owner this node knows. A session that still has a client is not killed here;
    /// its transaction is listed, and killed, on its client node.
    /// </summary>
    private async Task<TransactionKillOutcome> KillSessionWithoutClientAsync(string id, ActivityViewer viewer)
    {
        SessionSource? source = Volatile.Read(ref storageSessions);
        if (source is null || !TryParseSessionId(id, out Kommander.Time.HLCTimestamp sessionId) || !viewer.CanSee(null, null))
            return TransactionKillOutcome.NotFound;

        TransactionSessionInfo? session = null;
        foreach (TransactionSessionInfo candidate in source.Kahuna.GetLocalTransactionSessions())
        {
            if (candidate.TransactionId == sessionId)
            {
                session = candidate;
                break;
            }
        }

        if (session is null || !IsWithoutClient(session))
            return TransactionKillOutcome.NotFound;

        if (!viewer.CanActOn(null, null))
            return viewer.MonitorsAll ? TransactionKillOutcome.NotPermitted : TransactionKillOutcome.NotFound;

        using CancellationTokenSource timeout = new(Math.Max(1, options.ClusterActivityPeerTimeoutMs / 2));

        KeyValueResponseType answer = await source.Kahuna
            .LocateAndRollbackTransaction(new TransactionHandle(sessionId, session.CoordinatorKey), timeout.Token)
            .ConfigureAwait(false);

        TransactionKillOutcome outcome = answer switch
        {
            KeyValueResponseType.RolledBack or KeyValueResponseType.Aborted or KeyValueResponseType.DoesNotExist => TransactionKillOutcome.Killed,
            KeyValueResponseType.Committed => TransactionKillOutcome.Committed,
            KeyValueResponseType.MustRetry => TransactionKillOutcome.Finalizing,
            _ => throw new CamusDBException(
                CamusDBErrorCodes.TransactionKillRollbackFailed,
                $"The rollback of storage session '{id}' answered {answer}; the session may still hold its locks until its lease runs out")
        };

        return outcome;
    }

    /// <summary>
    /// The id <c>SHOW TRANSACTIONS</c> reports and <c>KILL TRANSACTION</c> takes:
    /// <c>{nodeTag}{instanceTag}-t{L}.{C}</c>. The prefix names the owner node, so a kill sent to any
    /// node finds it, and the process start, so an id copied before a restart cannot kill a transaction
    /// of the new process whose handle happens to match.
    /// </summary>
    internal static string TransactionIdOf(string prefix, Kommander.Time.HLCTimestamp clientId)
        => string.Create(CultureInfo.InvariantCulture, $"{prefix}-t{clientId.L}.{clientId.C}");

    /// <summary>The client handle inside a transaction id, or false when the text is not shaped like one.</summary>
    internal static bool TryParseTransactionId(string transactionId, out long physical, out uint counter)
    {
        physical = 0;
        counter = 0;

        int start = ActivityIdMinter.PrefixLength + 2;
        if (transactionId.Length <= start || transactionId[ActivityIdMinter.PrefixLength] != '-' ||
            transactionId[ActivityIdMinter.PrefixLength + 1] != 't')
            return false;

        ReadOnlySpan<char> handle = transactionId.AsSpan(start);
        int dot = handle.IndexOf('.');
        if (dot <= 0)
            return false;

        return long.TryParse(handle[..dot], NumberStyles.None, CultureInfo.InvariantCulture, out physical) &&
               uint.TryParse(handle[(dot + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out counter);
    }

    /// <summary>
    /// Ends the open explicit transaction <paramref name="transactionId"/> on whichever member owns it,
    /// or raises. Returns normally when the transaction is rolled back, or was rolled back by another
    /// finalize before the kill.
    ///
    /// <para>The id names its owner as a query id does, and the routing is the same as
    /// <see cref="CancelAsync"/>. The owner waits for the rollback up to half of
    /// <see cref="CamusDBOptions.ClusterActivityPeerTimeoutMs"/>, so a forwarded kill gets its answer
    /// before the peer call times out.</para>
    /// </summary>
    /// <exception cref="CamusDBException">
    /// <see cref="CamusDBErrorCodes.TransactionNotFound"/>, <see cref="CamusDBErrorCodes.TransactionKillPending"/>,
    /// <see cref="CamusDBErrorCodes.TransactionAlreadyCompleted"/> when a commit won or a finalize owns
    /// the transaction, <see cref="CamusDBErrorCodes.TransactionOwnerUnreachable"/> when a peer that may
    /// own it did not answer, or <see cref="CamusDBErrorCodes.TransactionKillRollbackFailed"/> when the
    /// rollback failed.
    /// </exception>
    public async Task KillTransactionAsync(string transactionId, ActivityViewer viewer, TransactionKiller killedBy)
    {
        TransactionKillOutcome outcome = TransactionKillOutcome.NotFound;
        string? unreachable = null;

        if (registry.IsLocalId(transactionId))
        {
            outcome = await KillLocalTransactionAsync(transactionId, viewer, killedBy).ConfigureAwait(false);
        }
        else if (transport is not null && ActivityIdMinter.TryGetNodeTag(transactionId, out string tag))
        {
            foreach (string target in peers())
            {
                if (!string.Equals(ActivityIdMinter.NodeTagOf(target), tag, StringComparison.Ordinal))
                    continue;

                // Not linked to the caller: a kill that reached the owner must not be cut short there.
                using CancellationTokenSource timeout = new(options.ClusterActivityPeerTimeoutMs);

                try
                {
                    outcome = await transport.KillTransactionAsync(target, transactionId, viewer, killedBy, timeout.Token).ConfigureAwait(false);
                }
                catch (CamusDBException e) when (e.Code != CamusDBErrorCodes.InvalidInternalOperation)
                {
                    // The owner answered with the error of a rollback that failed. It is the answer.
                    throw;
                }
                catch (Exception)
                {
                    unreachable = target;
                    continue;
                }

                if (outcome != TransactionKillOutcome.NotFound)
                    break;
            }
        }

        switch (outcome)
        {
            case TransactionKillOutcome.Killed:
            case TransactionKillOutcome.RolledBack:
                return;

            case TransactionKillOutcome.Pending:
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionKillPending,
                    $"Transaction '{transactionId}' is killed: it runs no further statement and cannot commit. Its rollback has " +
                    "not ended yet: it waits for a running statement of the transaction, or is in progress, and it releases the " +
                    "locks when it ends; run the same KILL TRANSACTION to check");

            case TransactionKillOutcome.Committed:
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionAlreadyCompleted,
                    $"Transaction '{transactionId}' committed before the kill could end it");

            case TransactionKillOutcome.Finalizing:
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionAlreadyCompleted,
                    $"A commit or rollback owns transaction '{transactionId}', and its outcome is not known yet; a kill cannot end it");

            case TransactionKillOutcome.NotPermitted:
                throw new CamusDBException(
                    CamusDBErrorCodes.InsufficientPrivilege,
                    $"Transaction '{transactionId}' belongs to another user: MONITOR reads the activity lists, and only a superuser kills the transaction of another user");

            default:
                if (unreachable is not null)
                    throw new CamusDBException(
                        CamusDBErrorCodes.TransactionOwnerUnreachable,
                        $"Node '{unreachable}', which may own transaction '{transactionId}', did not answer; the transaction may still be open");

                throw new CamusDBException(CamusDBErrorCodes.TransactionNotFound, $"No open transaction has id '{transactionId}'");
        }
    }

    /// <summary>
    /// The node-local form of <see cref="KillTransactionAsync"/>, for an id this process minted. Called
    /// on the owner node, by the statement there or by a peer that forwarded the kill. It never asks
    /// another node.
    /// </summary>
    public async Task<TransactionKillOutcome> KillLocalTransactionAsync(string transactionId, ActivityViewer viewer, TransactionKiller killedBy)
    {
        if (registry.IsLocalId(transactionId) && TryParseSessionId(transactionId, out _))
            return await KillSessionWithoutClientAsync(transactionId, viewer).ConfigureAwait(false);

        ITransactionActivitySource? source = Volatile.Read(ref transactions);

        if (source is null || !registry.IsLocalId(transactionId) ||
            !TryParseTransactionId(transactionId, out long physical, out uint counter))
            return TransactionKillOutcome.NotFound;

        TimeSpan wait = TimeSpan.FromMilliseconds(Math.Max(1, options.ClusterActivityPeerTimeoutMs / 2));
        return await source.KillAsync(physical, counter, viewer, killedBy, wait).ConfigureAwait(false);
    }

    /// <summary>
    /// The running statements <paramref name="viewer"/> may see, on this node or on every member,
    /// oldest first.
    /// </summary>
    public async Task<List<QueryActivityRow>> ListQueriesAsync(bool cluster, ActivityViewer viewer, CancellationToken cancellationToken)
    {
        List<QueryActivityRow> rows = registry.SnapshotQueries(viewer);

        if (!cluster)
            return rows;

        List<QueryActivityRow>[] fromPeers = await AskPeersAsync(
            (channel, target, token) => channel.ListQueriesAsync(target, viewer, token),
            static (target, error) => [QueryErrorRow(target, error)],
            cancellationToken).ConfigureAwait(false);

        foreach (List<QueryActivityRow> peerRows in fromPeers)
            rows.AddRange(peerRows);

        // Error rows have no start time and sort first, where an operator sees them before the list.
        rows.Sort(static (a, b) => a.StartedAt.CompareTo(b.StartedAt));
        return rows;
    }

    /// <summary>
    /// The open connections <paramref name="viewer"/> may see, on this node or on every member,
    /// oldest first.
    /// </summary>
    public async Task<List<ConnectionActivityRow>> ListConnectionsAsync(bool cluster, ActivityViewer viewer, CancellationToken cancellationToken)
    {
        List<ConnectionActivityRow> rows = registry.SnapshotConnections(viewer);

        if (!cluster)
            return rows;

        List<ConnectionActivityRow>[] fromPeers = await AskPeersAsync(
            (channel, target, token) => channel.ListConnectionsAsync(target, viewer, token),
            static (target, error) => [ConnectionErrorRow(target, error)],
            cancellationToken).ConfigureAwait(false);

        foreach (List<ConnectionActivityRow> peerRows in fromPeers)
            rows.AddRange(peerRows);

        rows.Sort(static (a, b) => a.OpenedAt.CompareTo(b.OpenedAt));
        return rows;
    }

    /// <summary>
    /// Asks every peer the same question, in parallel and for one slot of the fan-out limit, and returns
    /// one answer per peer. Returns nothing, and takes no slot, when there is no peer.
    ///
    /// <para>A peer that fails, or that does not answer within
    /// <see cref="CamusDBOptions.ClusterActivityPeerTimeoutMs"/>, gives what <paramref name="failed"/>
    /// makes of its endpoint and the reason. Only a cancel by the caller ends the whole call.</para>
    /// </summary>
    private async Task<TAnswer[]> AskPeersAsync<TAnswer>(
        Func<IClusterActivityTransport, string, CancellationToken, Task<TAnswer>> ask,
        Func<string, string, TAnswer> failed,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<string> targets = peers();
        if (targets.Count == 0)
            return [];

        EnterFanOut();
        try
        {
            return await Task.WhenAll(
                targets.Select(target => AskPeerAsync(target, ask, failed, cancellationToken))).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref fanOutsInFlight);
        }
    }

    private async Task<TAnswer> AskPeerAsync<TAnswer>(
        string target,
        Func<IClusterActivityTransport, string, CancellationToken, Task<TAnswer>> ask,
        Func<string, string, TAnswer> failed,
        CancellationToken cancellationToken)
    {
        if (transport is null)
            return failed(target, "This node has no channel to its peers");

        using CancellationTokenSource timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(options.ClusterActivityPeerTimeoutMs);

        try
        {
            return await ask(transport, target, timeout.Token).ConfigureAwait(false);
        }
        catch (Exception exception) when (!cancellationToken.IsCancellationRequested)
        {
            return failed(target, Describe(exception, timeout.IsCancellationRequested));
        }
    }

    /// <summary>
    /// Takes one slot of <see cref="CamusDBOptions.ClusterActivityMaxConcurrentFanOuts"/>, or refuses
    /// with <see cref="CamusDBErrorCodes.ConcurrencyLimitExceeded"/>. One cluster statement asks every
    /// peer, so without a cap a flood of them multiplies internal traffic by the cluster size. Refusal,
    /// not a queue: a queue would hold the flood in memory and still send it. The caller,
    /// <see cref="AskPeersAsync"/>, must release the slot in a <c>finally</c> once the peers answered. The
    /// node-local forms and <see cref="CancelAsync"/> take no slot: they ask at most the owner of one id.
    /// </summary>
    private void EnterFanOut()
    {
        int limit = options.ClusterActivityMaxConcurrentFanOuts;
        int running = Interlocked.Increment(ref fanOutsInFlight);

        if (limit > 0 && running > limit)
        {
            Interlocked.Decrement(ref fanOutsInFlight);
            throw new CamusDBException(
                CamusDBErrorCodes.ConcurrencyLimitExceeded,
                $"This node already runs {limit} cluster activity statements, the most it allows at one time " +
                "(cluster_activity_max_concurrent_fan_outs). Retry later, or use the node-local form.");
        }
    }

    /// <summary>
    /// Cancels the statement <paramref name="queryId"/> on whichever member owns it, or raises.
    ///
    /// <para>The id names its owner: its first six characters are the tag of the owner's Raft
    /// endpoint. An id this process minted is cancelled here; any other id goes to the peers whose
    /// tag matches. Two members can share a tag, so each match is asked until one owns the id.</para>
    /// </summary>
    /// <exception cref="CamusDBException">
    /// <see cref="CamusDBErrorCodes.QueryNotFound"/>, <see cref="CamusDBErrorCodes.QueryNotCancellable"/>,
    /// or <see cref="CamusDBErrorCodes.QueryOwnerUnreachable"/> when a peer that may own the id did
    /// not answer.
    /// </exception>
    public async Task CancelAsync(string queryId, ActivityViewer viewer)
    {
        QueryCancelOutcome outcome = QueryCancelOutcome.NotFound;
        string? unreachable = null;

        if (registry.IsLocalId(queryId))
        {
            outcome = registry.TryCancel(queryId, viewer);
        }
        else if (transport is not null && ActivityIdMinter.TryGetNodeTag(queryId, out string tag))
        {
            foreach (string target in peers())
            {
                if (!string.Equals(ActivityIdMinter.NodeTagOf(target), tag, StringComparison.Ordinal))
                    continue;

                // The cancel itself must not be abandoned because the caller went away: the timeout
                // is its only bound.
                using CancellationTokenSource timeout = new(options.ClusterActivityPeerTimeoutMs);

                try
                {
                    outcome = await transport.CancelAsync(target, queryId, viewer, timeout.Token).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    unreachable = target;
                    continue;
                }

                if (outcome != QueryCancelOutcome.NotFound)
                    break;
            }
        }

        switch (outcome)
        {
            case QueryCancelOutcome.Cancelled:
                return;

            case QueryCancelOutcome.NotCancellable:
                throw new CamusDBException(
                    CamusDBErrorCodes.QueryNotCancellable,
                    $"Query '{queryId}' cannot be cancelled: it is a write or schema change, which a cancel cannot stop once it runs, or its parse has not ended yet");

            case QueryCancelOutcome.NotPermitted:
                throw new CamusDBException(
                    CamusDBErrorCodes.InsufficientPrivilege,
                    $"Query '{queryId}' belongs to another user: MONITOR reads the activity lists, and only a superuser cancels the query of another user");

            default:
                if (unreachable is not null)
                    throw new CamusDBException(
                        CamusDBErrorCodes.QueryOwnerUnreachable,
                        $"Node '{unreachable}', which may own query '{queryId}', did not answer; the query may still run");

                throw new CamusDBException(CamusDBErrorCodes.QueryNotFound, $"No running query has id '{queryId}'");
        }
    }

    private static TransactionActivityRow TransactionErrorRow(string node, string error)
        => new("", node, "", null, null, "", "", "", "", default, 0, 0, "", null, null, 0, false, error);

    private string Describe(Exception exception, bool timedOut)
        => timedOut
            ? $"No answer within {options.ClusterActivityPeerTimeoutMs} ms"
            : exception.Message;

    private static QueryActivityRow QueryErrorRow(string node, string error)
        => new("", node, null, null, "", null, "", null, null, "", "", default, 0, 0, false, false, "", error);

    private static ConnectionActivityRow ConnectionErrorRow(string node, string error)
        => new("", node, null, null, "", null, default, 0, 0, 0, 0, 0, error);
}
