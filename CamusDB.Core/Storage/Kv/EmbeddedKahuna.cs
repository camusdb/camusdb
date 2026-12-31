
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna;
using CamusDB.Core.Config.Models;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.Routing;
using Kommander;
using Kommander.Communication;
using Kommander.Communication.Grpc;
using Kommander.Discovery;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.Configuration;
using Kahuna.Server.Persistence.Pitr;
using Kommander.Data;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// Process-level handle to the embedded Kahuna KV engine.
///
/// Owns a single <see cref="EmbeddedKahunaNode"/> and exposes the <see cref="IKahuna"/>
/// interface so the rest of CamusDB (KvTableStore, transaction layer) can perform KV
/// operations without depending on the Kahuna bootstrap details.
///
/// One instance per CamusDB process. This class will replace <c>StorageManager</c> on
/// <c>DatabaseDescriptor</c> in Phase 4 of the Kahuna refactor.
/// </summary>
public sealed class EmbeddedKahuna : IAsyncDisposable
{
    private const string SchemaChangeLogType = "SchemaChange";

    /// <summary>
    /// Raft log type carrying replicated cluster-setting changes. A separate consumer log type on
    /// the same generic <c>OnReplicationReceived</c> hook the schema log rides — dispatch is by
    /// <see cref="RaftLog.LogType"/>, so the two never see each other's entries.
    /// </summary>
    private const string ClusterSettingsLogType = "ClusterSettings";

    /// <summary>
    /// Prefix whose hash selects the single Raft partition that carries every cluster-settings log
    /// entry, mirroring how <c>{db}/meta</c> selects a database's schema-log partition. One
    /// partition means Raft commit order totally orders concurrent changes, which is what makes two
    /// conflicting <c>SET</c>s converge identically on every node.
    /// </summary>
    private const string ClusterSettingsPrefix = "_system/settings";

    private readonly SchemaAckTracker schemaAcks = new();

    private ISchemaAckSender? schemaAckSender;

    private readonly EmbeddedKahunaNode node;

    // Null when the host supplied no logger factory (tests, the sandbox); every use is guarded.
    private readonly ILogger? logger;

    // True when this instance was constructed with an explicit IInterNodeCommunication (cluster mode).
    // False for standalone embedded nodes that use phantom EmbeddedRaftCommunication.Witnesses — those
    // witness nodes must not appear in the schema ack gate because they are never real schema participants.
    private readonly bool isClusterMode;

    private readonly Lock schemaSubscriptionsSync = new();
    private readonly List<SchemaApplySubscription> schemaSubscriptions = new();
    private ISchemaReplicationForwarder? schemaReplicationForwarder;

    // Late-subscriber buffer: WAL restore events (OnLogRestored / OnRestoreFinished) fire
    // during Raft.StartAsync() — before any OpenDatabase → RegisterSchemaApply call registers
    // a subscriber. To deliver those events to late subscribers, we buffer schema-log entries
    // per-partition until the first RegisterSchemaApply call for that partition consumes them.
    //
    // Correctness assumption: OnRestoreFinished fires synchronously within StartAsync so that
    // WaitForLeaderAsync (which follows StartAsync) returns only after all partitions are fully
    // restored. OpenDatabase is always called after WaitForLeaderAsync, so by the time
    // RegisterSchemaApply runs, _walRestoreCompletedPartitions already contains the partition.
    // If restore were ever made async-after-StartAsync, a subscriber registered mid-restore
    // would find alreadyCompleted==false, the already-buffered early entries would never replay,
    // and RestoreAsync's gap check would throw loudly rather than silently diverge.
    //
    // Drain-once invariant: _walRestoreDrainedSubscribers prevents a second open of the same
    // database from re-firing onRestoreFinished (and thus PersistFullSchemaCheckpointAsync) on
    // an already-current checkpoint. Without it alreadyCompleted stays true forever (the set is
    // never cleared), so every OpenDatabase would trigger a needless full re-persist.
    //
    // Keyed by (partition, database), NOT by partition alone: several databases hash their schema
    // logs onto one partition, and each must get its own replay of the buffered restore entries —
    // RestoreAsync skips the other databases' entries by id. A per-partition key let the first
    // database opened consume and discard the buffer, so every later database on that partition
    // silently lost its restore replay (and its post-replay checkpoint re-persist). For the same
    // reason the buffer itself is retained for the process lifetime instead of being removed on
    // the first drain; it holds only the schema-log tail of the startup WAL restore, which is
    // bounded by the WAL checkpoint anchor.
    //
    // Thread safety: all reads/writes protected by _walRestoreBufferLock.
    // Concurrency note: between buffer replay entries the schema semaphore is released, so a
    // live OnReplicationReceived delta could interleave. Both ApplyAsync and RestoreAsync are
    // idempotent for already-applied versions, so the worst-case outcome is a benign skip or
    // a loud "out of order" throw rather than silent corruption.
    private readonly Lock _walRestoreBufferLock = new();
    private readonly Dictionary<int, List<byte[]>> _walRestoreBuffer = new();
    private readonly HashSet<int> _walRestoreCompletedPartitions = new();
    private readonly HashSet<(int PartitionId, string DatabaseId)> _walRestoreDrainedSubscribers = new();

    // Stored so DisposeAsync can unregister them from Raft's event chains.
    private Func<int, RaftLog, Task<bool>>? _walRestoreLogHandler;
    private Action<int>? _walRestoreFinishedHandler;

    // Settings-log twin of the schema WAL-restore buffer above, deliberately its own structures
    // rather than a rekeying of the schema buffer: the schema buffer filters hard on
    // SchemaChangeLogType, so without this a settings entry replayed from the WAL during restore —
    // exactly the window a node that was down during a change catches up in — would be silently
    // dropped. All settings traffic lives on one partition, so the buffer needs no per-partition
    // keying; completion is tracked for the settings partition alone.
    private readonly Lock _settingsRestoreLock = new();
    private readonly List<byte[]> _settingsRestoreBuffer = new();
    private bool _settingsRestoreCompleted;
    private bool _settingsRestoreDrained;
    private Func<int, RaftLog, Task<bool>>? _settingsRestoreLogHandler;
    private Action<int>? _settingsRestoreFinishedHandler;

    private readonly Lock settingsSubscriptionsSync = new();
    private readonly List<ClusterSettingsSubscription> settingsSubscriptions = [];

    // Completes when StartAsync has finished electing leaders for every partition (system + all data
    // partitions). Background startup work fired from constructors — the database-registry load, the
    // snapshot-hold renewer, and the orphan-branch scrub — awaits this before issuing any KV
    // operation: a hosted service can eagerly construct CommandExecutor during host startup, before
    // Program.cs calls StartAsync, and a request routed to a not-yet-created partition throws
    // Kommander's "Invalid partition". RunContinuationsAsynchronously so a resumed waiter never runs
    // inline on the thread that completes StartAsync.
    private readonly TaskCompletionSource startedSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Set once StartAsync is entered. A backup bootstrap writes the store and the WAL that Raft reads
    // when it starts, so it must finish before that point and is refused after it.
    private int startBegun;

    // Where the backup bootstrap is in its life: none, running, completed or failed. StartAsync refuses
    // a running or failed bootstrap, because either leaves the WAL describing a store that is not
    // there yet. Paired with startBegun through full fences, so of two racing callers at least one
    // sees the other.
    private int bootstrapState;

    private const int BootstrapNone = 0;
    private const int BootstrapRunning = 1;
    private const int BootstrapCompleted = 2;
    private const int BootstrapFailed = 3;

    /// <summary>
    /// The Kahuna KV API. Used by KvTableStore and the transaction layer.
    /// </summary>
    public IKahuna Kahuna => node.Kahuna;

    /// <summary>
    /// The Raft consensus handle. Exposed for partition/leader queries and HLC clock access.
    /// </summary>
    public IRaft Raft => node.Raft;

    /// <summary>
    /// The clock of this node with its offset limit. The engine merges a timestamp of another node only through
    /// this object; <c>Raft.HybridLogicalClock.ReceiveEvent</c> has no limit.
    /// </summary>
    public NodeClock Clock { get; }

    /// <summary>
    /// True when this node was built through the cluster constructor (real inter-node
    /// transports and peers); false for the standalone embedded node. Placement and
    /// distributed-execution decisions branch on this — a standalone node never reads the
    /// range map or Raft placement because there is nothing to ask.
    /// </summary>
    public bool IsClusterMode => isClusterMode;

    /// <summary>
    /// How long a cached <see cref="TablePlacement"/> stays fresh. Short on purpose: placement
    /// is advisory (execution re-resolves through the locator), so the only cost of staleness
    /// is a mis-costed plan or an extra hop, and the read itself is a cheap in-memory compose.
    /// </summary>
    private const long PlacementCacheTtlMs = 2_000;

    /// <summary>Per-key-space placement snapshots; see <see cref="GetPlacement"/>.</summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, TablePlacement> placementCache = new();

    /// <summary>
    /// Returns the current placement of <paramref name="keySpace"/> (a bucket prefix with no
    /// trailing slash, e.g. <c>{dbId}:{tableId}:r</c>): its spans, owning partitions, and this
    /// node's best-effort view of each partition's leader and replica set.
    ///
    /// <para>Standalone nodes short-circuit to a single local span without touching Kahuna or
    /// Raft. Cluster nodes compose <c>IKahuna.GetRangeMap</c> (node-local applied snapshot)
    /// with <c>IRaft</c> placement reads — all cheap, synchronous, in-memory — and cache the
    /// result for <see cref="PlacementCacheTtlMs"/>. Callers that observe a generation fence
    /// miss or <c>MustRetry</c> at execution time should call <see cref="InvalidatePlacement"/>
    /// before re-resolving.</para>
    ///
    /// <para>Hash-routed key spaces resolve to exactly one partition, computed with the same
    /// placement rule Kahuna's data router uses: <c>1 + HashPlacement.BucketOfKeySpace(prefix,
    /// InitialPartitions)</c>, which hashes the key space's placement group. <c>IRaft.GetPrefixPartitionKey</c>
    /// is a different hash over a different partition map and must never be used for data keys.</para>
    /// </summary>
    public TablePlacement GetPlacement(string keySpace)
    {
        if (!isClusterMode)
            return placementCache.GetOrAdd(keySpace, static ks => TablePlacement.Local(ks));

        if (placementCache.TryGetValue(keySpace, out TablePlacement? cached)
            && Environment.TickCount64 - cached.CapturedAtTicks < PlacementCacheTtlMs)
            return cached;

        TablePlacement fresh = BuildPlacement(keySpace);
        placementCache[keySpace] = fresh;
        return fresh;
    }

    /// <summary>
    /// Drops the cached placement for <paramref name="keySpace"/> so the next
    /// <see cref="GetPlacement"/> rebuilds from the live range map — for callers that just
    /// observed evidence the cache is stale (generation fence miss, leader-moved retry).
    /// </summary>
    public void InvalidatePlacement(string keySpace) => placementCache.TryRemove(keySpace, out _);

    /// <summary>
    /// Reads the placement of <paramref name="keySpace"/> without touching the planner's cache:
    /// it neither serves a cached snapshot nor stores the one it builds, and it evicts nothing.
    /// For introspection (<c>SHOW RANGES</c>), where reporting a layout up to
    /// <see cref="PlacementCacheTtlMs"/> stale would be exactly the failure the reader is trying
    /// to rule out, and where populating the cache would let inspection perturb planning.
    ///
    /// <para>Do not express this as <see cref="InvalidatePlacement"/> followed by
    /// <see cref="GetPlacement"/>: that evicts the planner's entry as a side effect and still
    /// leaves a fresh one behind. Both properties are the opposite of what is wanted here.</para>
    ///
    /// <para><paramref name="initialized"/> reports whether this node has applied the cluster's
    /// meta partition. When it is false the returned placement is not a fact about the key space —
    /// an empty descriptor list means "not known yet", not "no ranges" — and the caller must say so
    /// rather than present the hash fallback as an answer. Standalone always reports true, because
    /// a single node has nothing to wait for.</para>
    ///
    /// <para><b>Standalone is not short-circuited here, unlike in <see cref="GetPlacement"/>.</b>
    /// A single node with key-range routing on really does divide its key spaces — the splitter is
    /// not a cluster-only mechanism — so answering with <see cref="TablePlacement.Local"/>'s one
    /// unbounded span would hide exactly what the reader asked about. The planner can afford that
    /// shortcut because every span is local either way and its cost model reaches the same number;
    /// an introspection statement cannot.</para>
    ///
    /// <para>Like <see cref="GetPlacement"/>, everything here is a node-local applied view and
    /// advisory: leadership is a hint and the range map may lag a peer's.</para>
    /// </summary>
    public TablePlacement ReadPlacementUncached(string keySpace, out bool initialized)
        => BuildPlacement(keySpace, out initialized);

    private TablePlacement BuildPlacement(string keySpace) => BuildPlacement(keySpace, out _);

    private TablePlacement BuildPlacement(string keySpace, out bool initialized)
    {
        string localEndpoint = Raft.GetLocalEndpoint();

        // Filtered form on purpose: the unfiltered call enumerates every registered key space.
        KahunaRangeMapResponse map = node.Kahuna.GetRangeMap(keySpace);

        // A single node has no meta partition to catch up on, so there is nothing it could be
        // waiting to learn — "not initialized" is a cluster condition only.
        initialized = !isClusterMode || map.Initialized;

        KahunaKeySpaceRangesResponse? space = null;
        foreach (KahunaKeySpaceRangesResponse candidate in map.KeySpaces)
        {
            if (string.Equals(candidate.KeySpace, keySpace, StringComparison.Ordinal))
            {
                space = candidate;
                break;
            }
        }

        bool isKeyRange = space is not null
            && string.Equals(space.RoutingMode, "KeyRange", StringComparison.Ordinal)
            && space.Descriptors.Count > 0;

        List<PlacementSpan> spans;

        if (isKeyRange)
        {
            spans = new(space!.Descriptors.Count);
            foreach (KahunaRangeDescriptorResponse descriptor in space.Descriptors)
                spans.Add(BuildSpan(localEndpoint, descriptor.StartKey, descriptor.EndKey, descriptor.PartitionId, descriptor.Generation));

            // Kahuna orders a key space's descriptors ascending by start key, unbounded first, and
            // the router binary-searches them in that order. Nothing re-sorts them here, so a reader
            // sees the order routing uses.

        }
        else
        {
            // Hash routing — or a key-range space with no seeded descriptors, which the router
            // also serves through the hash path. One partition owns the whole bucket. The data
            // router hashes the key space's placement group (its prefix before the first '|'), so
            // a table's row space and index spaces resolve here to the same partition they are
            // written to. Partition 0 is the system partition; the pool starts at 1.
            int partitionId = 1 + HashPlacement.BucketOfKeySpace(keySpace, Raft.Configuration.InitialPartitions);
            spans = [BuildSpan(localEndpoint, startKey: null, endKey: null, partitionId, generation: 0L)];
        }

        return new TablePlacement(keySpace, isKeyRange, spans, Environment.TickCount64);
    }

    private PlacementSpan BuildSpan(string localEndpoint, string? startKey, string? endKey, int partitionId, long generation)
    {
        // A single node leads and hosts every partition by definition, and has no replica set to
        // report. Asking Raft would answer the same for hosting but may have no leader hint yet,
        // which would render as "leader unknown" on a node that is provably the leader.
        if (!isClusterMode)
            return new PlacementSpan(
                startKey, endKey, partitionId, generation,
                LeaderEndpoint: localEndpoint,
                ReplicaEndpoints: [],
                LeaderIsLocal: true,
                HostedLocally: true);

        bool hosted = Raft.HostsPartition(partitionId);
        string? leaderHint = Raft.GetPartitionLeaderHint(partitionId);

        // Empty replica list = legacy full replication (every roster node hosts the partition);
        // non-empty = the complete hosting set under per-partition replica placement. Nodes
        // being removed no longer count as dispatch targets.
        IReadOnlyList<Kommander.System.RaftReplica> replicas = Raft.GetPartitionReplicas(partitionId);
        List<string>? endpoints = null;

        foreach (Kommander.System.RaftReplica replica in replicas)
        {
            if (replica.Role != Kommander.System.RaftReplicaRole.Removing)
                (endpoints ??= new(replicas.Count)).Add(replica.Endpoint);
        }

        return new PlacementSpan(
            startKey,
            endKey,
            partitionId,
            generation,
            leaderHint,
            endpoints ?? (IReadOnlyList<string>)[],
            LeaderIsLocal: hosted && string.Equals(leaderHint, localEndpoint, StringComparison.Ordinal),
            HostedLocally: hosted);
    }

    /// <summary>
    /// Maximum time replicated DDL waits for live schema-apply acknowledgements.
    /// </summary>
    public TimeSpan SchemaAckWaitTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Live-node expiry used by the schema ack gate. A peer the schema leader has not
    /// heard from (via Raft activity, <see cref="Kommander.IRaft.GetActiveNodes"/>) within this
    /// window is presumed dead and dropped from the ack gate, so a node death does not freeze
    /// subsequent DDL on the strict pre-proposal gate.
    ///
    /// <para>
    /// Default is 30 s — comfortably above the Raft heartbeat interval, so a healthy-but-idle
    /// follower (heard from many times per second) is never false-evicted, while a genuinely dead
    /// node is shed within the window. Set to <see cref="Timeout.InfiniteTimeSpan"/> (config
    /// <c>-1</c>) to restore the strict "every configured node must ack" behaviour, at the cost of
    /// DDL liveness under a node failure. Note the lease and <see cref="SchemaAckWaitTimeout"/> are
    /// both 30 s by default, so the first DDL issued within the lease window of a node death may
    /// still time out once before the dead node ages out of the active set; tune the lease below
    /// the wait timeout if faster eviction is needed.
    /// </para>
    /// </summary>
    public TimeSpan SchemaAckLiveNodeLease { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// <b>Quorum backstop.</b> How long the schema-ack gate tries to achieve
    /// <em>full</em> convergence (every live node acked) before falling back to
    /// <em>quorum</em> convergence (⌊N/2⌋+1 of live nodes acked).
    ///
    /// <para>
    /// <b>Liveness guarantee:</b> DDL completes within <see cref="SchemaAckWaitTimeout"/>
    /// whenever a majority of the cluster applies the schema delta, regardless of what the
    /// minority does. Specifically, a single slow or unreachable follower stalls DDL for at
    /// most <c>SchemaAckQuorumBackstopDelay</c> rather than the full 30-second timeout.
    /// </para>
    ///
    /// <para>
    /// Default is 10 s — generous enough to clear a Raft leadership election (configured at
    /// 3–6 s) before the backstop fires, so a transient election is never mistaken for a
    /// permanently-slow follower. Set to <see cref="Timeout.InfiniteTimeSpan"/> to restore the
    /// original strict behaviour where every configured node must ack before DDL proceeds.
    /// </para>
    /// </summary>
    public TimeSpan SchemaAckQuorumBackstopDelay { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Records the outcome of the most recent <see cref="WaitForSchemaAcksAsync"/> call on this
    /// node. Useful in fault-injection tests to assert whether DDL proceeded via full convergence
    /// or via the quorum backstop. Not meaningful in production (production code checks
    /// the boolean return value, not this property).
    /// </summary>
    internal SchemaAckOutcome LastGateOutcome { get; private set; }

    /// <summary>
    /// The live endpoints that had not acked the target version when the most recent
    /// <see cref="WaitForSchemaAcksAsync"/> resolved via <see cref="SchemaAckOutcome.QuorumBackstop"/>
    /// or <see cref="SchemaAckOutcome.Timeout"/> — i.e. the lagging nodes. Empty on full convergence.
    /// Lets the DDL warning name who lagged instead of "one or more live nodes".
    /// </summary>
    internal IReadOnlyList<string> LastGateLaggards { get; private set; } = [];

    /// <summary>
    /// The options this engine was constructed with — the values Kahuna is actually running, after
    /// CamusDB's mode-specific baseline and any configuration overrides were folded together.
    ///
    /// <para>Retained so a node can report them. A <c>kahuna.*</c> key the operator did not set is
    /// null in the configuration, while the node runs with the baseline value. <c>SHOW VARIABLES</c>
    /// reads the <c>kahuna.*</c> values from this instance, and <c>GET /v1/engine-settings</c> reports
    /// all of its fields.</para>
    /// </summary>
    public EmbeddedKahunaOptions Options { get; }

    /// <summary>
    /// Constructs the embedded engine with the provided options.
    /// </summary>
    public EmbeddedKahuna(EmbeddedKahunaOptions options, ILoggerFactory? loggerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        Options = options;
        logger = loggerFactory?.CreateLogger<EmbeddedKahuna>();
        LogSharedMemoryBudgets();
        node = new EmbeddedKahunaNode(options, loggerFactory);
        Clock = new NodeClock(node.Raft, logger);
        isClusterMode = false;
        WireWalRestoreBuffer();
        WireSettingsRestoreBuffer();
    }

    /// <summary>
    /// Constructs the embedded engine with externally supplied communication implementations.
    /// Use for cluster mode where real gRPC transports replace in-process fakes.
    ///
    /// <para>The browser build has this constructor too. A tab cannot open a socket, so it cannot
    /// reach another host, but several nodes inside one tab can share Kahuna's and Kommander's
    /// in-memory transports and form a real cluster over them — which is what the playground's
    /// cluster mode does. Only <see cref="CreateCluster"/>, which builds the gRPC transports, is
    /// left out of that build.</para>
    /// </summary>
    public EmbeddedKahuna(
        EmbeddedKahunaOptions options,
        IInterNodeCommunication interNode,
        ICommunication raftComm,
        IDiscovery discovery,
        ILoggerFactory? loggerFactory = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        Options = options;
        logger = loggerFactory?.CreateLogger<EmbeddedKahuna>();
        LogSharedMemoryBudgets();
        node = new EmbeddedKahunaNode(options, interNode, raftComm, discovery, loggerFactory);
        Clock = new NodeClock(node.Raft, logger);
        isClusterMode = true;
        WireWalRestoreBuffer();
        WireSettingsRestoreBuffer();
    }

#if !CAMUSDB_BROWSER
    // The gRPC transports are not in the browser build of Kahuna, and a tab could not open their
    // sockets anyway. A cluster inside one tab is built on the in-memory transports instead, and
    // passed to the constructor above.

    /// <summary>
    /// Creates a cluster-mode engine backed by SQLite, wired with real gRPC communications.
    /// </summary>
    public static EmbeddedKahuna CreateCluster(
        EmbeddedKahunaOptions options,
        IEnumerable<string> peers,
        ILoggerFactory? loggerFactory = null)
    {
        List<RaftNode> peerNodes = [.. peers.Select(p => new RaftNode(p))];

        KahunaConfiguration kahunaConfig = new();
        ILogger<GrpcInterNodeCommunication> grpcLogger = (loggerFactory ?? LoggerFactory.Create(_ => { }))
            .CreateLogger<GrpcInterNodeCommunication>();

        return new EmbeddedKahuna(
            options,
            // Kahuna 1.8.1: the inter-node transport dials with the same security options Kommander uses; the
            // embedded options carry them (null = plaintext, no node authentication), exactly as EmbeddedKahunaNode does.
            new GrpcInterNodeCommunication(kahunaConfig, options.TransportSecurity ?? new RaftTransportSecurityOptions(), grpcLogger),
            new GrpcCommunication(),
            new StaticDiscovery(peerNodes),
            loggerFactory
        );
    }
#endif

    /// <summary>
    /// Convenience constructor: in-memory storage, single partition, no persistence.
    /// Suitable for tests and in-process dev scenarios.
    /// </summary>
    public EmbeddedKahuna(ILoggerFactory? loggerFactory = null)
        : this(DefaultOptions(), loggerFactory)
    {
    }

    /// <summary>
    /// Constructs the embedded engine backed by RocksDB / SQLite at <paramref name="dataPath"/>.
    /// </summary>
    public EmbeddedKahuna(string dataPath, ILoggerFactory? loggerFactory = null)
        : this(PersistentOptions(dataPath), loggerFactory)
    {
    }

    /// <summary>
    /// Constructs the embedded engine backed by SQLite at <paramref name="dataPath"/>.
    /// Suitable for single-process embedded use and tests that require persistence across close/reopen.
    /// </summary>
    public static EmbeddedKahuna CreateSqlite(string dataPath, CamusDBOptions options, ILoggerFactory? loggerFactory = null)
        => new(EmbeddedKahunaOptionsBuilder.BuildStandalone(dataPath, options.Kahuna, options), loggerFactory);

    /// <summary>
    /// Constructs the embedded engine backed by RocksDB for both KV and WAL at <paramref name="dataPath"/>.
    /// Suitable for production standalone deployments that need higher write throughput than SQLite.
    /// </summary>
    public static EmbeddedKahuna CreateRocksDb(string dataPath, CamusDBOptions options, ILoggerFactory? loggerFactory = null)
        => new(EmbeddedKahunaOptionsBuilder.BuildStandaloneRocksDb(dataPath, options.Kahuna, options), loggerFactory);

    /// <summary>
    /// Starts the Raft cluster and waits for every partition (system + all data partitions) to elect
    /// a leader. Must be called once before any KV operations. On completion it signals
    /// <see cref="WaitUntilStartedAsync"/> so background startup work kicked off eagerly during
    /// construction can proceed; if start fails, that failure is propagated to those waiters too.
    /// </summary>
    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        WarnIfPreviousStorageRevisionPresent();

        Interlocked.Exchange(ref startBegun, 1);

        int bootstrap = Volatile.Read(ref bootstrapState);
        if (bootstrap is BootstrapRunning or BootstrapFailed)
        {
            CamusDBException refused = new(
                CamusDBErrorCodes.PitrBootstrapFailed,
                bootstrap == BootstrapRunning
                    ? "The node cannot start while its backup bootstrap is still running"
                    : "The node cannot start after its backup bootstrap failed: the store and the WAL may be seeded only in part. " +
                      "Copy a fresh restored data root into place and start again");
            startedSignal.TrySetException(refused);
            throw refused;
        }

        try
        {
            await node.StartAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            startedSignal.TrySetException(ex);
            throw;
        }

        startedSignal.TrySetResult();
    }

    /// <summary>
    /// Logs, once per node and before the node opens its storage, the shared cache and memtable
    /// budgets the node will run with and the Raft-log flush unit they were checked against, plus the
    /// two memory sizes the defaults are derived from. Kommander and Solarium warn at WAL open when the
    /// memtable budget is below that unit; this line puts the numbers the warning is about (and whether
    /// the budgets came from a cgroup limit or from RAM) next to it. Logged only when an engine uses
    /// the budgets: the store and the WAL share one RocksDB WriteBufferManager, or either layer is
    /// Solarium, which always takes them. The two cases get different lines because the flush unit they
    /// are checked against differs (the RocksDB pair's shard tuning, or the Solarium WAL's fixed unit);
    /// both engines hold the budgets in native memory outside the managed heap.
    /// </summary>
    private void LogSharedMemoryBudgets()
    {
        if (logger is null || !logger.IsEnabled(LogLevel.Information))
            return;

        bool sharesRocksDb = EmbeddedKahunaOptionsBuilder.SharesRocksDbMemory(Options);
        bool solarium = EmbeddedKahunaOptionsBuilder.UsesSolarium(Options);

        if (!sharesRocksDb && !solarium)
            return;

        const long OneMb = 1024L * 1024;
        (long machineBytes, string machineSource) = MachineMemory.ReadTotal();
        long heapBytes = MachineMemory.ManagedHeapBytes();

        if (sharesRocksDb)
        {
            long flushUnitHeadroomBytes = EmbeddedKahunaOptionsBuilder.RaftLogFlushUnitHeadroomBytes(Options);
            bool coversFlushUnit = (long)Options.StorageSharedMemtableBudgetMb * OneMb >= flushUnitHeadroomBytes;

            logger.LogInformation(
                "RocksDB shared memory: block cache {BlockCacheMb} MiB, memtable budget {MemtableMb} MiB; Raft-log flush unit plus headroom {FlushUnitMb} MiB ({Fit}). " +
                "Native budgets sit outside the managed heap: machine memory {MachineMb} MiB ({MachineSource}), managed heap budget {HeapMb} MiB.",
                Options.StorageSharedCacheMb,
                Options.StorageSharedMemtableBudgetMb,
                flushUnitHeadroomBytes / OneMb,
                coversFlushUnit ? "covered" : "NOT covered: Raft-log flushes will be budget-forced",
                machineBytes / OneMb,
                machineSource,
                heapBytes / OneMb);
            return;
        }

        string fit;

        if (Options.WalStorage == EmbeddedKahunaOptionsBuilder.SolariumEngine)
        {
            long flushUnitHeadroomBytes = EmbeddedKahunaOptionsBuilder.SolariumWalFlushUnitHeadroomBytes();
            bool coversFlushUnit = (long)Options.StorageSharedMemtableBudgetMb * OneMb >= flushUnitHeadroomBytes;
            fit = $"Raft-log flush unit plus headroom {flushUnitHeadroomBytes / OneMb} MiB ({(coversFlushUnit ? "covered" : "NOT covered: Raft-log flushes will be budget-forced")})";
        }
        else
            fit = "no Raft log charged to the budget";

        logger.LogInformation(
            "Solarium shared memory: cache {CacheMb} MiB, memtable budget {MemtableMb} MiB; {Fit}. " +
            "Native budgets sit outside the managed heap, as RocksDB's: machine memory {MachineMb} MiB ({MachineSource}), managed heap budget {HeapMb} MiB.",
            Options.StorageSharedCacheMb,
            Options.StorageSharedMemtableBudgetMb,
            fit,
            machineBytes / OneMb,
            machineSource,
            heapBytes / OneMb);
    }

    /// <summary>
    /// Logs a warning when the data directory still holds a store or WAL from the storage
    /// revision that the grouped key layout replaced. That directory is not opened: a node on the
    /// current revision starts from an empty store, which an operator who expected the old data
    /// would otherwise see as silent loss. The old directory is left alone so the previous CamusDB
    /// version can still dump it — see <c>docs/logical-dump-and-reimport.md</c>.
    /// </summary>
    private void WarnIfPreviousStorageRevisionPresent()
    {
        if (logger is null || !logger.IsEnabled(LogLevel.Warning))
            return;

        if (!string.Equals(Options.StorageRevision, EmbeddedKahunaOptionsBuilder.CurrentStorageRevision, StringComparison.Ordinal))
            return;

        foreach (string? root in new[] { Options.StoragePath, Options.WalPath })
        {
            if (string.IsNullOrEmpty(root))
                continue;

            string previous = System.IO.Path.Combine(root, EmbeddedKahunaOptionsBuilder.PreviousStorageRevision);
            if (System.IO.Directory.Exists(previous))
                logger.LogWarning(
                    "Found storage revision {Previous} at {Path}; this version opens revision {Current} and starts empty. " +
                    "Data crosses revisions by logical dump and reimport only (docs/logical-dump-and-reimport.md).",
                    EmbeddedKahunaOptionsBuilder.PreviousStorageRevision, previous, EmbeddedKahunaOptionsBuilder.CurrentStorageRevision);
        }
    }

    /// <summary>
    /// Completes once <see cref="StartAsync"/> has elected leaders for all partitions — or faults
    /// with the same exception StartAsync threw. Background startup tasks that issue KV operations
    /// (the database-registry load, the snapshot-hold renewer, the orphan-branch scrub) must await
    /// this first: they can begin before StartAsync is called, and issuing a request against a
    /// partition that does not exist yet throws Kommander's "Invalid partition". Returns immediately
    /// once the node has started.
    /// </summary>
    public Task WaitUntilStartedAsync(CancellationToken cancellationToken = default)
        => startedSignal.Task.WaitAsync(cancellationToken);

    /// <summary>
    /// Seeds this joining node from a backup chain so it presents to the leader at the restored index
    /// instead of at index 0. Kahuna replays the chain ending at <paramref name="leafBackupId"/> into the
    /// store and writes one committed checkpoint per partition into the Raft WAL at the index the
    /// chain reached. When <see cref="StartAsync"/> then joins, the leader sends only the entries after
    /// that index. Without this, a node booted from a restored data root has an empty WAL: the leader
    /// sees index 0, installs a full snapshot and overwrites the restored store, so the restore buys
    /// nothing.
    ///
    /// <para><b>Order.</b> Call after construction and before <see cref="StartAsync"/>, once. Raft reads
    /// the WAL when it starts, so a seed written later would race the log it describes; a call after
    /// start is refused, and a start during or after a failed bootstrap is refused too.</para>
    ///
    /// <para><b>Trust.</b> Kahuna reads the chain as a restore does: through the configured backup
    /// storage, with every manifest authenticated against <c>kahuna.backup_mac_key_file</c> when one is
    /// set. It also refuses a chain stamped with a <c>kahuna.backup_cluster_id</c> other than this
    /// node's, because its indexes would describe another cluster's log. All of these checks run before
    /// the store or the WAL changes.</para>
    ///
    /// <para><b>Preconditions the engine cannot see.</b> The replay starts from the full backup's
    /// state and does not install it, so the store must already hold the restored image of the same
    /// chain: the data root <c>POST /v1/restore</c> writes, copied in. A store without it would end
    /// up with only the incremental writes under a WAL that claims the whole chain.
    /// <see cref="EnsureDataRootReadyForBootstrap"/> checks the directories before the node is built;
    /// this method checks again through the WAL that it holds no entry, so a node that already ran
    /// is never re-seeded over its own log.</para>
    ///
    /// <para><paramref name="targetTimeMs"/> must equal the <c>targetTimeMs</c> the data root was
    /// restored with (0 = the chain's latest point), or the store and the WAL describe two different
    /// points in time. Every failure surfaces as <see cref="CamusDBErrorCodes.PitrBootstrapFailed"/>
    /// and marks the bootstrap failed, so the node cannot start on a half-seeded WAL.</para>
    /// </summary>
    public async Task BootstrapFromBackupAsync(Guid leafBackupId, long targetTimeMs)
    {
        if (leafBackupId == Guid.Empty)
            throw new CamusDBException(CamusDBErrorCodes.PitrBootstrapFailed, "A backup bootstrap needs a leaf backup id");

        if (targetTimeMs < 0)
            throw new CamusDBException(CamusDBErrorCodes.PitrBootstrapFailed, $"A backup bootstrap target time must be >= 0, got {targetTimeMs}");

        if (!isClusterMode || Options.JoinExistingSeeds is not { Count: > 0 })
            throw new CamusDBException(
                CamusDBErrorCodes.PitrBootstrapFailed,
                "A backup bootstrap seeds a node that joins a running cluster; this node is not configured to join one");

        if (string.IsNullOrWhiteSpace(Options.BackupDir))
            throw new CamusDBException(
                CamusDBErrorCodes.PitrBootstrapFailed,
                "A backup bootstrap reads the chain from the backup catalog; set 'kahuna.backup_dir'");

        if (Interlocked.CompareExchange(ref bootstrapState, BootstrapRunning, BootstrapNone) != BootstrapNone)
            throw new CamusDBException(CamusDBErrorCodes.PitrBootstrapFailed, "The backup bootstrap already ran on this node");

        if (Volatile.Read(ref startBegun) != 0)
        {
            // Nothing was written, but the node is already starting: leave it to start as it is.
            Volatile.Write(ref bootstrapState, BootstrapNone);
            throw new CamusDBException(
                CamusDBErrorCodes.PitrBootstrapFailed,
                "A backup bootstrap must run before the node starts; the node already started");
        }

        try
        {
            EnsureWalIsEmpty();

            // Kahuna reads the chain from the node's own backup storage, which it opens under
            // Options.BackupDir, so the call names no directory.
            await node.Kahuna.BootstrapFromPitrBackupAsync(
                leafBackupId,
                PitrTargetResolver.FromUnixMilliseconds(targetTimeMs),
                node.Raft.WalAdapter,
                Options.PitrWindow,
                Options.BaseSnapshotInterval).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Volatile.Write(ref bootstrapState, BootstrapFailed);
            if (logger is not null && logger.IsEnabled(LogLevel.Critical))
                logger.LogCritical(ex, "Backup bootstrap from {LeafBackupId} failed; the node will not start", leafBackupId);

            if (ex is CamusDBException)
                throw;

            // Kahuna reports a refused or failed chain as a typed outcome with a path-free message and an
            // operation id; the full detail is in Kahuna's log under that id.
            string cause = ex is KahunaBackupException backupEx ? $"{backupEx.Outcome}: {ex.Message}" : ex.Message;

            throw new CamusDBException(
                CamusDBErrorCodes.PitrBootstrapFailed,
                $"Backup bootstrap from {leafBackupId} failed ({cause}). The store and the WAL may be seeded only in part; " +
                "copy a fresh restored data root into place before the next start");
        }

        Volatile.Write(ref bootstrapState, BootstrapCompleted);

        if (logger is not null && logger.IsEnabled(LogLevel.Information))
            logger.LogInformation(
                "Seeded the node from backup {LeafBackupId} (target {TargetTimeMs} ms, 0 = latest); it joins at the restored index",
                leafBackupId, targetTimeMs);
    }

    /// <summary>
    /// Refuses a backup bootstrap over a WAL that holds any entry or checkpoint on the partitions the
    /// node is configured with. Such a WAL belongs to a node that already ran, or to an earlier
    /// bootstrap that stopped part way, and writing checkpoints into it would describe a store that is
    /// not the one on disk.
    /// </summary>
    private void EnsureWalIsEmpty()
    {
        Kommander.WAL.IWAL wal = node.Raft.WalAdapter;

        // Partition 0 is the system partition; 1..InitialPartitions are the data partitions.
        for (int partitionId = 0; partitionId <= Options.InitialPartitions; partitionId++)
        {
            long maxLog = wal.GetMaxLog(partitionId);
            long checkpoint = wal.GetLastCheckpoint(partitionId);

            if (maxLog > 0 || checkpoint > 0)
                throw new CamusDBException(
                    CamusDBErrorCodes.PitrBootstrapFailed,
                    $"A backup bootstrap needs an empty WAL, but partition {partitionId} already holds entries up to index {Math.Max(maxLog, checkpoint)}. " +
                    "This node already ran, or an earlier bootstrap stopped part way. Remove 'pitr_bootstrap_from' to start it as it is, " +
                    "or copy a fresh restored data root into place");
        }
    }

    /// <summary>
    /// Checks the data directories before a node that will run <see cref="BootstrapFromBackupAsync"/> is
    /// built, because building the node opens them: after that, a missing store is created empty and an
    /// empty WAL directory gains files, so the two cases the bootstrap must refuse can no longer be
    /// told apart on disk.
    ///
    /// <para>Requires the RocksDB store and WAL that a restored data root holds. The store directory
    /// (<c>{kv}/{revision}</c>) must exist and hold files, because the replay builds on the full
    /// backup's image and does not install it. The WAL directory (<c>{wal}/{revision}</c>) must be
    /// absent or empty, because <c>POST /v1/restore</c> creates an empty one and anything in it came
    /// from a run of this node.</para>
    /// </summary>
    public static void EnsureDataRootReadyForBootstrap(EmbeddedKahunaOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (!string.Equals(options.Storage, "rocksdb", StringComparison.Ordinal) ||
            !string.Equals(options.WalStorage, "rocksdb", StringComparison.Ordinal))
            throw new CamusDBException(
                CamusDBErrorCodes.PitrBootstrapFailed,
                $"A backup bootstrap needs the RocksDB store and WAL a restored data root holds; this node uses storage '{options.Storage}' and WAL '{options.WalStorage}'");

        if (string.IsNullOrWhiteSpace(options.StoragePath) || string.IsNullOrWhiteSpace(options.StorageRevision) ||
            string.IsNullOrWhiteSpace(options.WalPath) || string.IsNullOrWhiteSpace(options.WalRevision))
            throw new CamusDBException(
                CamusDBErrorCodes.PitrBootstrapFailed,
                "A backup bootstrap needs fixed store and WAL paths and revisions, so it can find the restored image");

        string store = System.IO.Path.Combine(options.StoragePath, options.StorageRevision);
        if (!System.IO.Directory.Exists(store) || !System.IO.Directory.EnumerateFileSystemEntries(store).Any())
            throw new CamusDBException(
                CamusDBErrorCodes.PitrBootstrapFailed,
                $"A backup bootstrap needs the restored image of the chain in '{store}', and it is missing or empty. " +
                "Restore the chain with POST /v1/restore and use the data root it returns as data_dir");

        string wal = System.IO.Path.Combine(options.WalPath, options.WalRevision);
        if (System.IO.Directory.Exists(wal) && System.IO.Directory.EnumerateFileSystemEntries(wal).Any())
            throw new CamusDBException(
                CamusDBErrorCodes.PitrBootstrapFailed,
                $"A backup bootstrap needs an empty WAL, but '{wal}' is not empty. This node already ran, or an earlier bootstrap " +
                "stopped part way. Remove 'pitr_bootstrap_from' to start it as it is, or copy a fresh restored data root into place");
    }

    /// <summary>
    /// Blocks until the partition that owns <paramref name="key"/> has an elected leader.
    /// Call this after <see cref="StartAsync"/> before issuing writes on a key.
    /// </summary>
    public Task<string> WaitForLeaderAsync(string key, CancellationToken cancellationToken = default)
        => node.WaitForLeaderForKeyAsync(key, cancellationToken);

    /// <summary>
    /// Flushes all pending dirty writes queued during WAL restore to the persistence backend.
    /// Must be called after <see cref="WaitForLeaderAsync"/> and before reading persisted data.
    /// </summary>
    public Task FlushAsync() => node.FlushAsync();

    /// <summary>
    /// True when the underlying node was started with a backup directory configured
    /// (<c>kahuna.backup_dir</c> → <see cref="EmbeddedKahunaOptions.BackupDir"/>). When false, every
    /// backup/PITR call below throws inside Kahuna, so callers gate on this and surface
    /// <see cref="CamusDBErrorCodes.BackupNotConfigured"/> instead of leaking a raw exception.
    /// </summary>
    public bool IsBackupConfigured => node.Kahuna.IsBackupConfigured;

    /// <summary>
    /// True when restore is permitted on this node: a server-owned restore root is configured (so
    /// destinations are confined to it) or an explicit unconfined opt-in is set. False by default —
    /// restore is administrative and denied unless deliberately enabled via <c>kahuna.restore_root</c>
    /// (or <c>kahuna.allow_unconfined_remote_restore</c>). The backup/restore admin surface gates on this.
    /// </summary>
    public bool IsRemoteRestoreAllowed => node.Kahuna.IsRemoteRestoreAllowed;

    /// <summary>
    /// Takes a full backup of the whole node now: a base image of the storage engine plus a manifest
    /// recording per-partition WAL coverage and checksums. Online — safe while the node serves traffic.
    /// Backups are node-wide (every CamusDB database lives in this one shared node), not per-database.
    /// </summary>
    public Task<KahunaBackupInfo> TakeFullBackupAsync(CancellationToken cancellationToken = default)
        => node.Kahuna.TakeFullBackupAsync(cancellationToken);

    /// <summary>
    /// Takes an incremental backup: the slice of WAL committed since <paramref name="parentBackupId"/>,
    /// linked to that parent to form a chain. Fails if the parent has fallen below the retention floor
    /// (a fresh full backup is then required). Online.
    /// </summary>
    public Task<KahunaBackupInfo> TakeIncrementalBackupAsync(Guid parentBackupId, CancellationToken cancellationToken = default)
        => node.Kahuna.TakeIncrementalBackupAsync(parentBackupId, cancellationToken);

    /// <summary>
    /// Takes a cluster-wide coordinated full backup: every partition is capped at one consistent HLC
    /// cut. For the embedded single node this is effectively equivalent to a plain full backup (its
    /// quorum is formed with phantom witnesses); it matters for real multi-node clusters. Online.
    /// </summary>
    public Task<KahunaBackupInfo> TakeCoordinatedBackupAsync(CancellationToken cancellationToken = default)
        => node.Kahuna.TakeCoordinatedBackupAsync(cancellationToken);

    /// <summary>
    /// Lists every backup recorded in the configured backup directory's catalog. Online.
    /// </summary>
    public Task<IReadOnlyList<KahunaBackupInfo>> ListBackupsAsync(CancellationToken cancellationToken = default)
        => node.Kahuna.ListBackupsAsync(cancellationToken);

    /// <summary>
    /// Resolves and validates the backup chain ending at <paramref name="leafBackupId"/> (must start at
    /// a full backup, be contiguous, unbroken, and acyclic) and returns it root-first. Online.
    /// </summary>
    public Task<IReadOnlyList<KahunaBackupInfo>> GetBackupChainAsync(Guid leafBackupId, CancellationToken cancellationToken = default)
        => node.Kahuna.GetBackupChainAsync(leafBackupId, cancellationToken);

    /// <summary>
    /// Offline restore: validates the chain ending at <paramref name="leafBackupId"/>, copies its base
    /// image into <paramref name="targetDir"/>, and replays WAL up to <paramref name="targetTimeMs"/>
    /// (Unix epoch milliseconds; <c>0</c> = chain max). Non-destructive to the live node — it only
    /// writes <paramref name="targetDir"/>; the operator then boots a fresh node whose storage path
    /// points at the restored image (see the backup/restore runbook for the RocksDB path shape).
    /// </summary>
    public Task<KahunaRestoreResponse> RestoreToAsync(Guid leafBackupId, string targetDir, long targetTimeMs, CancellationToken cancellationToken = default)
        => node.Kahuna.RestoreToAsync(leafBackupId, targetDir, targetTimeMs, cancellationToken);

    /// <summary>
    /// Reclaims backup disk: sweeps orphaned/leftover artifacts and enforces the retention policy. With
    /// <paramref name="dryRun"/> true it returns the inventory of what would be reclaimed without deleting
    /// anything. The same work also runs automatically after each backup and on the periodic GC tick;
    /// this is the on-demand operator entry point.
    /// </summary>
    public Task<KahunaBackupGcResult> RunBackupGarbageCollectionAsync(bool dryRun, CancellationToken cancellationToken = default)
        => node.Kahuna.RunBackupGarbageCollectionAsync(dryRun, cancellationToken);

    /// <summary>
    /// Resolves the single Raft partition that carries <i>all</i> schema-log traffic for a
    /// database. Uses <c>GetPrefixPartitionKey</c> (hashes the whole <c>{db}/meta</c> string)
    /// so every schema delta for the database lands on one partition and is therefore totally
    /// ordered. Throws if it resolves to the reserved partition 0. See the architecture documentation.
    /// </summary>
    public int SchemaLogPartition(string db)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(db);

        int partitionId = Raft.GetPrefixPartitionKey($"{db}/meta");
        if (partitionId == 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Schema log partition for database '{db}' resolved to reserved partition 0"
            );

        return partitionId;
    }

    /// <summary>
    /// Installs the internal raw-entry forwarder used by in-memory cluster tests.
    /// Production DDL forwarding must use the command-layer ticket forwarder.
    /// </summary>
    internal void SetSchemaReplicationForwarder(ISchemaReplicationForwarder? forwarder)
    {
        schemaReplicationForwarder = forwarder;
    }

    /// <summary>
    /// Installs the ack transport used to deliver this node's applied-schema notifications to the
    /// current schema-partition leader. Called once after DI is fully wired (production) or by
    /// the in-process cluster fixture. A <c>null</c> value disables the ack transport — the node
    /// still records acks locally but does not forward them; the gate falls back to its timeout.
    /// </summary>
    internal void SetSchemaAckSender(ISchemaAckSender? sender)
    {
        schemaAckSender = sender;
    }

    /// <summary>
    /// Production entry point: wires the <see cref="ISchemaAckSender"/> from the DDL forwarder.
    /// <see cref="CamusDB.Core.CommandsExecutor.HttpSchemaDdlForwarder"/> implements both
    /// <c>ISchemaDdlForwarder</c> and <c>ISchemaAckSender</c>; this method performs the cast so
    /// <c>Program.cs</c> (which cannot access the internal <c>ISchemaAckSender</c>) can wire it.
    /// </summary>
    public void SetSchemaAckForwarder(CamusDB.Core.CommandsExecutor.ISchemaDdlForwarder? forwarder)
    {
        schemaAckSender = forwarder as ISchemaAckSender;
    }

    /// <summary>
    /// Triggers this node to start an immediate election for the schema-log partition of
    /// <paramref name="db"/>.  The node still has to satisfy Raft log-freshness and quorum
    /// rules, so it is not guaranteed to win — but if it has an up-to-date log it will.
    /// Intended for testing only.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    public Task<RaftOperationStatus> ForceSchemaLeaderForTestingAsync(
        string db,
        CancellationToken cancellationToken = default)
    {
        int partitionId = SchemaLogPartition(db);
        return Raft.ForceLeaderForTestingAsync(partitionId, cancellationToken);
    }

    public async ValueTask<bool> AmISchemaLeaderAsync(string db, CancellationToken cancellationToken = default)
    {
        int partitionId = SchemaLogPartition(db);
        return await AmILeaderOfPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The current term of the Raft partition that carries the schema log of <paramref name="db"/>, as
    /// this node knows it. A schema-change coordinator reads it when it takes a job on, stamps the
    /// job's record with it, and stops at its next record write when the record carries a newer term:
    /// the leadership moved and the job is the next leader's. The term alone does not prove
    /// leadership (a follower has a term too); it is read alongside <see cref="AmISchemaLeaderAsync"/>.
    /// Zero when this node does not host the partition.
    /// </summary>
    public long SchemaLeaderTerm(string db)
    {
        int partitionId = SchemaLogPartition(db);

        if (!Raft.HostsPartition(partitionId))
            return 0;

        try
        {
            return Raft.GetPartitionTerm(partitionId);
        }
        catch (PartitionNotHostedException)
        {
            return 0;
        }
    }

    /// <summary>
    /// Registers a callback that fires when THIS node stops leading the schema-log partition of
    /// <paramref name="db"/>, with the term it led in. Every demotion raises it: a step-down, a transfer,
    /// a lost quorum, a higher term seen on any message. A coordinator that fills a table under its
    /// leadership cancels the fill from it, so a driver that lost the leadership stops writing rows
    /// at its next batch instead of running on beside its successor. Returns an <see cref="IDisposable"/>
    /// that unhooks the handler on dispose. The callback runs on the thread pool, not on the partition's
    /// executor thread.
    /// </summary>
    public IDisposable RegisterSchemaLeadershipLostCallback(string db, Func<long, Task> onLeadershipLost)
    {
        ArgumentNullException.ThrowIfNull(onLeadershipLost);

        int schemaPartition = SchemaLogPartition(db);

        Func<int, long, Task> handler = (partitionId, term) =>
        {
            if (partitionId == schemaPartition)
                _ = Task.Run(() => onLeadershipLost(term));

            return Task.CompletedTask;
        };

        Raft.OnLeadershipLost += handler;
        return new LeadershipLostSubscription(Raft, handler);
    }

    /// <summary>
    /// Returns true when this node is the Raft leader of the partition that owns <paramref name="key"/>.
    /// Used to elect a single node for process-wide singleton background work keyed on a stable KV key
    /// (e.g. the branch snapshot-hold renewer, elected on the database-registry key's partition), so
    /// the sweep runs on exactly one node and fails over with leadership. A standalone node leads every
    /// partition and always returns true. A node that does not host the partition under replica
    /// placement answers false: it cannot lead a Raft group it is not a member of, and the leader is
    /// one of the partition's replicas, so the singleton still runs on exactly one node.
    /// </summary>
    public async ValueTask<bool> AmILeaderForKeyAsync(string key, CancellationToken cancellationToken = default)
    {
        int partitionId = Raft.GetPrefixPartitionKey(key);
        return await AmILeaderOfPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Resolves the endpoint that leads the schema-log partition of <paramref name="db"/>. On a node
    /// that hosts the partition this is Raft's own answer; on a node that does not host it (replica
    /// placement) it is the best placement-view answer, see <see cref="ResolvePartitionLeaderAsync"/>.
    /// </summary>
    public async ValueTask<string> WaitForSchemaLeaderAsync(string db, CancellationToken cancellationToken = default)
    {
        int partitionId = SchemaLogPartition(db);
        return await ResolvePartitionLeaderAsync(partitionId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether this node hosts (is a replica of) the Raft partition that carries the schema log of
    /// <paramref name="db"/>. Under legacy full replication and in standalone mode every node hosts
    /// every partition. A node that does not host the partition never receives the committed schema
    /// deltas through Raft; it follows the durable checkpoint instead (see
    /// <c>SchemaFreshnessSweeper</c> and the architecture documentation).
    /// </summary>
    public bool HostsSchemaLog(string db) => !isClusterMode || Raft.HostsPartition(SchemaLogPartition(db));

    /// <summary>
    /// Whether this node hosts the Raft partition that carries the cluster-settings log. See
    /// <see cref="HostsSchemaLog"/> for what hosting means.
    /// </summary>
    public bool HostsClusterSettingsLog() => !isClusterMode || Raft.HostsPartition(ClusterSettingsLogPartition());

    /// <summary>
    /// The endpoints of the committed replica set of the schema-log partition of
    /// <paramref name="db"/>, excluding replicas being removed. Empty under legacy full replication,
    /// where every roster voter hosts the partition. Used to name the nodes a caller can route to.
    /// </summary>
    public IReadOnlyList<string> SchemaLogReplicaEndpoints(string db) => ReplicaEndpoints(SchemaLogPartition(db));

    /// <summary>
    /// The endpoints of the committed replica set of the cluster-settings partition, excluding
    /// replicas being removed; empty under legacy full replication. See <see cref="SchemaLogReplicaEndpoints"/>.
    /// </summary>
    public IReadOnlyList<string> ClusterSettingsLogReplicaEndpoints() => ReplicaEndpoints(ClusterSettingsLogPartition());

    private IReadOnlyList<string> ReplicaEndpoints(int partitionId)
    {
        IReadOnlyList<Kommander.System.RaftReplica> replicas = Raft.GetPartitionReplicas(partitionId);
        List<string> endpoints = new(replicas.Count);

        foreach (Kommander.System.RaftReplica replica in replicas)
        {
            if (replica.Role != Kommander.System.RaftReplicaRole.Removing)
                endpoints.Add(replica.Endpoint);
        }

        return endpoints;
    }

    /// <summary>
    /// Leadership check that honors Kommander's replica-placement contract. A partition that is in the
    /// committed map but not materialized on this node makes <see cref="IRaft.AmILeader"/> throw
    /// <see cref="PartitionNotHostedException"/>; for a leadership question the authoritative answer
    /// is then "not the leader", never an error. <see cref="IRaft.HostsPartition"/> is only a fast
    /// path: the hosted set can change between the check and the call (a replica move), so the typed
    /// exception is still caught as the final answer.
    /// </summary>
    private ValueTask<bool> AmILeaderOfPartitionAsync(int partitionId, CancellationToken cancellationToken)
        => AmILeaderOfPartitionAsync(Raft, partitionId, cancellationToken);

    /// <summary>
    /// The same check on a given Raft instance, for a caller that holds the instance and not the node:
    /// the cluster API asks it before a manual range split.
    /// </summary>
    internal static async ValueTask<bool> AmILeaderOfPartitionAsync(IRaft raft, int partitionId, CancellationToken cancellationToken)
    {
        if (!raft.HostsPartition(partitionId))
            return false;

        try
        {
            return await raft.AmILeader(partitionId, cancellationToken).ConfigureAwait(false);
        }
        catch (PartitionNotHostedException)
        {
            return false;
        }
    }

    /// <summary>
    /// Resolves the leader endpoint of <paramref name="partitionId"/> from whichever view this node
    /// has. A node that hosts the partition asks Raft, which waits for an election if needed. A node
    /// that does not host it (replica placement) has no local Raft group to ask, so it takes the
    /// gossiped leader hint, else the first voter of the committed replica set, else any roster peer.
    /// Those fallbacks are best-effort by contract: the target re-checks leadership on every
    /// forwarded operation and answers not-leader, after which the caller resolves again. The same
    /// contract covers a node that hosted the partition a moment ago and lost it to a replica move,
    /// which is why the typed exception is caught rather than gated away.
    /// </summary>
    private async ValueTask<string> ResolvePartitionLeaderAsync(int partitionId, CancellationToken cancellationToken)
    {
        if (Raft.HostsPartition(partitionId))
        {
            try
            {
                return await Raft.WaitForLeader(partitionId, cancellationToken).ConfigureAwait(false);
            }
            catch (PartitionNotHostedException)
            {
                // Lost the partition between the check and the wait; answer from the placement view.
            }
        }

        return ResolveLeaderFromPlacement(partitionId)
            ?? throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Partition {partitionId} is not hosted on this node and no replica of it is known yet");
    }

    /// <summary>
    /// The placement-view answer for the leader of a partition this node does not host: the gossiped
    /// hint when it names a current replica (or when the replica set is empty, meaning every voter
    /// hosts the partition), else the first voter replica, else the first other replica, else the
    /// first roster peer. Null only when nothing at all is known, which happens before the first
    /// committed map and roster arrive.
    /// </summary>
    private string? ResolveLeaderFromPlacement(int partitionId)
    {
        IReadOnlyList<Kommander.System.RaftReplica> replicas = Raft.GetPartitionReplicas(partitionId);
        string? hint = Raft.GetPartitionLeaderHint(partitionId);

        if (!string.IsNullOrEmpty(hint))
        {
            if (replicas.Count == 0)
                return hint;

            foreach (Kommander.System.RaftReplica replica in replicas)
            {
                if (replica.Role != Kommander.System.RaftReplicaRole.Removing &&
                    string.Equals(replica.Endpoint, hint, StringComparison.Ordinal))
                    return hint;
            }
        }

        // This node is never its own forward target here: it reached this point because it does not
        // host the partition (or just lost it), so a replica entry naming it is stale.
        string localEndpoint = Raft.GetLocalEndpoint();
        string? other = null;

        foreach (Kommander.System.RaftReplica replica in replicas)
        {
            if (string.Equals(replica.Endpoint, localEndpoint, StringComparison.Ordinal))
                continue;

            if (replica.Role == Kommander.System.RaftReplicaRole.Voter)
                return replica.Endpoint;

            if (other is null && replica.Role != Kommander.System.RaftReplicaRole.Removing)
                other = replica.Endpoint;
        }

        if (other is not null)
            return other;

        foreach (RaftNode peer in Raft.GetNodes())
        {
            if (!string.Equals(peer.Endpoint, localEndpoint, StringComparison.Ordinal))
                return peer.Endpoint;
        }

        return null;
    }

    /// <summary>
    /// Voluntarily steps down from leadership of the partition that owns <paramref name="key"/>,
    /// staying online as a follower. Companion to <see cref="AmILeaderForKeyAsync"/> for the same
    /// key-to-partition routing. Used to hand off ownership of a keyed responsibility (e.g. the
    /// registry-bucket key that gates background sweeps) without isolating the node's transport, so
    /// its in-flight reads keep working while its leadership check flips to false. A no-op on a node
    /// that does not host the partition: it holds no leadership to give up.
    /// </summary>
    public async Task StepDownForKeyAsync(string key, CancellationToken cancellationToken = default)
    {
        int partitionId = Raft.GetPrefixPartitionKey(key);
        await StepDownFromPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns the current leader endpoint for <paramref name="partitionId"/>, waiting up to
    /// the Raft election timeout if no leader is currently elected. On a node that does not host the
    /// partition the answer comes from the placement view, see <see cref="ResolvePartitionLeaderAsync"/>.
    /// </summary>
    public async ValueTask<string> GetPartitionLeaderAsync(int partitionId, CancellationToken cancellationToken = default)
    {
        return await ResolvePartitionLeaderAsync(partitionId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Voluntarily steps down from schema-partition leadership for <paramref name="db"/>.
    /// The node remains online as a follower and can vote in the next election.
    /// Called on persist exhaustion so a healthy peer can take over. A no-op on a node that does
    /// not host the partition.
    /// </summary>
    public async Task StepDownSchemaPartitionAsync(string db, CancellationToken cancellationToken = default)
    {
        int partitionId = SchemaLogPartition(db);
        await StepDownFromPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
    }

    private async Task StepDownFromPartitionAsync(int partitionId, CancellationToken cancellationToken)
    {
        if (!Raft.HostsPartition(partitionId))
            return;

        try
        {
            await Raft.StepDownAsync(partitionId, cancellationToken).ConfigureAwait(false);
        }
        catch (PartitionNotHostedException)
        {
            // Lost the partition between the check and the call: there is no leadership to give up.
        }
    }

    /// <summary>
    /// Transfers schema-partition leadership for <paramref name="db"/> to <paramref name="targetEndpoint"/>.
    /// The local node must currently be the leader and the target must have an up-to-date log.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    public async Task TransferSchemaLeadershipAsync(
        string db,
        string targetEndpoint,
        CancellationToken cancellationToken = default)
    {
        int partitionId = SchemaLogPartition(db);
        await Raft.TransferLeadershipAsync(partitionId, targetEndpoint, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Suspends outbound heartbeats for the schema partition of <paramref name="db"/>.
    /// Followers will time out and elect a new leader. Used in fault-injection tests.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    public async Task SuspendSchemaHeartbeatsAsync(string db, CancellationToken cancellationToken = default)
    {
        int partitionId = SchemaLogPartition(db);
        await Raft.SuspendHeartbeatsAsync(partitionId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Resumes outbound heartbeats for the schema partition of <paramref name="db"/>.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    public async Task ResumeSchemaHeartbeatsAsync(string db, CancellationToken cancellationToken = default)
    {
        int partitionId = SchemaLogPartition(db);
        await Raft.ResumeHeartbeatsAsync(partitionId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Waits until the schema partition for <paramref name="db"/> has had a stable leader
    /// for at least <paramref name="minStableFor"/>. Useful after a forced step-down or
    /// leadership transfer to confirm the cluster has re-stabilized.
    /// </summary>
    [System.ComponentModel.EditorBrowsable(System.ComponentModel.EditorBrowsableState.Never)]
    public async ValueTask<string> WaitForSchemaLeaderStableAsync(
        string db,
        TimeSpan minStableFor,
        CancellationToken cancellationToken = default)
    {
        int partitionId = SchemaLogPartition(db);
        return await Raft.WaitForLeaderStableAsync(partitionId, minStableFor, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Replicates a serialized <see cref="Catalogs.Models.SchemaChangeLogEntry"/> for a database.
    /// If this node is the schema leader it proposes → commits → fans the entry out to local
    /// apply subscribers (<c>autoCommit: false</c> so apply runs only after the quorum commit).
    /// If it is not the leader it forwards the raw entry through the internal test-only
    /// <c>ISchemaReplicationForwarder</c> (production uses the command-layer ticket forwarder),
    /// then applies locally on a committed result. See the architecture documentation.
    /// </summary>
    public async Task<SchemaReplicationResult> ReplicateSchemaChangeAsync(
        string db,
        byte[] entry,
        CancellationToken cancellationToken = default
    )
    {
        int partitionId = SchemaLogPartition(db);

        for (int attempt = 0; attempt < 3; attempt++)
        {
            string leader = await ResolvePartitionLeaderAsync(partitionId, cancellationToken).ConfigureAwait(false);

            if (await AmILeaderOfPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false))
                return await ReplicateSchemaChangeAsLeaderAsync(db, partitionId, leader, entry, cancellationToken).ConfigureAwait(false);

            ISchemaReplicationForwarder? forwarder = schemaReplicationForwarder;
            if (forwarder is null)
                return new(SchemaReplicationOutcome.NotLeader, partitionId, leader: leader);

            SchemaReplicationResult? forwarded =
                await forwarder.ForwardSchemaChangeAsync(leader, db, entry, cancellationToken).ConfigureAwait(false);

            if (forwarded is null)
                return new(SchemaReplicationOutcome.NotLeader, partitionId, leader: leader);

            if (forwarded.Outcome == SchemaReplicationOutcome.Committed)
            {
                await InvokeLocalSchemaApplyAsync(partitionId, entry).ConfigureAwait(false);
                return forwarded;
            }

            if (forwarded.Outcome != SchemaReplicationOutcome.NotLeader)
                return forwarded;
        }

        string lastLeader = await ResolvePartitionLeaderAsync(partitionId, cancellationToken).ConfigureAwait(false);
        return new(SchemaReplicationOutcome.NotLeader, partitionId, leader: lastLeader);
    }

    public void RecordLocalSchemaApplied(string db, long schemaVersion)
    {
        schemaAcks.RecordApplied(db, Raft.GetLocalEndpoint(), schemaVersion);
    }

    /// <summary>
    /// Records a schema-apply ack received from a remote follower node. Called by the
    /// ack transport endpoint when a follower posts its applied version to the leader.
    /// </summary>
    public void RecordRemoteSchemaAck(string db, string nodeEndpoint, long version)
        => RecordRemoteSchemaAck(db, nodeEndpoint, SchemaAckReport.Settled(version));

    /// <summary>
    /// Records the report a remote node pushed: its applied version and its fences that still wait.
    /// </summary>
    internal void RecordRemoteSchemaAck(string db, string nodeEndpoint, SchemaAckReport report)
    {
        Diagnostics.SchemaDiag.Log(
            $"REMOTE-ACK leader={Raft.GetLocalEndpoint()} from={nodeEndpoint} db={db} ver={report.AppliedVersion} unsettled={report.UnsettledFences.Count}");
        schemaAcks.RecordApplied(db, nodeEndpoint, report);
    }

    /// <summary>
    /// Releases the schema-ack state for a database this node has stopped holding open, so the tracker
    /// tracks the databases in use rather than every database ever touched. See
    /// <see cref="SchemaAckTracker.Forget"/> for why this is safe to discard and re-derive.
    /// </summary>
    internal void ForgetSchemaAcks(string db) => schemaAcks.Forget(db);

    /// <summary>
    /// Records the local apply ack and, if an <see cref="ISchemaAckSender"/> is wired, fires
    /// a best-effort notification to the current schema-partition leader so it can observe this
    /// follower's progress. The send is fire-and-forget; the gate's timeout is the backstop.
    /// </summary>
    internal void RecordAndPublishSchemaApplied(string db, long schemaVersion)
        => RecordAndPublishSchemaApplied(db, SchemaAckReport.Settled(schemaVersion));

    /// <summary>
    /// As <see cref="RecordAndPublishSchemaApplied(string, long)"/>, for a report that can name fences
    /// that still wait. The local record is what a peer's pull probe reads, so it is written first.
    /// </summary>
    internal void RecordAndPublishSchemaApplied(string db, SchemaAckReport report)
    {
        string localEndpoint = Raft.GetLocalEndpoint();
        schemaAcks.RecordApplied(db, localEndpoint, report);

        ISchemaAckSender? sender = schemaAckSender;
        if (sender is null)
            return;

        _ = Task.Run(() => PublishSchemaAckWithRetryAsync(sender, db, localEndpoint, report));
    }

    /// <summary>
    /// Delivers this follower's applied-version notification to the current schema-partition leader,
    /// <b>retrying with backoff</b> until the leader accepts it or a deadline (under the gate's ack
    /// timeout) elapses. A single dropped notification must not strand the leader's ack gate for its
    /// full timeout — the dominant multi-node DDL flake. Confirmed mechanism: a follower applies the new
    /// schema version but its one fire-and-forget ack is lost (a transient <see cref="IRaft.WaitForLeader"/>
    /// that momentarily resolves this node as the leader and takes the "I am the leader" early-out, or
    /// a transient send), and because the gate waits for an explicit ack from every live node and never
    /// evicts a Raft-alive follower, the lost ack is only recovered by re-sending. Re-resolving the
    /// leader each attempt also rides through a real leadership change.
    ///
    /// <para><b>A refused ack walks the replica set.</b> A node that does not host the schema partition
    /// has no Raft view of its leader: <see cref="ResolvePartitionLeaderAsync"/> answers from the
    /// placement view, which names the first voter until a gossiped hint forms, and a stale hint
    /// after a leader transfer. The target answers <see cref="SchemaAckDelivery.NotLeader"/> in that
    /// case, and the next attempt goes to the next replica that has not refused yet. Once every replica
    /// refused, an election is in progress and the walk starts over after the backoff. Without this
    /// walk the ack was recorded on the wrong replica in silence, the leader never saw a record for the
    /// node, and its gate skipped the node for every later DDL.</para>
    /// </summary>
    private async Task PublishSchemaAckWithRetryAsync(
        ISchemaAckSender sender, string db, string localEndpoint, SchemaAckReport report)
    {
        long schemaVersion = report.AppliedVersion;

        long deadline = Environment.TickCount64 + 25_000;
        int attempt = 0;
        HashSet<string>? refuted = null;

        while (Environment.TickCount64 < deadline)
        {
            bool tryNextReplicaAtOnce = false;

            try
            {
                int partitionId = SchemaLogPartition(db);
                using CancellationTokenSource cts = new(TimeSpan.FromSeconds(5));

                // Placement-aware on purpose: a node that does not host the schema partition still
                // acks (it reached the version through the durable checkpoint), and the only way it
                // can name the leader is the placement view.
                string leader = await ResolvePartitionLeaderAsync(partitionId, cts.Token).ConfigureAwait(false);

                if (refuted is not null && refuted.Contains(leader))
                {
                    string? untried = NextUntriedReplica(ReplicaEndpoints(partitionId), refuted, localEndpoint);

                    if (untried is null)
                        refuted = null; // every replica refused: leadership is moving, walk again after the backoff
                    else
                        leader = untried;
                }

                Diagnostics.SchemaDiag.Log(
                    $"ACK-SEND node={localEndpoint} db={db} ver={schemaVersion} attempt={attempt} part={partitionId} resolvedLeader={leader}");

                if (string.Equals(leader, localEndpoint, StringComparison.Ordinal))
                {
                    // We currently see ourselves as the schema leader, so our local record suffices —
                    // BUT this view can be transient/stale. If we are genuinely the leader the gate runs
                    // here and is satisfied locally; if our view is wrong, retry until it corrects and we
                    // send to the real leader. Stop re-checking once we are stably the leader.
                    if (await AmILeaderOfPartitionAsync(partitionId, cts.Token).ConfigureAwait(false))
                    {
                        Diagnostics.SchemaDiag.Log($"ACK-SELF node={localEndpoint} db={db} ver={schemaVersion} (we are the leader; local record suffices)");
                        return;
                    }
                }
                else
                {
                    SchemaAckDelivery outcome = await sender.SendSchemaAckAsync(leader, db, localEndpoint, report, cts.Token).ConfigureAwait(false);

                    switch (outcome)
                    {
                        case SchemaAckDelivery.Accepted:
                            Diagnostics.SchemaDiag.Log($"ACK-SENT node={localEndpoint} to={leader} db={db} ver={schemaVersion}");
                            return; // delivered to the leader

                        case SchemaAckDelivery.NotLeader:
                            Diagnostics.SchemaDiag.Log($"ACK-REFUSED node={localEndpoint} by={leader} db={db} ver={schemaVersion} (not the leader; trying another replica)");
                            (refuted ??= new(StringComparer.Ordinal)).Add(leader);
                            tryNextReplicaAtOnce = NextUntriedReplica(ReplicaEndpoints(partitionId), refuted, localEndpoint) is not null;
                            break;

                        default:
                            Diagnostics.SchemaDiag.Log($"ACK-ERR node={localEndpoint} to={leader} db={db} ver={schemaVersion} attempt={attempt} outcome={outcome}");
                            break;
                    }
                }
            }
            catch (Exception ex)
            {
                Diagnostics.SchemaDiag.Log($"ACK-ERR node={localEndpoint} db={db} ver={schemaVersion} attempt={attempt} ex={ex.GetType().Name}:{ex.Message}");
                // Transient (leader churn, transport, timeout) — fall through to backoff and retry.
            }

            if (tryNextReplicaAtOnce)
                continue; // a refusal is an answer, not a failure: no backoff before the next replica

            int delay = Math.Min(500, 50 * (1 << Math.Min(attempt, 4)));
            attempt++;
            try { await Task.Delay(delay).ConfigureAwait(false); }
            catch { return; }
        }

        Diagnostics.SchemaDiag.Log($"ACK-GIVEUP node={localEndpoint} db={db} ver={schemaVersion} (deadline reached without delivering)");
    }

    /// <summary>
    /// The first replica of a partition that has not refused an ack and is not this node, or null when
    /// every other replica refused. The local node is skipped because an ack to itself is the local
    /// record, which the caller already holds.
    /// </summary>
    private static string? NextUntriedReplica(IReadOnlyList<string> replicas, HashSet<string> refuted, string localEndpoint)
    {
        foreach (string replica in replicas)
        {
            if (string.Equals(replica, localEndpoint, StringComparison.Ordinal))
                continue;

            if (!refuted.Contains(replica))
                return replica;
        }

        return null;
    }

    /// <summary>
    /// The schema version <paramref name="nodeEndpoint"/> last acknowledged for <paramref name="db"/>
    /// on this node's tracker, or null when no ack from it was recorded here. A test seam: it lets a
    /// test assert that an ack from a node outside the schema partition's replica set reached the
    /// leader, which the gate alone cannot show because it skips a live member without a record.
    /// </summary>
    internal long? GetRecordedSchemaAck(string db, string nodeEndpoint) => schemaAcks.TryGetAckedVersion(db, nodeEndpoint);

    /// <summary>
    /// As <see cref="GetRecordedSchemaAck"/>, with the write-shape fences the node reported as waiting.
    /// A test seam.
    /// </summary>
    internal SchemaAckReport? GetRecordedSchemaReport(string db, string nodeEndpoint) => schemaAcks.TryGetReport(db, nodeEndpoint);

    /// <summary>
    /// The schema version this node has applied for <paramref name="db"/>, or null when this node does
    /// not hold the database open. This is what a peer's pull probe
    /// (<see cref="ISchemaAckSender.ProbeSchemaAppliedAsync"/>) answers with. The local record is
    /// written when the database is registered for schema apply and after every apply, and dropped by
    /// <see cref="ForgetSchemaAcks"/> when the database is closed or evicted, so its absence is the
    /// "not open" answer rather than a gap.
    /// </summary>
    internal long? GetLocalSchemaApplied(string db) => schemaAcks.TryGetAckedVersion(db, Raft.GetLocalEndpoint());

    /// <summary>
    /// As <see cref="GetLocalSchemaApplied"/>, with the fences of this node that still wait for commits
    /// in flight. The full answer to a peer's pull probe.
    /// </summary>
    internal SchemaAckReport? GetLocalSchemaReport(string db) => schemaAcks.TryGetReport(db, Raft.GetLocalEndpoint());

    /// <summary>
    /// The set of nodes the schema ack gate must wait on. Always includes the local node.
    /// In cluster mode: local endpoint plus every active peer. In standalone mode: only the
    /// local endpoint — <c>GetNodes()</c> returns phantom witness nodes used by the embedded
    /// Raft for quorum and must not appear in the ack gate.
    /// <para>
    /// <b>Infinite lease (opt-in via config <c>-1</c>):</b> every configured Raft peer — the
    /// gate waits for every member, so a crashed-but-configured node freezes DDL until the ack
    /// timeout. Strictest (never false-evicts) but not live under a node failure.
    /// </para>
    /// <para>
    /// <b>Finite lease (the default — 30 s):</b> live peers are sourced from the leader's real Raft activity view
    /// (<see cref="Kommander.IRaft.GetActiveNodes"/>) within the lease window. A peer the leader
    /// has not heard from within the lease is presumed dead and excluded from the gate, so DDL
    /// completes without it; a slow-but-alive peer (still answering Raft, even if not applying
    /// schema deltas) stays active and must still ack — no false eviction. The gate runs on the
    /// schema leader (the proposer), so <c>GetActiveNodes</c> reflects its follower reachability.
    /// </para>
    /// </summary>
    private IReadOnlyCollection<string> GetLiveSchemaNodes() => GetLiveSchemaNodes(reached: null);

    /// <summary>
    /// The live set, widened by the peers that answered a pull probe during the current gate.
    ///
    /// <para><b>Why the Raft view alone is not enough.</b> <see cref="Kommander.IRaft.GetActiveNodes"/>
    /// is built from the replication acks this node receives as a leader, so it lists the followers
    /// of the partitions this node leads and nothing else. Under replica placement a peer that shares
    /// no partition with this node is absent from it however alive it is, and a gate that trusted the
    /// view alone returned before such a peer had applied the DDL. A peer that answered a probe is
    /// live by direct evidence and is a member for the rest of this gate.</para>
    /// </summary>
    private IReadOnlyCollection<string> GetLiveSchemaNodes(IReadOnlyCollection<string>? reached)
    {
        if (!isClusterMode)
            return [Raft.GetLocalEndpoint()];

        List<string> members = [Raft.GetLocalEndpoint()];

        if (SchemaAckLiveNodeLease == Timeout.InfiniteTimeSpan)
        {
            foreach (RaftNode peer in Raft.GetNodes())
                members.Add(peer.Endpoint);
        }
        else
        {
            members.AddRange(Raft.GetActiveNodes(SchemaAckLiveNodeLease));
        }

        if (reached is not null)
        {
            foreach (string peer in reached)
            {
                if (!members.Contains(peer))
                    members.Add(peer);
            }
        }

        return members;
    }

    /// <summary>
    /// Asks a peer which extension builds it loaded, through the same node-to-node channel as the
    /// schema-ack pull probe. Null when this node has no such channel (standalone, or before the
    /// transport is wired); read when a statement needs it, because the transport is installed after
    /// the engine is built.
    /// </summary>
    internal CamusDB.Core.CommandsExecutor.IExtensionPeerProbe? ExtensionPeerProbe =>
        isClusterMode ? schemaAckSender as CamusDB.Core.CommandsExecutor.IExtensionPeerProbe : null;

    /// <summary>
    /// Asks a peer for the highest schema op its build knows, through the same channel as
    /// <see cref="ExtensionPeerProbe"/> and for the same reasons read late (see
    /// <see cref="CamusDB.Core.Catalogs.Replication.SchemaOpsPeerGate"/>). Null in standalone mode and before the
    /// transport is wired.
    /// </summary>
    internal CamusDB.Core.CommandsExecutor.ISchemaOpsPeerProbe? SchemaOpsPeerProbe =>
        isClusterMode ? schemaAckSender as CamusDB.Core.CommandsExecutor.ISchemaOpsPeerProbe : null;

    /// <summary>Every configured peer except the local node: the nodes the extension and schema-ops checks ask.</summary>
    internal IReadOnlyList<string> GetRosterPeerEndpoints() => GetRosterPeers();

    /// <summary>Every configured peer except the local node; the universe a gate may discover members in.</summary>
    private IReadOnlyList<string> GetRosterPeers()
    {
        string localEndpoint = Raft.GetLocalEndpoint();
        IList<RaftNode> nodes = Raft.GetNodes();
        List<string> peers = new(nodes.Count);

        foreach (RaftNode peer in nodes)
        {
            if (!string.Equals(peer.Endpoint, localEndpoint, StringComparison.Ordinal))
                peers.Add(peer.Endpoint);
        }

        return peers;
    }

    private IReadOnlyCollection<string> GetRaftActivePeers()
        => SchemaAckLiveNodeLease == Timeout.InfiniteTimeSpan
            ? GetRosterPeers()
            : Raft.GetActiveNodes(SchemaAckLiveNodeLease);

    /// <summary>
    /// How long one pull probe may take before the peer counts as unreachable for that round. Bounds
    /// the discovery round that runs before the gate first evaluates, so a dead peer delays a DDL by
    /// at most this once.
    /// </summary>
    private static readonly TimeSpan SchemaAckProbeTimeout = TimeSpan.FromSeconds(2);

    /// <summary>
    /// Cadence at which a waiting gate asks the members still behind for their applied version. The
    /// same resolution as the tracker's liveness re-check; a pushed ack wakes the gate sooner.
    /// </summary>
    private static readonly TimeSpan SchemaAckProbeInterval = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// Waits until <paramref name="schemaVersion"/> has been applied on all live schema nodes, with
    /// the quorum backstop as a liveness escape hatch. "Live" is the union of this node's Raft
    /// activity view and the peers that answer a direct probe during the gate, and "applied" is
    /// learned from pushed acks and from those probes alike — see <see cref="SchemaAckProber"/> for
    /// why both halves are needed. Correct on any node, not only the schema leader: a node that
    /// proposed through the entry forwarder receives no pushed acks, and the probes carry it.
    /// </summary>
    /// <param name="enforceFullConvergence">
    /// When <see langword="true"/> the quorum backstop is disabled — the gate waits for every
    /// live node to ack, regardless of <see cref="SchemaAckQuorumBackstopDelay"/>. Use this
    /// for the <em>pre-proposal</em> gate that enforces the two-version safety invariant:
    /// allowing quorum-only convergence there lets a proposer advance N→N+1 while a minority
    /// sits at N−1, breaking the invariant and risking schema mis-decode on those nodes. The
    /// quorum backstop is appropriate only for the <em>post-commit</em> ack gate (after the
    /// log entry is already durable), where it bounds DDL latency without affecting safety. The
    /// post-commit gates of a transaction's change set are the exception: the commit of its rows, and
    /// the success it reports, depend on every live node (see <c>SchemaChangePublisher</c>).
    /// </param>
    /// <remarks>
    /// This overload waits for every write-shape fence at or below the version, the strictest scope.
    /// </remarks>
    public Task<bool> WaitForSchemaAcksAsync(
        string db,
        long schemaVersion,
        TimeSpan timeout,
        TimeSpan? liveNodeLease = null,
        bool enforceFullConvergence = false,
        CancellationToken cancellationToken = default
    ) => WaitForSchemaAcksAsync(db, schemaVersion, timeout, liveNodeLease, enforceFullConvergence, cancellationToken, SchemaAckScope.EveryFence);

    /// <summary>
    /// As <see cref="WaitForSchemaAcksAsync(string, long, TimeSpan, TimeSpan?, bool, CancellationToken)"/>,
    /// with the scope of the acknowledgement named by the caller.
    /// </summary>
    /// <param name="scope">
    /// What counts as an ack beside the applied version (<see cref="SchemaAckScope"/>). A node always
    /// reports the version it applied; a commit in flight that was planned before it is reported as a
    /// fence on the tables it wrote, for as long as it has no outcome. Pass the narrowest scope that
    /// covers what follows the gate. <see cref="SchemaAckScope.EveryFence"/> waits for every fence at or
    /// below the version, so one commit without an outcome on one table fails the gate until its session
    /// can no longer be alive.
    /// </param>
    internal async Task<bool> WaitForSchemaAcksAsync(
        string db,
        long schemaVersion,
        TimeSpan timeout,
        TimeSpan? liveNodeLease,
        bool enforceFullConvergence,
        CancellationToken cancellationToken,
        SchemaAckScope scope
    ) => (await WaitForSchemaGateAsync(db, schemaVersion, timeout, enforceFullConvergence, cancellationToken, scope).ConfigureAwait(false)).Passed;

    /// <summary>
    /// As <see cref="WaitForSchemaAcksAsync(string, long, TimeSpan, TimeSpan?, bool, CancellationToken, SchemaAckScope)"/>,
    /// and answers how the gate ended and which live nodes it still waited for. A caller that words its
    /// refusal by the outcome uses this: <see cref="LastGateOutcome"/> is shared by every gate of this
    /// node and can be the outcome of another one.
    /// </summary>
    internal async Task<SchemaGateResult> WaitForSchemaGateAsync(
        string db,
        long schemaVersion,
        TimeSpan timeout,
        bool enforceFullConvergence,
        CancellationToken cancellationToken,
        SchemaAckScope scope
    )
    {
        TimeSpan backstopDelay = enforceFullConvergence
            ? Timeout.InfiniteTimeSpan
            : SchemaAckQuorumBackstopDelay;

        // The pull half of the gate. Pushed acks alone leave the gate blind to a peer whose ack was
        // lost or went to a previous leader, and to a peer that Raft activity on this node never
        // shows; the prober asks such peers directly. See SchemaAckProber for the full reasoning.
        // Standalone has no peers, and a node without an ack transport has no way to ask.
        ISchemaAckSender? sender = isClusterMode ? schemaAckSender : null;
        SchemaAckProber? prober = sender is null
            ? null
            : new SchemaAckProber(
                sender, schemaAcks, db, schemaVersion, Raft.GetLocalEndpoint(),
                GetRosterPeers, GetRaftActivePeers, SchemaAckProbeTimeout, scope);

        if (prober is not null)
            await prober.DiscoverAsync(cancellationToken).ConfigureAwait(false);

        // The other half of the schema lease: a roster node that is not live is skipped only while this
        // gate holds its lease lock. See SchemaLeaseFencer.
        SchemaLeaseFencer? fencer = isClusterMode && SchemaAckLiveNodeLease != Timeout.InfiniteTimeSpan
            ? new SchemaLeaseFencer(Kahuna, db, Raft.GetLocalEndpoint(), GetRosterPeers, logger: null)
            : null;

        IReadOnlyCollection<string> ReachableMembers() => GetLiveSchemaNodes(prober?.Reached);

        IReadOnlyCollection<string> LiveMembers()
        {
            IReadOnlyCollection<string> reachable = ReachableMembers();

            if (fencer?.Unfenced is not { Count: > 0 } unfenced)
                return reachable;

            List<string> members = new(reachable.Count + unfenced.Count);
            members.AddRange(reachable);

            foreach (string peer in unfenced)
            {
                if (!reachable.Contains(peer))
                    members.Add(peer);
            }

            return members;
        }

        // Heard: the peer answered a probe of this gate, or this node holds its acknowledgement.
        Func<string, bool> HeardPeers()
        {
            IReadOnlyCollection<string> reached = prober?.Reached ?? [];
            return peer => reached.Contains(peer) || schemaAcks.TryGetReport(db, peer) is not null;
        }

        if (fencer is not null)
            await fencer.RoundAsync(ReachableMembers(), HeardPeers(), cancellationToken).ConfigureAwait(false);

        IReadOnlyCollection<string> liveMembers = LiveMembers();

        if (Diagnostics.SchemaDiag.Enabled)
            Diagnostics.SchemaDiag.Log(
                $"GATE-WAIT leader={Raft.GetLocalEndpoint()} db={db} ver={schemaVersion} scope={scope.Kind} " +
                $"timeoutMs={(long)timeout.TotalMilliseconds} " +
                $"backstopMs={(backstopDelay == Timeout.InfiniteTimeSpan ? "∞" : ((long)backstopDelay.TotalMilliseconds).ToString())} " +
                $"liveMembers=[{string.Join(",", liveMembers)}]");

        using CancellationTokenSource probing = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        Task probeLoop = prober is null
            ? Task.CompletedTask
            : prober.RunUntilCancelledAsync(LiveMembers, SchemaAckProbeInterval, probing.Token);

        Task fenceLoop = fencer is null
            ? Task.CompletedTask
            : fencer.RunUntilCancelledAsync(ReachableMembers, HeardPeers, SchemaAckProbeInterval, probing.Token);

        SchemaAckOutcome outcome;
        try
        {
            outcome = await schemaAcks.WaitForAllLiveAsync(
                db,
                schemaVersion,
                timeout,
                LiveMembers,
                // Liveness is carried by membership (GetLiveSchemaNodes filters dead peers out of
                // the set via Raft activity, and adds the peers that answered a probe). The tracker
                // must NOT also expire members on its apply-derived LastSeen — that would false-evict
                // a Raft-alive node that is merely slow to apply a schema delta. So the tracker waits
                // for every live member to ack, with the quorum backstop as the liveness escape
                // hatch (post-commit gate only).
                Timeout.InfiniteTimeSpan,
                backstopDelay,
                cancellationToken,
                scope,
                // A node this gate cannot reach, and whose schema lease it does not hold, blocks it.
                fencer is null ? null : () => fencer.Unfenced
            ).ConfigureAwait(false);
        }
        finally
        {
            probing.Cancel();
            await probeLoop.ConfigureAwait(false);
            await fenceLoop.ConfigureAwait(false);

            // The gate is over. A fenced node that comes back takes its lease and reloads the schema.
            if (fencer is not null)
                await fencer.ReleaseAsync().ConfigureAwait(false);
        }

        if (Diagnostics.SchemaDiag.Enabled)
            Diagnostics.SchemaDiag.Log(
                $"GATE-{outcome.ToString().ToUpperInvariant()} leader={Raft.GetLocalEndpoint()} db={db} ver={schemaVersion} " +
                $"liveMembers=[{string.Join(",", LiveMembers())}]");

        LastGateOutcome = outcome;

        // Capture who lagged (for the DDL warning) and bump the always-on metric. On full
        // convergence there are no laggards and no backstop activation.
        IReadOnlyList<string> laggards = [];

        if (outcome != SchemaAckOutcome.FullConvergence)
        {
            laggards = schemaAcks.GetLaggingNodes(db, schemaVersion, LiveMembers(), scope);

            if (outcome == SchemaAckOutcome.QuorumBackstop)
                Diagnostics.SchemaMetrics.RecordQuorumBackstop();
        }

        LastGateLaggards = laggards;

        return new SchemaGateResult(outcome, laggards);
    }

    /// <summary>
    /// Registers a callback that fires when THIS node becomes the schema leader for
    /// <paramref name="db"/>. Useful for coordinator resume on leader change.
    /// Returns an <see cref="IDisposable"/> that unhooks the handler on dispose.
    /// </summary>
    public IDisposable RegisterSchemaLeaderCallback(string db, Func<Task> onBecameLeader)
    {
        ArgumentNullException.ThrowIfNull(onBecameLeader);

        int schemaPartition = SchemaLogPartition(db);
        string localEndpoint = Raft.GetLocalEndpoint();

        Func<int, string, Task<bool>> handler = (partitionId, leaderEndpoint) =>
        {
            if (partitionId == schemaPartition &&
                string.Equals(leaderEndpoint, localEndpoint, StringComparison.Ordinal))
            {
                // Fire on the thread pool so the Raft actor is not blocked while the
                // coordinator reads from KV and replicates schema changes back through Raft.
                _ = Task.Run(onBecameLeader);
            }
            return Task.FromResult(true);
        };

        Raft.OnLeaderChanged += handler;
        return new LeaderCallbackSubscription(Raft, handler);
    }

    public IDisposable RegisterSchemaApply(
        Func<int, byte[], Task<bool>> onApply,
        Func<int, byte[], Task<bool>> onRestore,
        string? db = null,
        Func<Task>? onRestoreFinished = null
    )
    {
        ArgumentNullException.ThrowIfNull(onApply);
        ArgumentNullException.ThrowIfNull(onRestore);

        // Call onApply / onRestore directly rather than via Task.Run. Kommander awaits
        // the returned Task from its Raft state machine thread (a Nixie actor thread that is
        // already a thread pool thread). Dispatching another Task.Run from that context adds
        // a redundant thread pool hop and causes starvation when many partitions commit
        // concurrently: all state machines block waiting for Task.Run slots that other
        // blocked state machines are consuming, matching the thread pool injector rate (~1/s).
        // Calling inline is safe because onApply/onRestore are async and yield on their own
        // internal awaits (semaphores, KV writes) without ever blocking the thread pool.
        Func<int, RaftLog, Task<bool>> applyHandler = async (partitionId, log) =>
        {
            if (log.LogType != SchemaChangeLogType)
                return true;

            return await onApply(partitionId, log.LogData ?? []).ConfigureAwait(false);
        };

        Func<int, RaftLog, Task<bool>> restoreHandler = async (partitionId, log) =>
        {
            if (log.LogType != SchemaChangeLogType)
                return true;

            return await onRestore(partitionId, log.LogData ?? []).ConfigureAwait(false);
        };

        Raft.OnReplicationReceived += applyHandler;
        Raft.OnLogRestored += restoreHandler;

        // Wire the restore-finished callback. Two cases:
        //
        // A) Restore not yet complete when we subscribe (mid-restore or pre-restore):
        //    The subscriber's OnLogRestored handler receives live entries as they arrive.
        //    When restore completes, OnRestoreFinished fires → drain any entries that were
        //    buffered before this subscriber registered (mid-restore early entries), replay
        //    them, then call onRestoreFinished. Drain-once guard prevents a second open from
        //    re-firing onRestoreFinished on an already-current checkpoint.
        //
        // B) Restore already complete when we subscribe (post-StartAsync open, the common case):
        //    Handled below after subscription registration — drain buffer + fire callback there.
        Action<int>? restoreFinishedHandler = null;
        if (onRestoreFinished is not null && db is not null)
        {
            int schemaPartition = SchemaLogPartition(db);
            restoreFinishedHandler = (partitionId) =>
            {
                if (partitionId != schemaPartition)
                    return;

                // Drain buffered entries that arrived before this subscriber registered
                // (mid-restore case: subscriber saw only the tail via OnLogRestored).
                // The buffer is copied, not removed: other databases sharing this partition
                // drain the same entries for themselves when they open.
                List<byte[]>? buffered;
                bool shouldFire;
                lock (_walRestoreBufferLock)
                {
                    shouldFire = _walRestoreDrainedSubscribers.Add((schemaPartition, db));
                    buffered = shouldFire && _walRestoreBuffer.TryGetValue(schemaPartition, out List<byte[]>? list)
                        ? [.. list]
                        : null;
                }

                if (!shouldFire)
                    return;

                _ = Task.Run(async () =>
                {
                    if (buffered is not null)
                        foreach (byte[] entry in buffered)
                            await onRestore(schemaPartition, entry).ConfigureAwait(false);
                    await onRestoreFinished().ConfigureAwait(false);
                });
            };
            Raft.OnRestoreFinished += restoreFinishedHandler;
        }

        SchemaApplySubscription subscription = new(this, Raft, applyHandler, restoreHandler, restoreFinishedHandler);
        lock (schemaSubscriptionsSync)
            schemaSubscriptions.Add(subscription);

        // Late-subscriber replay (case B): if the schema partition's WAL restore already
        // completed before this subscriber registered (the common cluster startup order where
        // OpenDatabase runs after WaitForLeaderAsync), drain the buffer and fire onRestoreFinished
        // so the subscriber catches up to the WAL head.
        // Drain-once guard, per (partition, database): a previous open of THIS database already
        // replayed the buffer, skip; a previous open of ANOTHER database on the same partition
        // replayed only its own entries, so this database still gets its replay. The buffer is
        // copied, not removed, for the same reason.
        if (db is not null)
        {
            int schemaPartition = SchemaLogPartition(db);
            List<byte[]>? buffered;
            bool shouldDrain;
            lock (_walRestoreBufferLock)
            {
                shouldDrain = _walRestoreCompletedPartitions.Contains(schemaPartition) &&
                              _walRestoreDrainedSubscribers.Add((schemaPartition, db));
                buffered = shouldDrain && _walRestoreBuffer.TryGetValue(schemaPartition, out List<byte[]>? list)
                    ? [.. list]
                    : null;
            }

            if (shouldDrain)
            {
                // Replay buffered WAL restore entries then fire restore-finished.  Runs on a
                // separate task so RegisterSchemaApply returns promptly and the caller (e.g.
                // DatabaseOpener.LoadDatabase) can proceed.  The schema semaphore inside
                // RestoreAsync serialises each entry; a concurrent live OnReplicationReceived
                // delta that interleaves is handled by ApplyAsync's idempotency checks
                // (benign skip or loud "out of order" throw — not silent corruption).
                _ = Task.Run(async () =>
                {
                    if (buffered is not null)
                        foreach (byte[] entry in buffered)
                            await onRestore(schemaPartition, entry).ConfigureAwait(false);

                    if (onRestoreFinished is not null)
                        await onRestoreFinished().ConfigureAwait(false);
                });
            }
        }

        return subscription;
    }

    /// <summary>
    /// Subscribes internal buffer handlers so that schema-log WAL restore entries that fire
    /// before any <see cref="RegisterSchemaApply"/> subscriber is registered are captured and
    /// replayed to the late subscriber by <see cref="RegisterSchemaApply"/>. Called once from
    /// each constructor immediately after the <see cref="EmbeddedKahunaNode"/> is created.
    /// </summary>
    private void WireWalRestoreBuffer()
    {
        _walRestoreLogHandler = (partitionId, log) =>
        {
            if (log.LogType != SchemaChangeLogType || log.LogData is null)
                return Task.FromResult(true);

            lock (_walRestoreBufferLock)
            {
                // Buffer unconditionally: OnLogRestored only fires during the startup WAL restore,
                // and the buffer must survive the first drain because every database sharing this
                // partition replays it independently (drains are keyed per partition AND database).
                if (!_walRestoreBuffer.TryGetValue(partitionId, out List<byte[]>? list))
                    _walRestoreBuffer[partitionId] = list = new();

                list.Add(log.LogData);
            }

            return Task.FromResult(true);
        };

        _walRestoreFinishedHandler = (partitionId) =>
        {
            lock (_walRestoreBufferLock)
                _walRestoreCompletedPartitions.Add(partitionId);
        };

        Raft.OnLogRestored += _walRestoreLogHandler;
        Raft.OnRestoreFinished += _walRestoreFinishedHandler;
    }

    // ── Cluster-settings log ──────────────────────────────────────────────────────────────────
    //
    // A second consumer log type on the same generic Raft hooks the schema log rides. The shape
    // mirrors the schema plumbing (propose-with-explicit-commit, local fan-out after quorum,
    // late-subscriber WAL-restore buffer) but the machinery is deliberately separate: settings
    // traffic lives on one fixed partition, has exactly one subscriber (the cluster-settings
    // service), and must never perturb the heavily-exercised schema paths.

    /// <summary>
    /// Resolves the single Raft partition that carries every cluster-settings log entry — the same
    /// prefix-hash routing the schema log uses, so ordering comes from one partition's commit
    /// order. Unlike <see cref="SchemaLogPartition"/>, a resolution to the reserved partition 0
    /// cannot throw here: the settings partition must exist in every deployment, so 0 is remapped
    /// deterministically to partition 1 (which every layout has). The remap is a pure function of
    /// values all nodes share — the fixed prefix and the shared partition layout — so every node
    /// proposes onto the same partition.
    /// </summary>
    public int ClusterSettingsLogPartition()
    {
        int partitionId = Raft.GetPrefixPartitionKey(ClusterSettingsPrefix);
        return partitionId == 0 ? 1 : partitionId;
    }

    /// <summary>
    /// Whether this node currently leads the cluster-settings partition — the node that may
    /// propose setting changes. Followers forward to the leader instead.
    /// </summary>
    public async Task<bool> AmIClusterSettingsLeaderAsync(CancellationToken cancellationToken = default)
        => await AmILeaderOfPartitionAsync(ClusterSettingsLogPartition(), cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Resolves the current leader endpoint of the cluster-settings partition, from the placement
    /// view on a node that does not host it (see <see cref="ResolvePartitionLeaderAsync"/>).
    /// </summary>
    public async Task<string> WaitForClusterSettingsLeaderAsync(CancellationToken cancellationToken = default)
        => await ResolvePartitionLeaderAsync(ClusterSettingsLogPartition(), cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Proposes one cluster-settings entry on the settings partition and applies it locally after
    /// the quorum commit. Leader-only: callers that are not the settings leader get
    /// <see cref="SchemaReplicationOutcome.NotLeader"/> back and must forward the request at the
    /// command layer (over the authenticated internal route), mirroring how DDL forwards — there
    /// is deliberately no raw-entry forwarding here.
    /// </summary>
    public async Task<SchemaReplicationResult> ReplicateClusterSettingsChangeAsync(
        byte[] entry, 
        CancellationToken cancellationToken = default
    )
    {
        int partitionId = ClusterSettingsLogPartition();
        string leader = await ResolvePartitionLeaderAsync(partitionId, cancellationToken).ConfigureAwait(false);

        if (!await AmILeaderOfPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false))
            return new(SchemaReplicationOutcome.NotLeader, partitionId, leader: leader);

        RaftReplicationResult proposal;
        try
        {
            proposal = await Raft.ReplicateLogs(
                partitionId,
                ClusterSettingsLogType,
                entry,
                autoCommit: false,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (PartitionNotHostedException)
        {
            // A replica move took the partition away between the leadership check and the proposal.
            return new(SchemaReplicationOutcome.NotLeader, partitionId, leader: leader);
        }

        if (!proposal.Success)
            return new(ToOutcome(proposal.Status), partitionId, proposal.LogIndex, leader, proposal.Status.ToString());

        (bool committed, RaftOperationStatus status, long commitLogId) =
            await Raft.CommitLogs(partitionId, proposal.TicketId, cancellationToken).ConfigureAwait(false);

        if (committed && status == RaftOperationStatus.Success)
        {
            await InvokeLocalClusterSettingsApplyAsync(partitionId, entry).ConfigureAwait(false);
            return new(SchemaReplicationOutcome.Committed, partitionId, commitLogId, leader, status.ToString());
        }

        await Raft.RollbackLogs(partitionId, proposal.TicketId, cancellationToken).ConfigureAwait(false);
        return new(ToOutcome(status), partitionId, proposal.LogIndex, leader, status.ToString());
    }

    /// <summary>
    /// Subscribes the cluster-settings service to committed and WAL-restored settings entries,
    /// with the same late-subscriber catch-up the schema log has: entries restored before the
    /// service registered are buffered by <see cref="WireSettingsRestoreBuffer"/> and replayed
    /// here, then <paramref name="onRestoreFinished"/> fires exactly once. Without that replay a
    /// node that was down during a change and received it during WAL restore would silently miss
    /// it — the exact window the settings feature's catch-up guarantee covers.
    /// </summary>
    public IDisposable RegisterClusterSettingsApply(
        Func<int, byte[], Task<bool>> onApply,
        Func<int, byte[], Task<bool>> onRestore,
        Func<Task>? onRestoreFinished = null)
    {
        ArgumentNullException.ThrowIfNull(onApply);
        ArgumentNullException.ThrowIfNull(onRestore);

        // Called inline rather than via Task.Run for the same starvation reason RegisterSchemaApply
        // documents: Kommander awaits these from its Nixie actor thread.
        Func<int, RaftLog, Task<bool>> applyHandler = async (partitionId, log) =>
        {
            if (log.LogType != ClusterSettingsLogType)
                return true;

            return await onApply(partitionId, log.LogData ?? []).ConfigureAwait(false);
        };

        Func<int, RaftLog, Task<bool>> restoreHandler = async (partitionId, log) =>
        {
            if (log.LogType != ClusterSettingsLogType)
                return true;

            return await onRestore(partitionId, log.LogData ?? []).ConfigureAwait(false);
        };

        Raft.OnReplicationReceived += applyHandler;
        Raft.OnLogRestored += restoreHandler;

        int settingsPartition = ClusterSettingsLogPartition();

        // Mid-restore case: restore has not finished when the service subscribes; drain when it does.
        Action<int>? restoreFinishedHandler = null;
        if (onRestoreFinished is not null)
        {
            restoreFinishedHandler = (partitionId) =>
            {
                if (partitionId != settingsPartition)
                    return;

                List<byte[]>? buffered = DrainSettingsRestoreBuffer();
                if (buffered is null)
                    return;

                _ = Task.Run(async () =>
                {
                    foreach (byte[] entry in buffered)
                        await onRestore(settingsPartition, entry).ConfigureAwait(false);
                    await onRestoreFinished().ConfigureAwait(false);
                });
            };
            Raft.OnRestoreFinished += restoreFinishedHandler;
        }

        ClusterSettingsSubscription subscription = new(this, Raft, applyHandler, restoreHandler, restoreFinishedHandler);
        lock (settingsSubscriptionsSync)
            settingsSubscriptions.Add(subscription);

        // Post-restore case (the common startup order): the settings partition already finished
        // restoring — drain the buffer now and fire onRestoreFinished so the subscriber catches up.
        bool alreadyCompleted;
        lock (_settingsRestoreLock)
            alreadyCompleted = _settingsRestoreCompleted && !_settingsRestoreDrained;

        if (alreadyCompleted)
        {
            List<byte[]>? buffered = DrainSettingsRestoreBuffer();
            if (buffered is not null)
            {
                _ = Task.Run(async () =>
                {
                    foreach (byte[] entry in buffered)
                        await onRestore(settingsPartition, entry).ConfigureAwait(false);

                    if (onRestoreFinished is not null)
                        await onRestoreFinished().ConfigureAwait(false);
                });
            }
        }

        return subscription;
    }

    /// <summary>
    /// Consumes the buffered settings-restore entries exactly once; null when another subscriber
    /// already drained them (the drain-once guard that keeps a re-subscribe from replaying).
    /// </summary>
    private List<byte[]>? DrainSettingsRestoreBuffer()
    {
        lock (_settingsRestoreLock)
        {
            if (_settingsRestoreDrained)
                return null;

            _settingsRestoreDrained = true;
            List<byte[]> buffered = [.. _settingsRestoreBuffer];
            _settingsRestoreBuffer.Clear();
            return buffered;
        }
    }

    /// <summary>
    /// Buffers cluster-settings WAL-restore entries that fire before the settings service has
    /// subscribed, exactly as <see cref="WireWalRestoreBuffer"/> does for the schema log. Wired
    /// once from each constructor.
    /// </summary>
    private void WireSettingsRestoreBuffer()
    {
        _settingsRestoreLogHandler = (partitionId, log) =>
        {
            if (log.LogType != ClusterSettingsLogType || log.LogData is null)
                return Task.FromResult(true);

            lock (_settingsRestoreLock)
            {
                if (_settingsRestoreDrained)
                    return Task.FromResult(true);

                _settingsRestoreBuffer.Add(log.LogData);
            }

            return Task.FromResult(true);
        };

        // Completion is recorded for every partition rather than resolving the settings partition
        // here: partition routing is not queryable until the node starts, and recording a boolean
        // per event is harmless — the drain paths check the settings partition themselves.
        _settingsRestoreFinishedHandler = (partitionId) =>
        {
            lock (_settingsRestoreLock)
                _settingsRestoreCompleted = true;
        };

        Raft.OnLogRestored += _settingsRestoreLogHandler;
        Raft.OnRestoreFinished += _settingsRestoreFinishedHandler;
    }

    /// <summary>
    /// Fans one committed settings entry out to the local subscribers, exactly as
    /// <see cref="InvokeLocalSchemaApplyAsync"/> does for schema deltas: the proposer applies
    /// locally only after the quorum commit, through the same filtered handler live replication
    /// uses.
    /// </summary>
    private async Task InvokeLocalClusterSettingsApplyAsync(int partitionId, byte[] entry)
    {
        List<ClusterSettingsSubscription> subscriptions;
        lock (settingsSubscriptionsSync)
            subscriptions = [.. settingsSubscriptions];

        foreach (ClusterSettingsSubscription subscription in subscriptions)
            await subscription.Apply(partitionId, entry).ConfigureAwait(false);
    }

    internal void RemoveSettingsSubscription(ClusterSettingsSubscription subscription)
    {
        lock (settingsSubscriptionsSync)
            settingsSubscriptions.Remove(subscription);
    }

    public async ValueTask DisposeAsync()
    {
        // Unregister all event handlers before stopping the node so Raft's delegate chains
        // release references to this EmbeddedKahuna instance and its captured state. Without
        // this, the Raft object (inside EmbeddedKahunaNode) holds the handler delegates alive
        // via its event fields, keeping EmbeddedKahuna (and its _walRestoreBuffer / schema
        // subscriptions) reachable — and any SQLite connections they reference uncloseable.
        if (_walRestoreLogHandler is not null)
        {
            Raft.OnLogRestored -= _walRestoreLogHandler;
            _walRestoreLogHandler = null;
        }

        if (_walRestoreFinishedHandler is not null)
        {
            Raft.OnRestoreFinished -= _walRestoreFinishedHandler;
            _walRestoreFinishedHandler = null;
        }

        if (_settingsRestoreLogHandler is not null)
        {
            Raft.OnLogRestored -= _settingsRestoreLogHandler;
            _settingsRestoreLogHandler = null;
        }

        if (_settingsRestoreFinishedHandler is not null)
        {
            Raft.OnRestoreFinished -= _settingsRestoreFinishedHandler;
            _settingsRestoreFinishedHandler = null;
        }

        // Same reference-release reasoning as the schema subscriptions below.
        List<ClusterSettingsSubscription> settingsSubs;
        lock (settingsSubscriptionsSync)
        {
            settingsSubs = [.. settingsSubscriptions];
            settingsSubscriptions.Clear();
        }
        foreach (ClusterSettingsSubscription sub in settingsSubs)
            sub.Dispose();

        lock (_settingsRestoreLock)
            _settingsRestoreBuffer.Clear();

        // Dispose all schema-apply subscriptions (unregisters OnReplicationReceived /
        // OnLogRestored / OnRestoreFinished handlers that capture DatabaseDescriptor objects).
        List<SchemaApplySubscription> subs;
        lock (schemaSubscriptionsSync)
        {
            subs = [.. schemaSubscriptions];
            schemaSubscriptions.Clear();
        }
        foreach (SchemaApplySubscription sub in subs)
            sub.Dispose();

        // Release WAL restore buffer memory.
        lock (_walRestoreBufferLock)
        {
            _walRestoreBuffer.Clear();
            _walRestoreCompletedPartitions.Clear();
            _walRestoreDrainedSubscribers.Clear();
        }

        await node.DisposeAsync().ConfigureAwait(false);
    }

    // -----------------------------------------------------------------------

    private static SchemaReplicationOutcome ToOutcome(RaftOperationStatus status)
    {
        return status switch
        {
            RaftOperationStatus.NodeIsNotLeader or RaftOperationStatus.LeaderInOldTerm => SchemaReplicationOutcome.NotLeader,
            RaftOperationStatus.ProposalTimeout => SchemaReplicationOutcome.Timeout,
            _ => SchemaReplicationOutcome.Failed
        };
    }

    private async Task<SchemaReplicationResult> ReplicateSchemaChangeAsLeaderAsync(
        string db,
        int partitionId,
        string leader,
        byte[] entry,
        CancellationToken cancellationToken
    )
    {
        RaftReplicationResult proposal;
        try
        {
            proposal = await Raft.ReplicateLogs(
                partitionId,
                SchemaChangeLogType,
                entry,
                autoCommit: false,
                cancellationToken: cancellationToken
            ).ConfigureAwait(false);
        }
        catch (PartitionNotHostedException)
        {
            // A replica move took the partition away between the leadership check and the proposal;
            // the caller re-resolves the leader and forwards, exactly as for any not-leader answer.
            return new(SchemaReplicationOutcome.NotLeader, partitionId, leader: ResolveLeaderFromPlacement(partitionId) ?? leader);
        }

        if (!proposal.Success)
            return new(ToOutcome(proposal.Status), partitionId, proposal.LogIndex, leader, proposal.Status.ToString());

        (bool committed, RaftOperationStatus status, long commitLogId) =
            await Raft.CommitLogs(partitionId, proposal.TicketId, cancellationToken).ConfigureAwait(false);

        if (committed && status == RaftOperationStatus.Success)
        {
            await InvokeLocalSchemaApplyAsync(partitionId, entry).ConfigureAwait(false);

            return new(SchemaReplicationOutcome.Committed, partitionId, commitLogId, leader, status.ToString());
        }

        await Raft.RollbackLogs(partitionId, proposal.TicketId, cancellationToken).ConfigureAwait(false);
        return new(ToOutcome(status), partitionId, proposal.LogIndex, leader, status.ToString());
    }

    private async Task InvokeLocalSchemaApplyAsync(int partitionId, byte[] entry)
    {
        List<SchemaApplySubscription> subscriptions;
        lock (schemaSubscriptionsSync)
            subscriptions = [.. schemaSubscriptions];

        foreach (SchemaApplySubscription subscription in subscriptions)
            await subscription.Apply(partitionId, entry).ConfigureAwait(false);
    }

    private void RemoveSchemaSubscription(SchemaApplySubscription subscription)
    {
        lock (schemaSubscriptionsSync)
            schemaSubscriptions.Remove(subscription);
    }

    private sealed class LeaderCallbackSubscription : IDisposable
    {
        private readonly IRaft raft;
        private readonly Func<int, string, Task<bool>> handler;
        private bool disposed;

        public LeaderCallbackSubscription(IRaft raft, Func<int, string, Task<bool>> handler)
        {
            this.raft = raft;
            this.handler = handler;
        }

        public void Dispose()
        {
            if (disposed)
                return;

            disposed = true;
            raft.OnLeaderChanged -= handler;
        }
    }

    private sealed class LeadershipLostSubscription : IDisposable
    {
        private readonly IRaft raft;
        private readonly Func<int, long, Task> handler;
        private bool disposed;

        public LeadershipLostSubscription(IRaft raft, Func<int, long, Task> handler)
        {
            this.raft = raft;
            this.handler = handler;
        }

        public void Dispose()
        {
            if (disposed)
                return;

            disposed = true;
            raft.OnLeadershipLost -= handler;
        }
    }

    private sealed class SchemaApplySubscription : IDisposable
    {
        private readonly EmbeddedKahuna owner;
        private readonly IRaft raft;
        private readonly Func<int, RaftLog, Task<bool>> applyHandler;
        private readonly Func<int, RaftLog, Task<bool>> restoreHandler;
        private readonly Action<int>? restoreFinishedHandler;
        private bool disposed;

        public SchemaApplySubscription(
            EmbeddedKahuna owner,
            IRaft raft,
            Func<int, RaftLog, Task<bool>> applyHandler,
            Func<int, RaftLog, Task<bool>> restoreHandler,
            Action<int>? restoreFinishedHandler = null
        )
        {
            this.owner = owner;
            this.raft = raft;
            this.applyHandler = applyHandler;
            this.restoreHandler = restoreHandler;
            this.restoreFinishedHandler = restoreFinishedHandler;
        }

        public Task<bool> Apply(int partitionId, byte[] entry)
            => applyHandler(partitionId, new() { LogType = SchemaChangeLogType, LogData = entry });

        public void Dispose()
        {
            if (disposed)
                return;

            disposed = true;
            owner.RemoveSchemaSubscription(this);
            raft.OnReplicationReceived -= applyHandler;
            raft.OnLogRestored -= restoreHandler;
            if (restoreFinishedHandler is not null)
                raft.OnRestoreFinished -= restoreFinishedHandler;
        }
    }

    /// <summary>
    /// Settings-log twin of <see cref="SchemaApplySubscription"/>: unhooks the Raft event handlers
    /// on dispose, and lets the proposer's local apply reuse the same filtered handler live
    /// replication uses by synthesizing a <see cref="RaftLog"/> of the settings log type.
    /// </summary>
    internal sealed class ClusterSettingsSubscription : IDisposable
    {
        private readonly EmbeddedKahuna owner;
        private readonly IRaft raft;
        private readonly Func<int, RaftLog, Task<bool>> applyHandler;
        private readonly Func<int, RaftLog, Task<bool>> restoreHandler;
        private readonly Action<int>? restoreFinishedHandler;
        private bool disposed;

        public ClusterSettingsSubscription(
            EmbeddedKahuna owner,
            IRaft raft,
            Func<int, RaftLog, Task<bool>> applyHandler,
            Func<int, RaftLog, Task<bool>> restoreHandler,
            Action<int>? restoreFinishedHandler = null
        )
        {
            this.owner = owner;
            this.raft = raft;
            this.applyHandler = applyHandler;
            this.restoreHandler = restoreHandler;
            this.restoreFinishedHandler = restoreFinishedHandler;
        }

        public Task<bool> Apply(int partitionId, byte[] entry)
            => applyHandler(partitionId, new() { LogType = ClusterSettingsLogType, LogData = entry });

        public void Dispose()
        {
            if (disposed)
                return;

            disposed = true;
            owner.RemoveSettingsSubscription(this);
            raft.OnReplicationReceived -= applyHandler;
            raft.OnLogRestored -= restoreHandler;
            if (restoreFinishedHandler is not null)
                raft.OnRestoreFinished -= restoreFinishedHandler;
        }
    }

    private static EmbeddedKahunaOptions DefaultOptions() => new()
    {
        NodeName = "camusdb-embedded",
        Storage = "memory",
        WalStorage = "memory",
        InitialPartitions = 1
    };

    private static EmbeddedKahunaOptions PersistentOptions(string dataPath) => new()
    {
        NodeName = "camusdb-embedded",
        Storage = "rocksdb",
        StoragePath = System.IO.Path.Combine(dataPath, "kv"),
        StorageRevision = EmbeddedKahunaOptionsBuilder.CurrentStorageRevision,
        WalStorage = "rocksdb",
        WalPath = System.IO.Path.Combine(dataPath, "wal"),
        WalRevision = EmbeddedKahunaOptionsBuilder.CurrentStorageRevision,
        InitialPartitions = 1
    };

    private static EmbeddedKahunaOptions SqliteOptions(string dataPath) => new()
    {
        NodeName = "camusdb-embedded",
        Storage = "sqlite",
        StoragePath = System.IO.Path.Combine(dataPath, "kv"),
        StorageRevision = EmbeddedKahunaOptionsBuilder.CurrentStorageRevision,
        WalStorage = "sqlite",
        WalPath = System.IO.Path.Combine(dataPath, "wal"),
        WalRevision = EmbeddedKahunaOptionsBuilder.CurrentStorageRevision,
        InitialPartitions = 1
    };
}
