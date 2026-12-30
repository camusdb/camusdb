/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using Kahuna;
using Kahuna.Server.Communication.Internode;
using Kommander;
using Kommander.Communication;
using Kommander.Communication.Memory;
using Kommander.Data;
using Kommander.Discovery;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// Test fixture for distributed schema tests that need distinct CamusDB/Kahuna nodes
/// sharing one in-process Raft transport.
/// </summary>
public sealed class InProcessSchemaCluster : IAsyncDisposable
{
    private static int nextPortBase = 10000;

    private readonly FaultInjectingCommunication faultComm;

    private readonly BuildContext buildContext;

    // Replaced, never mutated, when a node joins: a caller that holds the array keeps a consistent view.
    private Node[] nodes;

    // Restarts of several nodes can run at once; each one replaces its node in the shared tables.
    private readonly object membershipGate = new();

    private InProcessSchemaCluster(Node[] nodes, FaultInjectingCommunication faultComm, BuildContext buildContext)
    {
        this.nodes = nodes;
        this.faultComm = faultComm;
        this.buildContext = buildContext;
    }

    /// <summary>The cluster's nodes in the order they started or joined. A node's index is its position here.</summary>
    public Node[] Nodes => Volatile.Read(ref nodes);

    /// <summary>The nodes that <see cref="KillNodeAsync"/> did not kill, in the order of <see cref="Nodes"/>.</summary>
    public IEnumerable<Node> LiveNodes => Nodes.Where(node => !node.IsKilled);

    /// <summary>
    /// What <see cref="StartAsync"/> built the cluster with, kept so that <see cref="JoinNodeAsync"/> builds a
    /// joining node the same way: the same transports, configuration and per-node hooks.
    /// </summary>
    private sealed record BuildContext(
        MemoryInterNodeCommmunication InterNode,
        InProcessClusterNodes Registry,
        InProcessSchemaDdlForwarder SchemaTransport,
        InProcessSchemaDdlForwarder? Forwarder,
        RecordingFragmentTransport FragmentTransport,
        int PortBase,
        string ClusterId,
        int Partitions,
        ILoggerFactory LoggerFactory,
        ILogger<ICamusDB> Logger,
        CamusDBOptions Options,
        Action<EmbeddedKahunaOptions>? ConfigureNode,
        Func<int, CamusDBOptions, CamusDBOptions>? ConfigureNodeOptions,
        ConcurrentDictionary<string, SchemaOpsProbeAnswer> ReportedSchemaOps,
        ConcurrentDictionary<string, IExtensionPeerProbe> ExtensionProbes,
        bool ResultCaches);

    /// <summary>Wraps a started embedded node in an executor and registers it with the shared in-process transports.</summary>
    private static Node BuildNode(int index, EmbeddedKahuna kahuna, BuildContext context, int starts = 1)
    {
        // A test that needs nodes to differ (one node without an extension, say) states it here; the
        // default is the same configuration everywhere.
        CamusDBOptions nodeOptions = context.ConfigureNodeOptions?.Invoke(index, context.Options) ?? context.Options;
        CommandValidator validator = new(nodeOptions);
        CatalogsManager catalogs = new(context.Logger);

        // Each start of a node sends through a transport of its own, so a kill stops what that start still
        // sends without touching the node that replaces it.
        KillableSchemaTransport transport = new(context.SchemaTransport, context.ReportedSchemaOps, context.ExtensionProbes);
        kahuna.SetSchemaAckForwarder(transport);

        QueryResultCache? cache = context.ResultCaches ? new(nodeOptions) : null;

        CommandExecutor executor = new(
            validator,
            catalogs,
            context.Logger, nodeOptions,
            cache: cache,
            sharedNode: kahuna,
            schemaDdlForwarder: context.Forwarder is null ? null : transport,
            isClusterMode: true,
            fragmentTransport: context.FragmentTransport
        );

        context.Registry.Register(kahuna, executor);

        return new Node(index, kahuna, executor, starts, transport) { ResultCache = cache };
    }

    /// <summary>
    /// Starts one more node and joins it to the running cluster through Kommander's membership protocol:
    /// the node is built with <c>JoinExistingSeeds</c> naming the first node, enters the roster as a
    /// learner, and <c>StartAsync</c> returns once it is promoted to voter and its partitions have
    /// leaders. It gets the data the cluster already holds by log replay or snapshot, as a server that
    /// starts with <c>join_existing: true</c> does. The caller opens a database on it with
    /// <see cref="OpenDatabaseOnNodeAsync"/>.
    ///
    /// <para>Up to nine nodes can join one cluster: <see cref="StartAsync"/> reserves that many ports
    /// past the starting nodes.</para>
    /// </summary>
    public async Task<Node> JoinNodeAsync(TimeSpan? timeout = null)
    {
        Node[] current = Nodes;
        int index = current.Length;
        BuildContext context = buildContext;

        List<RaftNode> peers = [.. current.Select(n => new RaftNode(n.Kahuna.Raft.GetLocalEndpoint()))];
        string seed = current.First(n => !n.IsKilled).Kahuna.Raft.GetLocalEndpoint();

        EmbeddedKahuna kahuna = CreateClusterNode(
            nodeName: $"schema-{context.ClusterId}-{index + 1}",
            nodeId: index + 1,
            port: context.PortBase + index + 1,
            peers: peers,
            partitions: context.Partitions,
            raftCommunication: faultComm,
            interNode: context.InterNode.ForNode(SenderName($"localhost:{context.PortBase + index + 1}", starts: 1)),
            loggerFactory: context.LoggerFactory,
            configureNode: options =>
            {
                context.ConfigureNode?.Invoke(options);
                options.JoinExistingSeeds = [seed];
            }
        );

        EmbeddedKahuna[] all = [.. current.Select(n => n.Kahuna), kahuna];
        faultComm.SetNodes(all.ToDictionary(node => node.Raft.GetLocalEndpoint(), node => node.Raft));
        context.InterNode.SetNodes(all.ToDictionary(node => node.Raft.GetLocalEndpoint(), node => node.Kahuna));

        foreach (Node killed in current.Where(n => n.IsKilled))
            BlockLinks(killed, kahuna.Raft.GetLocalEndpoint(), SenderName(kahuna.Raft.GetLocalEndpoint(), starts: 1));

        try
        {
            await kahuna.StartAsync(CancellationToken.None)
                .WaitAsync(timeout ?? TimeSpan.FromSeconds(90))
                .ConfigureAwait(false);
        }
        catch
        {
            await kahuna.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        Node node = BuildNode(index, kahuna, context);
        Volatile.Write(ref nodes, [.. current, node]);
        return node;
    }

    /// <summary>Opens an existing database on one node, as <see cref="OpenDatabaseOnAllNodesAsync"/> does on each.</summary>
    public async Task OpenDatabaseOnNodeAsync(int nodeIndex, string databaseName)
    {
        ValidateNodeIndex(nodeIndex);
        Node node = Nodes[nodeIndex];
        node.Database = await node.Executor.OpenDatabase(databaseName).ConfigureAwait(false);
    }

    /// <summary>The in-process fragment channel shared by every node; set by StartAsync.</summary>
    internal RecordingFragmentTransport? FragmentTransport { get; set; }

    public static async Task<InProcessSchemaCluster> StartAsync(
        int nodeCount = 3,
        int partitions = 1,
        ILoggerFactory? loggerFactory = null,
        ILogger<ICamusDB>? logger = null,
        bool wireLeaderForwarder = false,
        CamusDBOptions? options = null,
        Action<EmbeddedKahunaOptions>? configureNode = null,
        Func<int, CamusDBOptions, CamusDBOptions>? configureNodeOptions = null,
        bool resultCaches = false
    )
    {
        // Every node in the cluster is built with the same configuration, fixed when the cluster
        // starts. A test wanting different settings starts its own cluster.
        CamusDBOptions effective = options ?? CamusDBOptions.Default;

        if (nodeCount < 1)
            throw new ArgumentOutOfRangeException(nameof(nodeCount), "Node count must be positive");

        loggerFactory ??= LoggerFactory.Create(builder => builder.AddFilter("Camus", LogLevel.Warning).AddConsole());
        logger ??= loggerFactory.CreateLogger<ICamusDB>();

        // Cluster bring-up (election + partition warmup) occasionally stalls under accumulated
        // in-process load across many sequential cluster tests. Retry the whole bring-up with a
        // fresh transport/ports rather than letting a transient election stall fail the test;
        // the previous attempt's nodes are fully disposed first so they stop competing for the
        // thread pool.
        const int maxStartAttempts = 3;

        for (int attempt = 1; ; attempt++)
        {
            FaultInjectingCommunication faultComm = new();
            MemoryInterNodeCommmunication interNode = new();

            int portBase = Interlocked.Add(ref nextPortBase, nodeCount + 10);
            string clusterId = Guid.NewGuid().ToString("N");

            EmbeddedKahuna[] kahunaNodes = new EmbeddedKahuna[nodeCount];
            for (int i = 0; i < nodeCount; i++)
            {
                int port = portBase + i + 1;
                List<RaftNode> peers = [];

                for (int peer = 0; peer < nodeCount; peer++)
                {
                    if (peer == i)
                        continue;

                    peers.Add(new($"localhost:{portBase + peer + 1}"));
                }

                kahunaNodes[i] = CreateClusterNode(
                    nodeName: $"schema-{clusterId}-{i + 1}",
                    nodeId: i + 1,
                    port: port,
                    peers: peers,
                    partitions: partitions,
                    raftCommunication: faultComm,
                    interNode: interNode.ForNode(SenderName($"localhost:{port}", starts: 1)),
                    loggerFactory: loggerFactory,
                    configureNode: configureNode
                );
            }

            faultComm.SetNodes(kahunaNodes.ToDictionary(node => node.Raft.GetLocalEndpoint(), node => node.Raft));
            interNode.SetNodes(kahunaNodes.ToDictionary(node => node.Raft.GetLocalEndpoint(), node => node.Kahuna));

            try
            {
                foreach (EmbeddedKahuna kahuna in kahunaNodes)
                    await kahuna.Raft.UpdateNodes().ConfigureAwait(false);

                await Task.WhenAll(kahunaNodes.Select(node => node.StartAsync(CancellationToken.None)))
                    .WaitAsync(TimeSpan.FromSeconds(30))
                    .ConfigureAwait(false);

                await WaitForAllPartitionLeadersAsync(kahunaNodes, partitions).ConfigureAwait(false);
            }
            // A RaftException from StartAsync is the embedded node's own "leader not decided in time"
            // during bring-up: the same transient election stall as the timeout, surfaced by Kahuna
            // rather than by the harness wait, and more likely with more nodes and partitions.
            catch (Exception ex) when (attempt < maxStartAttempts && ex is TimeoutException or AssertionException or RaftException)
            {
                TestContext.Progress.WriteLine(
                    $"Cluster bring-up attempt {attempt} failed ({ex.GetType().Name}); disposing and retrying");
                await DisposeKahunaNodesAsync(kahunaNodes).ConfigureAwait(false);
                await Task.Delay(500 * attempt).ConfigureAwait(false);
                continue;
            }

            // The shipped in-process transports address a peer by its Raft endpoint, so they need
            // the address book of this cluster. It is filled below, once each node has an executor;
            // nothing resolves through it before the first statement runs.
            InProcessClusterNodes registry = new();

            // Assigned at the end of this attempt, and read only when a forwarded ticket or an ack
            // resolves a leader — long after the assignment.
            InProcessSchemaCluster? created = null;

            // The shipped forwarder trusts the leader endpoint its caller resolved. This harness
            // waits for a settled schema leader instead: a cluster under test load re-elects often
            // enough that the caller's endpoint can already be stale, and the tests expect the
            // ticket to reach whoever leads now.
            InProcessSchemaDdlForwarder schemaTransport = new(
                registry,
                async (_, databaseName, _) => (await created!.WaitForSchemaLeaderNodeAsync(databaseName).ConfigureAwait(false)).Executor
            );

            // Routes each follower's RecordAndPublishSchemaApplied notification to the current
            // leader's RecordRemoteSchemaAck, replacing the co-location side-effect of the old
            // static SchemaAckTracker. Every node gets it so the leader's per-instance tracker
            // receives real follower acks.
            // BuildNode installs it, behind the per-node switch that a kill turns off.

            // DDL forwarding itself is opt-in: off by default so the rest of the suite keeps the
            // "follower DDL throws leader-required" behaviour that RunOnSchemaLeaderAsync relies on.
            InProcessSchemaDdlForwarder? forwarder = wireLeaderForwarder ? schemaTransport : null;

            // In-process fragment channel: every node can execute span fragments on its peers.
            // Wired unconditionally — it only engages when a plan actually fragments (the
            // distribution flag is off in most fixtures, so this is inert for them).
            RecordingFragmentTransport fragmentTransport = new(new InProcessQueryFragmentTransport(registry));

            BuildContext context = new(
                interNode, registry, schemaTransport, forwarder, fragmentTransport,
                portBase, clusterId, partitions, loggerFactory, logger, effective,
                configureNode, configureNodeOptions, new ConcurrentDictionary<string, SchemaOpsProbeAnswer>(StringComparer.Ordinal),
                new ConcurrentDictionary<string, IExtensionPeerProbe>(StringComparer.Ordinal), resultCaches);

            Node[] nodes = kahunaNodes
                .Select((kahuna, index) => BuildNode(index, kahuna, context))
                .ToArray();

            InProcessSchemaCluster cluster = new(nodes, faultComm, context);
            cluster.FragmentTransport = fragmentTransport;
            created = cluster;
            return cluster;
        }
    }

    /// <summary>
    /// Wraps the shipped <see cref="InProcessQueryFragmentTransport"/> with the bookkeeping the
    /// distributed-query tests need: how many fragments ran, how many survivor rows they shipped,
    /// and an injected failure for the coordinator's local-fallback path.
    ///
    /// <para>Only the bookkeeping lives here. The request encoding and the frame round trip
    /// through both wire codecs are the shipped transport's, so the tests exercise the same
    /// serialization the browser playground and the HTTP fragment controller use.</para>
    /// </summary>
    internal sealed class RecordingFragmentTransport : IQueryFragmentTransport
    {
        private readonly IQueryFragmentTransport inner;

        private readonly List<CamusDB.Core.CommandsExecutor.Models.Queries.QueryFragmentRequest> executed = new();

        private int failRemaining;

        private long rowsReturned;

        private long cellBytesReturned;

        internal RecordingFragmentTransport(IQueryFragmentTransport inner) => this.inner = inner;

        internal int ExecutedCount { get { lock (executed) return executed.Count; } }

        /// <summary>A copy of the fragment requests executed since the last reset, so a test can read
        /// what was shipped (the filter, the aggregates).</summary>
        internal IReadOnlyList<CamusDB.Core.CommandsExecutor.Models.Queries.QueryFragmentRequest> ExecutedRequests
        {
            get { lock (executed) return executed.ToList(); }
        }

        /// <summary>Executed fragments that were broadcast-join probes (request carried a join spec).</summary>
        internal int ExecutedJoinCount { get { lock (executed) return executed.Count(r => r.Join is not null); } }

        /// <summary>Total survivor rows shipped across all fragment executions since the last reset.</summary>
        internal long RowsReturned => Interlocked.Read(ref rowsReturned);

        /// <summary>Total UTF-16 length of the aggregate cells (<c>CellsJson</c>) shipped since the last
        /// reset: a size measure of partial-aggregate traffic that does not depend on the transport.</summary>
        internal long CellBytesReturned => Interlocked.Read(ref cellBytesReturned);

        internal void ResetExecuted()
        {
            lock (executed) executed.Clear();
            Interlocked.Exchange(ref rowsReturned, 0);
            Interlocked.Exchange(ref cellBytesReturned, 0);
        }

        /// <summary>The next <paramref name="count"/> fragment executions throw before any row.</summary>
        internal void FailNextFragments(int count) => failRemaining = count;

        /// <summary>
        /// When true, the top-k field of each fragment request is removed before the peer sees it,
        /// as on a peer whose build does not know the field and ignores it. The peer then sends every
        /// group, and the coordinator must still return the exact answer.
        /// </summary>
        internal bool IgnoreTopK { get; set; }

        /// <summary>
        /// When set, replaces the time zone data version of each fragment request that carries one
        /// before the peer sees it, as on a peer whose build has other zone rules. The peer then refuses
        /// that fragment, and the coordinator must scan the span itself. A request without a version
        /// uses no zone argument and is left alone, as such a peer would serve it.
        /// </summary>
        internal string? TimeZoneDataVersionOverride { get; set; }

        /// <summary>
        /// When set, runs before each fragment request reaches the peer, and the request waits for it.
        /// A test uses it to commit a change after a statement starts and before a span is read.
        /// </summary>
        internal Func<CamusDB.Core.CommandsExecutor.Models.Queries.QueryFragmentRequest, Task>? BeforeExecute { get; set; }

        /// <summary>When set, runs when a fragment ends: after its last row, or on a failure.</summary>
        internal Action<CamusDB.Core.CommandsExecutor.Models.Queries.QueryFragmentRequest>? AfterExecute { get; set; }

        public async IAsyncEnumerable<CamusDB.Core.CommandsExecutor.Models.Queries.QueryFragmentRow> ExecuteFragmentAsync(
            string targetRaftEndpoint,
            CamusDB.Core.CommandsExecutor.Models.Queries.QueryFragmentRequest request,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            lock (executed)
                executed.Add(request);

            if (failRemaining > 0)
            {
                failRemaining--;
                throw new System.IO.IOException("Injected fragment transport failure");
            }

            if (IgnoreTopK)
                request.TopK = null;

            if (TimeZoneDataVersionOverride is not null && request.TimeZoneDataVersion is not null)
                request.TimeZoneDataVersion = TimeZoneDataVersionOverride;

            if (BeforeExecute is { } beforeExecute)
                await beforeExecute(request).ConfigureAwait(false);

            try
            {
                await foreach (CamusDB.Core.CommandsExecutor.Models.Queries.QueryFragmentRow row in
                    inner.ExecuteFragmentAsync(targetRaftEndpoint, request, cancellationToken).ConfigureAwait(false))
                {
                    // Terminal stats frames are protocol bookkeeping, not shipped survivors.
                    if (row.Stats is null)
                        Interlocked.Increment(ref rowsReturned);

                    if (row.CellsJson is not null)
                        Interlocked.Add(ref cellBytesReturned, row.CellsJson.Length);

                    yield return row;
                }
            }
            finally
            {
                AfterExecute?.Invoke(request);
            }
        }
    }


    public string NextSchemaLogDatabaseName()
    {
        for (int i = 0; i < 100; i++)
        {
            string db = $"db_{Guid.NewGuid():N}";
            try
            {
                _ = Nodes[0].Kahuna.SchemaLogPartition(db);
                return db;
            }
            catch (CamusDBException)
            {
            }
        }

        throw new AssertionException("Could not generate a database name whose schema log partition is not reserved");
    }

    public async Task OpenDatabaseOnAllNodesAsync(string databaseName)
    {
        // Every Open requires the database to exist in the registry. Schema-log test names
        // (NextSchemaLogDatabaseName) are never registered via CREATE
        // DATABASE, so we register them here via CreateDatabase(ifNotExists: true) on node 0;
        // the registry entry is replicated through the shared Kahuna KV, so the subsequent
        // Open on every node resolves it via TryResolveIdAsync.
        await Nodes[0].Executor.CreateDatabase(new CreateDatabaseTicket(databaseName, ifNotExists: true))
            .ConfigureAwait(false);

        foreach (Node node in Nodes)
        {
            node.Database = await node.Executor.OpenDatabase(databaseName).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The key the engine actually partitions schema state by: the database's opaque Id, taken from
    /// the node that holds it open, else from the registry; the user-facing name only when the
    /// registry does not know it (a name that was never created, or a caller that already passed an
    /// id). Every schema-leader check in this harness must use this — the executor keys
    /// <c>AmISchemaLeaderAsync</c> by <c>database.Id</c>, and the name generally hashes to a
    /// different partition. On old Kommander versions every partition happened to share one leader,
    /// which masked name-keyed lookups; leader balancing spreads partition leaderships and unmasks
    /// them.
    ///
    /// <para>The registry fallback matters for a forwarded DDL on a database no node holds as its
    /// <see cref="Node.Database"/>: the forwarder resolves the leader by the ticket's database name,
    /// and a name-keyed lookup sent the ticket to the leader of the wrong partition. That node then
    /// ran the DDL as a non-leader through the entry forwarder and waited on its own, ack-less gate,
    /// which is what the 20-second timeouts on a cold database's first DDL were.</para>
    /// </summary>
    private async ValueTask<string> SchemaKeyForAsync(string databaseName)
    {
        foreach (Node node in Nodes)
        {
            if (node.Database is { } db && string.Equals(db.Name, databaseName, StringComparison.Ordinal))
                return db.Id;
        }

        CamusDB.Core.CommandsExecutor.Controllers.DatabaseRegistry registry =
            await LiveNodes.First().Executor.GetDatabaseRegistryAsync().ConfigureAwait(false);

        return await registry.TryResolveIdAsync(databaseName).ConfigureAwait(false) ?? databaseName;
    }

    public async Task<Node> WaitForSchemaLeaderNodeAsync(string databaseName, TimeSpan? timeout = null)
    {
        string schemaKey = await SchemaKeyForAsync(databaseName).ConfigureAwait(false);
        int partitionId = LiveNodes.First().Kahuna.SchemaLogPartition(schemaKey);

        // Raft answers per-partition questions only on a node that hosts the partition; under
        // replica placement node 0 may not. Ask a replica instead.
        Node hosting = NodeHosting(partitionId);
        await hosting.Kahuna.Raft.WaitForLeader(partitionId, CancellationToken.None).ConfigureAwait(false);

        // Best-effort settle: let the schema-partition leader hold continuously before we resolve
        // it, so the caller does not race a still-churning election (the common cluster-load flake).
        // If it can't stabilise quickly, fall through to the polling loop rather than failing here.
        try
        {
            await hosting.Kahuna.Raft.WaitForLeaderStableAsync(partitionId, TimeSpan.FromMilliseconds(300), CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5))
                .ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // Could not confirm stability in time; the polling loop below still resolves a leader.
        }

        DateTime deadline = DateTime.UtcNow.Add(timeout ?? TimeSpan.FromSeconds(15));

        while (DateTime.UtcNow < deadline)
        {
            foreach (Node node in LiveNodes)
            {
                if (await node.Kahuna.AmISchemaLeaderAsync(schemaKey, CancellationToken.None).ConfigureAwait(false))
                    return node;
            }

            await Task.Delay(25).ConfigureAwait(false);
        }

        throw new AssertionException($"No schema leader found for partition {partitionId}");
    }

    /// <summary>
    /// Waits until every node that holds <paramref name="databaseName"/> open has applied schema
    /// version <paramref name="version"/>, or a later one.
    ///
    /// <para><b>Reads each node's own schema, never one node's ack tracker.</b> A tracker answers for
    /// the cluster only while its node leads the schema partition, because a follower sends its ack
    /// to the leader alone. On a follower the tracker's live set is the node itself, so a wait there
    /// returns as soon as that one node applied the version and says nothing about the others. On a
    /// node that led until a moment ago the live set still names every peer, but their acks now go to
    /// the new leader, so a wait there cannot complete before the liveness lease runs out. A wait
    /// pinned to one node therefore depended on which node won the election: it failed whenever the
    /// test moved leadership away from that node.</para>
    ///
    /// <para>A node counts as converged once its apply has finished, not merely once the version is
    /// visible. The apply publishes the version, then evicts the changed table's cached descriptor,
    /// all under the schema lock; <see cref="HasAppliedAsync"/> passes through that lock so a caller
    /// that queries the node next cannot open a descriptor built from the previous schema.</para>
    ///
    /// <para>A node that the test isolated never applies anything, so reconnect it before the wait. A
    /// killed node and a node that does not hold the database open have no schema to wait for and are
    /// skipped.</para>
    /// </summary>
    public async Task WaitForSchemaConvergenceAsync(
        string databaseName,
        long version,
        TimeSpan? timeout = null
    )
    {
        TimeSpan waitTimeout = timeout ?? TimeSpan.FromSeconds(10);
        long deadline = Environment.TickCount64 + (long)waitTimeout.TotalMilliseconds;

        while (true)
        {
            if (await HaveAllOpenNodesAppliedAsync(databaseName, version).ConfigureAwait(false))
                return;

            if (Environment.TickCount64 >= deadline)
                break;

            await Task.Delay(20).ConfigureAwait(false);
        }

        string versions = string.Join(", ", Nodes.Select(node =>
            $"{node.Kahuna.Raft.GetLocalNodeName()}={OpenDescriptor(node, databaseName)?.Schema.SchemaVersion.ToString() ?? "<closed>"}"));

        throw new AssertionException(
            $"Timed out waiting for database '{databaseName}' schema convergence to version {version}. Versions: {versions}"
        );
    }

    private static DatabaseDescriptor? OpenDescriptor(Node node, string databaseName)
        => node.Database is { } database && string.Equals(database.Name, databaseName, StringComparison.Ordinal)
            ? database
            : null;

    private async Task<bool> HaveAllOpenNodesAppliedAsync(string databaseName, long version)
    {
        bool anyOpen = false;

        foreach (Node node in LiveNodes)
        {
            DatabaseDescriptor? database = OpenDescriptor(node, databaseName);
            if (database is null)
                continue;

            anyOpen = true;

            if (!await HasAppliedAsync(database, version).ConfigureAwait(false))
                return false;
        }

        return anyOpen;
    }

    /// <summary>
    /// Whether the apply that brought <paramref name="database"/> to <paramref name="version"/> has
    /// finished. The version alone is not enough: it becomes visible part-way through the apply,
    /// before the changed table's cached descriptor is evicted. The apply holds the schema lock from
    /// start to end, so taking the lock once after the version is visible waits out that remainder.
    /// </summary>
    private static async Task<bool> HasAppliedAsync(DatabaseDescriptor database, long version)
    {
        if (database.Schema.SchemaVersion < version)
            return false;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        database.Schema.ReleaseLock();

        return true;
    }

    /// <summary>
    /// Runs a DDL action against the current schema leader, re-resolving the leader and
    /// retrying if leadership moves between resolution and execution (Raft can re-elect at any
    /// time, and without a production forwarder a non-leader rejects DDL). This keeps the
    /// cluster tests deterministic without depending on leadership never changing.
    /// </summary>
    public async Task RunOnSchemaLeaderAsync(
        string databaseName,
        Func<Node, Task> action,
        int maxAttempts = 5,
        TimeSpan? leaderTimeout = null
    )
    {
        for (int attempt = 1; ; attempt++)
        {
            Node leader = await WaitForSchemaLeaderNodeAsync(databaseName, leaderTimeout).ConfigureAwait(false);
            try
            {
                await action(leader).ConfigureAwait(false);
                return;
            }
            catch (CamusDBException ex) when (attempt < maxAttempts && IsLeadershipMoved(ex))
            {
                // Leadership changed under us; back off briefly and re-resolve the leader.
                await Task.Delay(150 * attempt).ConfigureAwait(false);
            }
        }
    }

    // Matches the message thrown by CommandExecutor.TryForwardDdlAsync when a non-leader is
    // asked to run DDL and no production forwarder is wired (the cluster-fixture case).
    private static bool IsLeadershipMoved(CamusDBException ex)
        => ex.Message.Contains("must be executed by schema leader", StringComparison.Ordinal);

    // ── Cluster helpers ──────────────────────────────────────────────────────

    /// <summary>
    /// Closes then reopens the database on the given node. Useful after a node has been
    /// isolated and later reconnected: <c>LoadMetaAsync</c> reads the schema checkpoint via
    /// <c>LocateAndTryGetValue</c>, which routes through the (unblocked)
    /// <see cref="MemoryInterNodeCommmunication"/> to the KV-partition leader and returns the
    /// latest committed schema — so the node catches up without a Raft WAL replay.
    /// </summary>
    public async Task ReopenDatabaseAsync(int nodeIndex, string databaseName)
    {
        ValidateNodeIndex(nodeIndex);
        Node node = Nodes[nodeIndex];

        await node.Executor.CloseDatabase(new CloseDatabaseTicket(databaseName)).ConfigureAwait(false);

        node.Database = await node.Executor.OpenDatabase(databaseName).ConfigureAwait(false);
    }

    // ── Fault-injection transport hooks ────────────────────────────────────

    /// <summary>
    /// Fully isolates the given node at the Raft transport layer — blocks both its inbound
    /// and outbound messages. The node stops receiving AppendLogs so it lags behind the cluster,
    /// and it cannot send RequestVotes so it cannot disrupt the current leader with spurious
    /// elections. The remaining nodes continue to commit with quorum.
    /// </summary>
    public void PauseDelivery(int nodeIndex)
    {
        ValidateNodeIndex(nodeIndex);
        string endpoint = Nodes[nodeIndex].Kahuna.Raft.GetLocalEndpoint();
        faultComm.BlockSender(endpoint);
        faultComm.BlockRecipient(endpoint);
    }

    /// <summary>
    /// Re-connects the previously paused node to the Raft transport. Kommander will
    /// resume delivering entries to it and replay any missed ones via OnReplicationReceived.
    /// </summary>
    public void ResumeDelivery(int nodeIndex)
    {
        ValidateNodeIndex(nodeIndex);
        string endpoint = Nodes[nodeIndex].Kahuna.Raft.GetLocalEndpoint();
        faultComm.UnblockSender(endpoint);
        faultComm.UnblockRecipient(endpoint);
    }

    /// <summary>
    /// Kills the node at <paramref name="nodeIndex"/>: blocks all inbound AND outbound
    /// messages for it at the Raft transport layer and at the Kahuna inter-node channel, removes it from
    /// the in-process node registry (so schema probes, schema acks and query fragments addressed to it
    /// fail as unreachable), then disposes its Kahuna instance. What still runs on the node in this
    /// process, a lock renewer for example, reaches no other node. The remaining nodes retain quorum for a
    /// 3-node cluster.
    /// </summary>
    public async Task KillNodeAsync(int nodeIndex)
    {
        ValidateNodeIndex(nodeIndex);
        Nodes[nodeIndex].IsKilled = true;
        Nodes[nodeIndex].Transport.IsKilled = true;
        string endpoint = Nodes[nodeIndex].Kahuna.Raft.GetLocalEndpoint();

        // Block transport before disposal so in-flight messages are not forwarded.
        faultComm.BlockSender(endpoint);
        faultComm.BlockRecipient(endpoint);

        foreach (Node other in Nodes.Where(n => n.Index != nodeIndex))
            BlockLinks(Nodes[nodeIndex], other.Kahuna.Raft.GetLocalEndpoint(), other.SenderName);

        // A crashed host answers no schema probe, schema ack or query fragment either. Left
        // registered, the dead node still answers the schema pull probe, so the ack gate counts it
        // as live and waits on it instead of dropping it from the live set.
        buildContext.Registry.Unregister(endpoint);

        Task stopped = Nodes[nodeIndex].Kahuna.DisposeAsync().AsTask();
        Nodes[nodeIndex].Stopped = stopped;

        try
        {
            await stopped
                .WaitAsync(TimeSpan.FromSeconds(5))
                .ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            TestContext.Progress.WriteLine($"KillNodeAsync timed out disposing {endpoint}");
        }
    }

    /// <summary>
    /// Cuts or restores the Kahuna calls between a live node and all others, in both directions. Raft traffic
    /// and schema forwards still pass, as when only one of the node's two server ports is unreachable.
    /// </summary>
    public void SetKahunaLinksBlocked(int nodeIndex, bool blocked)
    {
        ValidateNodeIndex(nodeIndex);
        Node node = Nodes[nodeIndex];
        string endpoint = node.Kahuna.Raft.GetLocalEndpoint();

        foreach (Node other in Nodes.Where(n => n.Index != nodeIndex))
        {
            string otherEndpoint = other.Kahuna.Raft.GetLocalEndpoint();

            if (blocked)
            {
                buildContext.InterNode.BlockLink(node.SenderName, otherEndpoint);
                buildContext.InterNode.BlockLink(other.SenderName, endpoint);
            }
            else
            {
                buildContext.InterNode.UnblockLink(node.SenderName, otherEndpoint);
                buildContext.InterNode.UnblockLink(other.SenderName, endpoint);
            }
        }
    }

    /// <summary>
    /// Makes the schema-ops probe of every node answer <paramref name="answer"/> for the node at
    /// <paramref name="nodeIndex"/>, as a node of another build would: <see cref="SchemaOpsProbeAnswer.OldBuild"/> for a
    /// build that predates the probe, or a lower op for a build that knows fewer schema changes. Null restores the
    /// answer of this build. Test-only: the members of one process share one build, so nothing else can make one
    /// of them answer as an older one.
    /// </summary>
    internal void ReportSchemaOps(int nodeIndex, SchemaOpsProbeAnswer? answer)
    {
        ValidateNodeIndex(nodeIndex);
        string endpoint = Nodes[nodeIndex].Kahuna.Raft.GetLocalEndpoint();

        if (answer is { } reported)
            buildContext.ReportedSchemaOps[endpoint] = reported;
        else
            buildContext.ReportedSchemaOps.TryRemove(endpoint, out _);
    }

    /// <summary>
    /// Makes every node ask the node at <paramref name="nodeIndex"/> for its loaded extensions through
    /// <paramref name="probe"/>; null restores the in-process probe. Test-only: the in-process probe answers at
    /// once, so a test of a peer that is slow to answer passes the HTTP transport of production over a handler
    /// that does not answer.
    /// </summary>
    internal void AskLoadedExtensionsThrough(int nodeIndex, IExtensionPeerProbe? probe)
    {
        ValidateNodeIndex(nodeIndex);
        string endpoint = Nodes[nodeIndex].Kahuna.Raft.GetLocalEndpoint();

        if (probe is not null)
            buildContext.ExtensionProbes[endpoint] = probe;
        else
            buildContext.ExtensionProbes.TryRemove(endpoint, out _);
    }

    /// <summary>
    /// Removes a live node from, or puts it back into, the registry that carries schema probes, schema acks
    /// and query fragments between the nodes of this process. A node that is cut off from its peers answers
    /// none of them, and the ack gate of the schema leader then stops waiting for it once its lease ran out.
    /// Use it with <see cref="PauseDelivery"/> and <see cref="SetKahunaLinksBlocked"/> for a full partition.
    /// </summary>
    public void SetSchemaCallsReachable(int nodeIndex, bool reachable)
    {
        ValidateNodeIndex(nodeIndex);
        Node node = Nodes[nodeIndex];

        if (reachable)
            buildContext.Registry.Register(node.Kahuna, node.Executor);
        else
            buildContext.Registry.Unregister(node.Kahuna.Raft.GetLocalEndpoint());
    }

    /// <summary>
    /// Cuts the Kahuna links of <paramref name="killed"/> to one other node: the calls it sends, by its sender
    /// name, and the calls that reach it, by its endpoint. A restart unblocks only the second, so what still
    /// runs of the killed process in this one stays cut off.
    /// </summary>
    private void BlockLinks(Node killed, string otherEndpoint, string otherSender)
    {
        buildContext.InterNode.BlockLink(killed.SenderName, otherEndpoint);
        buildContext.InterNode.BlockLink(otherSender, killed.Kahuna.Raft.GetLocalEndpoint());
    }

    /// <summary>
    /// The name under which one start of a node sends Kahuna calls. Each start has its own, so the links of a
    /// killed process stay blocked while the process that replaced it at the same endpoint uses them.
    /// </summary>
    private static string SenderName(string endpoint, int starts) => $"{endpoint}#{starts}";

    /// <summary>
    /// Starts the killed node at <paramref name="nodeIndex"/> again, with its name, its node id, its endpoint
    /// and the storage its options name, as a process that is started again on its data directory. The node
    /// must store its data and its Raft log on disk (<c>configureNode</c>); with the memory engines it would
    /// come back empty under an identity whose log the others count on.
    ///
    /// <para>The executor and the Kahuna node of the killed process are stopped first, behind blocked links,
    /// so nothing of it can reach the cluster through the endpoint that the new process takes. The caller
    /// opens its databases with <see cref="OpenDatabaseOnNodeAsync"/>. <see cref="Nodes"/> holds a new
    /// <see cref="Node"/> afterwards.</para>
    /// </summary>
    public async Task<Node> RestartNodeAsync(int nodeIndex, TimeSpan? timeout = null)
    {
        ValidateNodeIndex(nodeIndex);
        Node dead = Nodes[nodeIndex];

        if (!dead.IsKilled)
            throw new InvalidOperationException($"Node {nodeIndex} is not killed");

        BuildContext context = buildContext;
        string endpoint = dead.Kahuna.Raft.GetLocalEndpoint();

        await DisposeExecutorAsync(dead).ConfigureAwait(false);

        // The storage engine locks its directory, so the old node must be gone before the new one opens it.
        await dead.Stopped.WaitAsync(TimeSpan.FromSeconds(30)).ConfigureAwait(false);

        int starts = dead.Starts + 1;
        string sender = SenderName(endpoint, starts);

        EmbeddedKahuna kahuna = CreateClusterNode(
            nodeName: dead.Kahuna.Raft.GetLocalNodeName(),
            nodeId: nodeIndex + 1,
            port: context.PortBase + nodeIndex + 1,
            peers: [.. Nodes.Where(n => n.Index != nodeIndex).Select(n => new RaftNode(n.Kahuna.Raft.GetLocalEndpoint()))],
            partitions: context.Partitions,
            raftCommunication: faultComm,
            interNode: context.InterNode.ForNode(sender),
            loggerFactory: context.LoggerFactory,
            configureNode: context.ConfigureNode
        );

        Node node;

        lock (membershipGate)
        {
            node = BuildNode(nodeIndex, kahuna, context, starts);

            Node[] next = [.. nodes];
            next[nodeIndex] = node;

            faultComm.SetNodes(next.ToDictionary(n => n.Kahuna.Raft.GetLocalEndpoint(), n => n.Kahuna.Raft));
            context.InterNode.SetNodes(next.ToDictionary(n => n.Kahuna.Raft.GetLocalEndpoint(), n => n.Kahuna.Kahuna));

            foreach (Node other in next.Where(n => n.Index != nodeIndex))
            {
                context.InterNode.UnblockLink(other.SenderName, endpoint);

                // A node that is still down stays cut off in both directions.
                if (other.IsKilled)
                    BlockLinks(other, endpoint, sender);
            }

            Volatile.Write(ref nodes, next);
        }

        faultComm.UnblockSender(endpoint);
        faultComm.UnblockRecipient(endpoint);

        await kahuna.StartAsync(CancellationToken.None)
            .WaitAsync(timeout ?? TimeSpan.FromSeconds(90))
            .ConfigureAwait(false);

        return node;
    }

    /// <summary>
    /// Transfers schema-log leadership for <paramref name="databaseName"/> to
    /// <paramref name="targetNode"/> and waits until that node has actually become the
    /// schema leader.  Uses Kommander's <c>TransferLeadershipAsync</c> so the current leader
    /// actively hands off rather than the target campaigning via a forced election.
    /// All nodes remain live; no transport blocking.
    /// </summary>
    public async Task TransferSchemaLeadershipAsync(
        string databaseName,
        Node targetNode,
        TimeSpan? timeout = null)
    {
        TimeSpan searchTimeout = timeout ?? TimeSpan.FromSeconds(15);
        string schemaKey = await SchemaKeyForAsync(databaseName).ConfigureAwait(false);

        Node currentLeader = await WaitForSchemaLeaderNodeAsync(databaseName, searchTimeout).ConfigureAwait(false);
        string targetEndpoint = targetNode.Kahuna.Raft.GetLocalEndpoint();

        if (currentLeader.Index == targetNode.Index)
            return; // already there

        await currentLeader.Kahuna.TransferSchemaLeadershipAsync(schemaKey, targetEndpoint, CancellationToken.None)
            .ConfigureAwait(false);

        // Wait until the target node has won the transfer.
        DateTime deadline = DateTime.UtcNow.Add(searchTimeout);
        while (DateTime.UtcNow < deadline)
        {
            using CancellationTokenSource cts = new(TimeSpan.FromMilliseconds(200));
            try
            {
                if (await targetNode.Kahuna.AmISchemaLeaderAsync(schemaKey, cts.Token).ConfigureAwait(false))
                    return;
            }
            catch (OperationCanceledException) { }

            await Task.Delay(50).ConfigureAwait(false);
        }

        throw new AssertionException(
            $"Node {targetNode.Index} did not become schema leader for '{databaseName}' within {searchTimeout.TotalSeconds}s");
    }

    /// <summary>
    /// Forces a leadership change on the schema partition for <paramref name="databaseName"/> by
    /// blocking all outbound messages from the current leader so followers time out and elect a
    /// new one. Returns the new leader node. The old leader's outbound remains blocked until the
    /// caller explicitly calls <see cref="ResumeDelivery"/> or <see cref="KillNodeAsync"/>.
    /// </summary>
    public async Task<Node> ForceLeaderChangeAsync(string databaseName, TimeSpan? timeout = null)
    {
        TimeSpan searchTimeout = timeout ?? TimeSpan.FromSeconds(15);
        Node currentLeader = await WaitForSchemaLeaderNodeAsync(databaseName, searchTimeout).ConfigureAwait(false);
        string blockedEndpoint = currentLeader.Kahuna.Raft.GetLocalEndpoint();

        // Block outbound from the current leader so followers stop receiving heartbeats and
        // trigger a new election. The inbound is also blocked so the old leader cannot rejoin
        // as leader via stale heartbeats once unblocked by the caller.
        faultComm.BlockSender(blockedEndpoint);
        faultComm.BlockRecipient(blockedEndpoint);

        DateTime deadline = DateTime.UtcNow.Add(searchTimeout);
        while (DateTime.UtcNow < deadline)
        {
            foreach (Node node in Nodes)
            {
                if (node.Kahuna.Raft.GetLocalEndpoint() == blockedEndpoint)
                    continue;

                using CancellationTokenSource cts = new(TimeSpan.FromMilliseconds(200));
                try
                {
                    if (await node.Kahuna.AmISchemaLeaderAsync(await SchemaKeyForAsync(databaseName).ConfigureAwait(false), cts.Token).ConfigureAwait(false))
                        return node;
                }
                catch (OperationCanceledException) { }
            }

            await Task.Delay(100).ConfigureAwait(false);
        }

        throw new AssertionException(
            $"No new schema leader elected for '{databaseName}' after {searchTimeout.TotalSeconds}s. " +
            $"Blocked endpoint: {blockedEndpoint}"
        );
    }

    // ─────────────────────────────────────────────────────────────────────────

    public async ValueTask DisposeAsync()
    {
        // Dispose executors first (they may hold open database descriptors), then the Kahuna
        // nodes. Both phases run in PARALLEL across nodes and use a generous budget: each
        // EmbeddedKahunaNode.DisposeAsync internally runs GracefulShutdownAll(5s) + LeaveCluster,
        // so a 5s cap here would abandon a still-draining actor system and leave zombie Raft
        // loops that starve the thread pool and slow the NEXT test's leader election (the root
        // cause of the suite-only startup-timeout flakes). 20s lets shutdown actually finish.
        await Task.WhenAll(Nodes.Select(DisposeExecutorAsync)).ConfigureAwait(false);
        await Task.WhenAll(Nodes.Select(DisposeKahunaAsync)).ConfigureAwait(false);
    }

    private static async Task DisposeExecutorAsync(Node node)
    {
        try
        {
            await node.Executor.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(20)).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            TestContext.Progress.WriteLine($"executor dispose timed out for {node.Kahuna.Raft.GetLocalNodeName()}");
        }

        node.ResultCache?.Dispose();
    }

    private static async Task DisposeKahunaAsync(Node node)
    {
        try
        {
            await node.Kahuna.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(20)).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            TestContext.Progress.WriteLine($"kahuna dispose timed out for {node.Kahuna.Raft.GetLocalNodeName()}");
        }
    }

    // Disposes raw Kahuna nodes created during a failed bring-up attempt (before executors exist).
    private static async Task DisposeKahunaNodesAsync(EmbeddedKahuna[] nodes)
    {
        await Task.WhenAll(nodes.Where(n => n is not null).Select(async n =>
        {
            try
            {
                await n.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(20)).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                TestContext.Progress.WriteLine("kahuna dispose timed out during bring-up retry cleanup");
            }
        })).ConfigureAwait(false);
    }

    private static EmbeddedKahuna CreateClusterNode(
        string nodeName,
        int nodeId,
        int port,
        List<RaftNode> peers,
        int partitions,
        FaultInjectingCommunication raftCommunication,
        MemoryInterNodeCommmunication interNode,
        ILoggerFactory loggerFactory,
        Action<EmbeddedKahunaOptions>? configureNode = null
    )
    {
        EmbeddedKahunaOptions nodeOptions =
            new()
            {
                NodeName = nodeName,
                NodeId = nodeId,
                Host = "localhost",
                Port = port,
                Storage = "memory",
                WalStorage = "memory",
                InitialPartitions = partitions,
                // The embedded defaults (500/1500ms) are far too short for an in-process cluster
                // running several Raft groups across nodeCount nodes on the shared .NET thread pool:
                // under that contention a follower routinely misses a heartbeat inside 500ms and
                // starts a spurious election, churning partition leadership. That churn misroutes
                // schema-applied acks (a follower acks the leader it currently sees, which may no
                // longer be the one awaiting acks), so CreateTable's 30s schema-ack convergence wait
                // times out — the dominant cluster-test flake. Production-like timeouts with a wide
                // randomised spread (the increments stagger nodes to avoid split votes) keep
                // leadership stable. Matches/exceeds the real server's 2000/4000.
                StartElectionTimeout = 3000,
                EndElectionTimeout = 6000,
                StartElectionTimeoutIncrement = 200,
                EndElectionTimeoutIncrement = 400
            };

        // Applied last, so a fixture can override anything above — including the election timings,
        // which a fixture should only touch with the rationale above in mind. A node fixes its
        // configuration when it is constructed, so this is the only point at which a node-level knob
        // (the range auto-split policy, for instance) can be set at all.
        configureNode?.Invoke(nodeOptions);

        return new(
            nodeOptions,
            interNode,
            raftCommunication,
            new StaticDiscovery(peers),
            loggerFactory
        );
    }

    private static async Task WaitForAllPartitionLeadersAsync(EmbeddedKahuna[] nodes, int partitions)
    {
        // Stable-leader settle window. WaitForLeaderAsync returns as soon as *an* election
        // produces a leader, but under accumulated in-process load that leader can immediately
        // re-elect — so a test that proceeds right away can race a still-churning partition and
        // time out later in WaitForSchemaLeaderNodeAsync. Gating bring-up on a continuously-stable
        // leader (Kommander WaitForLeaderStableAsync) lets the cluster actually settle first. A
        // partition that cannot stabilise inside the timeout throws, which the bring-up loop
        // retries on fresh ports (maxStartAttempts).
        TimeSpan minStableFor = TimeSpan.FromMilliseconds(500);

        HashSet<int> seenPartitions = [];

        for (int i = 0; seenPartitions.Count < partitions && i < 200; i++)
        {
            string key = $"{i}/warmup";
            int partition = nodes[0].Raft.GetPartitionKey(key);
            if (!seenPartitions.Add(partition))
                continue;

            // Per-partition Raft questions are answered only by a node that hosts the partition;
            // under replica placement that is not every node, so pick a replica for each one.
            EmbeddedKahuna node = await NodeHostingAsync(nodes, partition).ConfigureAwait(false);

            await node.Raft.WaitForLeader(partition, CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(15))
                .ConfigureAwait(false);

            await node.Raft.WaitForLeaderStableAsync(partition, minStableFor, CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(15))
                .ConfigureAwait(false);
        }

        if (seenPartitions.Count < partitions)
            throw new AssertionException($"Failed to find all {partitions} partitions after 200 attempts");
    }

    /// <summary>
    /// A node that hosts <paramref name="partitionId"/>. Under legacy full replication every node
    /// does; under replica placement only the committed replica set does, and Raft refuses
    /// per-partition questions elsewhere.
    /// </summary>
    private static async Task<EmbeddedKahuna> NodeHostingAsync(EmbeddedKahuna[] nodes, int partitionId)
    {
        // Under replica placement a node materializes its partitions when it applies the committed
        // map, which can trail StartAsync by a moment; give the map a short window to land.
        long deadline = Environment.TickCount64 + 15_000;

        while (true)
        {
            foreach (EmbeddedKahuna node in nodes)
            {
                if (node.Raft.HostsPartition(partitionId))
                    return node;
            }

            if (Environment.TickCount64 >= deadline)
                throw new AssertionException($"No node hosts partition {partitionId}");

            await Task.Delay(50).ConfigureAwait(false);
        }
    }

    /// <summary>The first cluster node that hosts <paramref name="partitionId"/>; see the static overload.</summary>
    public Node NodeHosting(int partitionId)
    {
        foreach (Node node in LiveNodes)
        {
            if (node.Kahuna.Raft.HostsPartition(partitionId))
                return node;
        }

        throw new AssertionException($"No node hosts partition {partitionId}");
    }

    private void ValidateNodeIndex(int nodeIndex)
    {
        if ((uint)nodeIndex >= (uint)Nodes.Length)
            throw new ArgumentOutOfRangeException(nameof(nodeIndex), $"Node index {nodeIndex} is out of range [0, {Nodes.Length})");
    }

    public sealed class Node
    {
        internal Node(int index, EmbeddedKahuna kahuna, CommandExecutor executor, int starts, KillableSchemaTransport transport)
        {
            Transport = transport;
            Index = index;
            Starts = starts;
            SenderName = InProcessSchemaCluster.SenderName(kahuna.Raft.GetLocalEndpoint(), starts);
            Kahuna = kahuna;
            Executor = executor;
        }

        public int Index { get; }

        public EmbeddedKahuna Kahuna { get; }

        public CommandExecutor Executor { get; }

        public DatabaseDescriptor? Database { get; internal set; }

        /// <summary>The query result cache of the node, when the cluster was started with <c>resultCaches</c>.</summary>
        public QueryResultCache? ResultCache { get; internal init; }

        /// <summary>Set by <see cref="KillNodeAsync"/>. A killed node answers nothing, so the waits of the harness skip it.</summary>
        public bool IsKilled { get; internal set; }

        /// <summary>How many times the node was started; 1 until <see cref="RestartNodeAsync"/> starts it again.</summary>
        internal int Starts { get; }

        /// <summary>What this start of the node sends schema statements, deltas and acks with.</summary>
        internal KillableSchemaTransport Transport { get; }

        /// <summary>The name of this start of the node in the Kahuna transport. See <see cref="InProcessSchemaCluster.SenderName"/>.</summary>
        internal string SenderName { get; }

        /// <summary>Ends when the Kahuna node that <see cref="KillNodeAsync"/> stopped released its storage.</summary>
        internal Task Stopped { get; set; } = Task.CompletedTask;
    }

    /// <summary>
    /// Wraps <see cref="InMemoryCommunication"/> with per-endpoint delivery filters.
    /// Blocking a recipient drops all Raft messages sent TO that endpoint.
    /// Blocking a sender drops all Raft messages sent FROM that endpoint.
    /// Used by the fault-injection methods on <see cref="InProcessSchemaCluster"/>.
    /// </summary>
    internal sealed class FaultInjectingCommunication : ICommunication
    {
        private readonly InMemoryCommunication inner = new();

        private readonly ConcurrentDictionary<string, bool> blockedRecipients = new();
        private readonly ConcurrentDictionary<string, bool> blockedSenders = new();

        private static readonly Task<HandshakeResponse> emptyHandshake = Task.FromResult(new HandshakeResponse());
        private static readonly Task<RequestVotesResponse> emptyVotes = Task.FromResult(new RequestVotesResponse());
        private static readonly Task<VoteResponse> emptyVote = Task.FromResult(new VoteResponse());
        private static readonly Task<AppendLogsResponse> emptyAppend = Task.FromResult(new AppendLogsResponse());
        private static readonly Task<CompleteAppendLogsResponse> emptyComplete = Task.FromResult(new CompleteAppendLogsResponse());

        public void SetNodes(Dictionary<string, IRaft> nodes) => inner.SetNodes(nodes);

        public void BlockRecipient(string endpoint) => blockedRecipients[endpoint] = true;
        public void UnblockRecipient(string endpoint) => blockedRecipients.TryRemove(endpoint, out _);
        public void BlockSender(string endpoint) => blockedSenders[endpoint] = true;
        public void UnblockSender(string endpoint) => blockedSenders.TryRemove(endpoint, out _);

        private bool IsBlocked(RaftManager manager, RaftNode targetNode)
        {
            if (blockedSenders.ContainsKey(manager.GetLocalEndpoint())) return true;
            if (blockedRecipients.ContainsKey(targetNode.Endpoint)) return true;
            return false;
        }

        public Task<HandshakeResponse> Handshake(RaftManager manager, RaftNode node, HandshakeRequest request)
        {
            if (IsBlocked(manager, node)) return emptyHandshake;
            return inner.Handshake(manager, node, request);
        }

        public Task<RequestVotesResponse> RequestVotes(RaftManager manager, RaftNode node, RequestVotesRequest request)
        {
            if (IsBlocked(manager, node)) return emptyVotes;
            return inner.RequestVotes(manager, node, request);
        }

        public Task<VoteResponse> Vote(RaftManager manager, RaftNode node, VoteRequest request)
        {
            if (IsBlocked(manager, node)) return emptyVote;
            return inner.Vote(manager, node, request);
        }

        public Task<AppendLogsResponse> AppendLogs(RaftManager manager, RaftNode node, AppendLogsRequest request)
        {
            if (IsBlocked(manager, node)) return emptyAppend;
            return inner.AppendLogs(manager, node, CopyLogs(request));
        }

        public Task<CompleteAppendLogsResponse> CompleteAppendLogs(RaftManager manager, RaftNode node, CompleteAppendLogsRequest request)
        {
            if (IsBlocked(manager, node)) return emptyComplete;
            return inner.CompleteAppendLogs(manager, node, request);
        }

        public Task<BatchRequestsResponse> BatchRequests(RaftManager manager, RaftNode node, BatchRequestsRequest request)
        {
            if (IsBlocked(manager, node)) return Task.FromResult(new BatchRequestsResponse());
            return inner.BatchRequests(manager, node, CopyLogs(request));
        }

        private static BatchRequestsRequest CopyLogs(BatchRequestsRequest request)
        {
            if (request.Requests is not { } items || !items.Any(item => item.AppendLogs?.Logs is { Count: > 0 }))
                return request;

            List<BatchRequestsRequestItem> copies = new(items.Count);
            foreach (BatchRequestsRequestItem item in items)
            {
                copies.Add(item.AppendLogs is null
                    ? item
                    : new BatchRequestsRequestItem { Type = item.Type, AppendLogs = CopyLogs(item.AppendLogs) });
            }

            return new BatchRequestsRequest { Requests = copies };
        }

        /// <summary>
        /// The request with log entries of its own, as a message that crossed the network has. The leader
        /// marks its entries committed in place, and a follower that stores its Raft log on disk would
        /// otherwise write an entry that changes under it.
        /// </summary>
        private static AppendLogsRequest CopyLogs(AppendLogsRequest request)
        {
            if (request.Logs is not { Count: > 0 } logs)
                return request;

            List<RaftLog> copies = new(logs.Count);
            foreach (RaftLog log in logs)
            {
                copies.Add(new RaftLog
                {
                    Id = log.Id,
                    Type = log.Type,
                    Term = log.Term,
                    Time = log.Time,
                    LogType = log.LogType,
                    LogData = log.LogData,
                });
            }

            return new AppendLogsRequest(
                request.Partition, request.Term, request.Time, request.Endpoint, copies, request.PrevLogIndex, request.PrevLogTerm)
            {
                Quiesce = request.Quiesce,
                RetentionFloor = request.RetentionFloor,
                RetentionBudget = request.RetentionBudget,
            };
        }

        /// <summary>
        /// The interface has a default that rejects every snapshot. A follower whose entries the leader dropped would then
        /// never catch up.
        /// </summary>
        public Task<SnapshotResponse> SendInstallSnapshot(RaftManager manager, RaftNode node, SnapshotRequest request, CancellationToken cancellationToken = default)
        {
            if (IsBlocked(manager, node)) return Task.FromResult(new SnapshotResponse(false));
            return inner.SendInstallSnapshot(manager, node, request, cancellationToken);
        }

        /// <summary>The default never confirms a read index, and a leader exports a snapshot only when the index of the meta partition is confirmed.</summary>
        public Task<GetReadIndexResponse> GetReadIndex(RaftManager manager, RaftNode node, GetReadIndexRequest request, CancellationToken cancellationToken = default)
        {
            if (IsBlocked(manager, node)) return Task.FromResult(new GetReadIndexResponse(false));
            return inner.GetReadIndex(manager, node, request, cancellationToken);
        }

        public Task<JoinResponse> SendJoin(RaftManager manager, RaftNode node, JoinRequest request)
        {
            if (IsBlocked(manager, node)) return Task.FromResult(new JoinResponse(false));
            return inner.SendJoin(manager, node, request);
        }

        public Task<LeaveResponse> SendLeave(RaftManager manager, RaftNode node, LeaveRequest request, CancellationToken cancellationToken = default)
        {
            if (IsBlocked(manager, node)) return Task.FromResult(new LeaveResponse(false));
            return inner.SendLeave(manager, node, request, cancellationToken);
        }

        public Task<SetMemberRoleResponse> SendSetMemberRole(RaftManager manager, RaftNode node, SetMemberRoleRequest request, CancellationToken cancellationToken = default)
        {
            // A dropped role-transition request must not look like an idempotent no-op: the default
            // status on the response record is Success, so a blocked link has to say Errored explicitly
            // or the caller would treat the partition as having committed the transition.
            if (IsBlocked(manager, node)) return Task.FromResult(new SetMemberRoleResponse(false, Status: RaftOperationStatus.Errored));
            return inner.SendSetMemberRole(manager, node, request, cancellationToken);
        }

        // Gossip and the SWIM probes are forwarded too. The interface defaults drop them, which
        // leaves every peer "Suspect" and, more importantly, never delivers the load reports that
        // feed Kommander's leader hints: under replica placement a node routes an operation on a
        // partition it does not host by that hint, so without gossip the placement view the
        // production transport has never forms here. A blocked link drops them like any other
        // message, so a fault-injection test isolates a node completely.

        public Task<Kommander.Gossip.GossipAck> SendGossip(RaftManager manager, RaftNode node, Kommander.Gossip.GossipMessage digest, CancellationToken cancellationToken = default)
        {
            if (IsBlocked(manager, node)) return Task.FromResult(new Kommander.Gossip.GossipAck(0, null));
            return inner.SendGossip(manager, node, digest, cancellationToken);
        }

        public Task<Kommander.Gossip.PingResponse> SendPing(RaftManager manager, RaftNode node, Kommander.Gossip.PingRequest request, CancellationToken cancellationToken = default)
        {
            if (IsBlocked(manager, node)) return Task.FromResult(new Kommander.Gossip.PingResponse(false, 0));
            return inner.SendPing(manager, node, request, cancellationToken);
        }

        public Task<Kommander.Gossip.PingReqResponse> SendPingReq(RaftManager manager, RaftNode node, Kommander.Gossip.PingReqRequest request, CancellationToken cancellationToken = default)
        {
            if (IsBlocked(manager, node)) return Task.FromResult(new Kommander.Gossip.PingReqResponse(false));
            return inner.SendPingReq(manager, node, request, cancellationToken);
        }
    }
}
