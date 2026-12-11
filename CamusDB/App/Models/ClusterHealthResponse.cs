/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.App.Models;

/// <summary>
/// Readiness probe answer for the local node. <c>Ready</c> requires cluster initialization to have
/// completed AND a serving roster role — a node can answer HTTP long before it can serve a single
/// key/value request. <c>HostedPartitions</c> is informational only: under a replication factor a
/// node hosting zero data partitions is still ready (it serves every key by forwarding), so probes
/// must never gate on it.
///
/// <para><c>Ready</c> also requires that this node can reach a leader for its partitions, by the rule
/// in <see cref="LeaderlessPartitions"/>. A node on the minority side of a network split still
/// answers HTTP, but no leader can be elected for its partitions and writes through it wait out their
/// timeouts, so it answers 503 and a load balancer sends clients to the majority side.</para>
///
/// <para><c>CommitStalled</c> is the replication-liveness signal readiness deliberately is not: it
/// is true while this node leads a partition with an open backfill-refusal episode or a failing
/// snapshot rescue. Such a partition may still commit through its healthy quorum, so this must not
/// flip <c>Ready</c> (and does not change the HTTP status) — but it is exactly the degraded state
/// that container liveness and <c>Ready</c> alone cannot see, and the state a monitor should alarm
/// on before the next fault turns it into an outage. Details per partition are in
/// <c>StalledPartitions</c>; the full per-peer picture is at <c>/v1/cluster/backfill-status</c> and
/// <c>/v1/cluster/snapshot-status</c>.</para>
/// </summary>
public sealed class ClusterHealthResponse
{
    public bool Ready { get; set; }

    public bool Initialized { get; set; }

    public string LocalRole { get; set; } = "";

    public int HostedPartitions { get; set; }

    public bool CommitStalled { get; set; }

    public List<ClusterStalledPartitionModel> StalledPartitions { get; set; } = new();

    /// <summary>
    /// The storage engine's message when this node's key-value store is fail-stopped on damage, or the
    /// notice that the store was found empty at start while the Raft log holds history. Null while the
    /// store is intact as far as the node can tell. Unlike <see cref="CommitStalled"/>, this clears
    /// <see cref="Ready"/>: the node does not serve from that store. The text names files and paths, so
    /// only a superuser sees it when authentication is on.
    /// </summary>
    public string? StorageFault { get; set; }

    /// <summary>
    /// One line for each hosted partition whose Raft storage verdict is not healthy: lost acknowledged
    /// entries, an application floor below the compaction floor, a fail-stopped log engine, or a failed
    /// restore. Null when there is none. Any entry clears <see cref="Ready"/>. A replica with a repairable
    /// verdict clears this by itself when its leader repairs it.
    /// </summary>
    public List<string>? PartitionStorageFaults { get; set; }

    /// <summary>
    /// The partitions this node hosts that have had no leader it can reach for longer than the
    /// leaderless threshold (3 × Kommander's <c>EndElectionTimeout</c>, past the time a normal failover
    /// takes). Null when there is none. The system partition counts as a hosted partition.
    /// <para>The node answers 503 when the system partition is in this list, or when more than half of
    /// the partitions it hosts are. That is how the minority side of a network split looks. With fewer
    /// entries <see cref="Ready"/> does not change: one partition with no leader anywhere would
    /// otherwise take every replica of it out of the load balancer, and the node still serves the
    /// partitions that have a leader. Names partitions, so only a superuser sees it when
    /// authentication is on.</para>
    /// </summary>
    public List<ClusterLeaderlessPartitionModel>? LeaderlessPartitions { get; set; }
}

/// <summary>
/// One hosted partition with no reachable leader past the leaderless threshold, as Kommander reports
/// it (<c>IRaft.GetPartitionLeaderStatus</c>). A quiesced follower whose leader is alive does not
/// appear here: its leader stops heartbeats on purpose, and the follower counts the leader as present.
/// </summary>
public sealed class ClusterLeaderlessPartitionModel
{
    public int PartitionId { get; set; }

    /// <summary>How long this node has been without a leader for the partition, in milliseconds.</summary>
    public long LeaderlessMs { get; set; }

    /// <summary>The length past which a leaderless period counts, in milliseconds.</summary>
    public long LeaderlessThresholdMs { get; set; }
}
