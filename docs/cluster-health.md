# Cluster health probe

`GET /v1/cluster/health` tells a load balancer or an orchestrator whether a node can serve requests.
It answers HTTP 200 with `ready: true` when the node can serve, and HTTP 503 with `ready: false` when
it cannot. The route needs no credential, because a probe has none.

```sh
curl -s -w " HTTP %{http_code}\n" http://localhost:5096/v1/cluster/health
```

## Contents

- [What `ready` covers](#what-ready-covers)
- [Partitions without a leader](#partitions-without-a-leader)
- [Response fields](#response-fields)
- [Access](#access)

## What `ready` covers

A node is ready when all of the following hold:

- Cluster initialization has finished. A node answers HTTP before it can serve a request.
- Its roster role serves requests. `NotMember` (evicted while it was down) and `Leaving`
  (decommissioned) do not.
- Its key-value store has no storage fault, and no partition it hosts has a Raft storage verdict.
  See [Storage damage](configuration.md#storage-damage).
- It can reach a leader for its partitions, by the rule in
  [Partitions without a leader](#partitions-without-a-leader).

`commitStalled` and `hostedPartitions` do not change `ready` or the status code.

- `commitStalled` is true while this node leads a partition with an open backfill refusal or a
  failing snapshot transfer. The partition can still commit through its healthy majority, so the
  node still serves. Alarm on this field in a monitor.
- `hostedPartitions` can be 0 on a ready node. Under a replication factor, a node that hosts no data
  partition serves every key by forwarding it. Do not gate a probe on it.

## Partitions without a leader

A partition is leaderless on a node when the node has heard from no leader for it for longer than
the leaderless threshold. The threshold is 3 × `kahuna.end_election_timeout_ms`, 12 s with the
default of 4000 ms. A normal failover elects a new leader well inside it.

The node lists its leaderless partitions in `leaderlessPartitions`, and answers HTTP 503 when:

- the system partition (partition 0) is leaderless, or
- more than half of the partitions it hosts are leaderless, the system partition counted.

This is the state of a node on the minority side of a network split, and of the last node alive
after the others stopped. Writes through such a node wait out their timeouts or fail with a
retryable error. The 503 makes a load balancer send clients to the nodes that can still elect
leaders.

With fewer leaderless partitions, `ready` does not change. A partition with no leader anywhere is
leaderless on each of its replicas, and a stricter rule would take all of them out of the load
balancer while they still serve the other partitions. Every voter hosts the system partition, so
when the system partition has no leader anywhere, every node answers 503.

A quiesced follower counts its leader as present while the leader's node is alive. Its leader stops
heartbeats on purpose, so silence alone does not make the partition leaderless.

When the partitions elect leaders again, the list clears and the probe answers HTTP 200.
[`SHOW PARTITIONS`](show-partitions.md#leader-columns) shows NULL as the leader of a hosted partition
that is leaderless on the node, so it does not name a node that is gone.

The node on the minority side of a three-node cluster whose other two nodes stopped answers:

```json
{
  "ready": false,
  "initialized": true,
  "localRole": "Voter",
  "hostedPartitions": 2,
  "commitStalled": false,
  "stalledPartitions": [],
  "storageFault": null,
  "partitionStorageFaults": null,
  "leaderlessPartitions": [
    { "partitionId": 0, "leaderlessMs": 13140, "leaderlessThresholdMs": 12000 },
    { "partitionId": 1, "leaderlessMs": 13087, "leaderlessThresholdMs": 12000 },
    { "partitionId": 2, "leaderlessMs": 13102, "leaderlessThresholdMs": 12000 }
  ]
}
```

## Response fields

| Field | Meaning |
|---|---|
| `ready` | The node can serve requests. Decides the status code: 200 when true, 503 when false. |
| `initialized` | Cluster initialization has finished on this node. |
| `commitStalled` | This node leads a partition with an open backfill refusal or a failing snapshot transfer. Does not change `ready`. |
| `localRole` | The node's roster role: `Voter`, `Learner`, `Leaving` or `NotMember`. |
| `hostedPartitions` | The number of data partitions this node hosts. The system partition is not counted. |
| `stalledPartitions` | One entry for each partition behind `commitStalled`. The full picture is at `/v1/cluster/backfill-status` and `/v1/cluster/snapshot-status`. |
| `storageFault` | The storage engine's message when this node's key-value store is fail-stopped, or found empty while the Raft log holds history. Null when the store is intact. Clears `ready`. |
| `partitionStorageFaults` | One line for each hosted partition with a Raft storage verdict. Null when there is none. Clears `ready`. |
| `leaderlessPartitions` | One entry for each hosted partition that is leaderless on this node: `partitionId`, `leaderlessMs` (how long the node has been without a leader for it) and `leaderlessThresholdMs`. Null when there is none. Clears `ready` by the rule in [Partitions without a leader](#partitions-without-a-leader). |

## Access

With authentication off, every caller receives all fields.

With authentication on, a caller that is not a superuser receives the status code, `ready`,
`initialized` and `commitStalled`. The other fields name partitions, peers or files, so they come back
empty: `localRole` is an empty string, `hostedPartitions` is 0, `stalledPartitions` is an empty list,
and the other fields are null. See [Cluster routes](sql-authentication.md) in the authentication guide.
