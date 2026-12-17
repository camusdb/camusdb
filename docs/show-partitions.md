# `SHOW PARTITIONS`

CamusDB stores its data in Raft partitions. Partition 0 is the system partition. It stores the
cluster membership and the partition map. The data partitions store the key spaces of the tables and
their indexes. `SHOW PARTITIONS` lists the partitions over SQL, as seen by the node that executes it.

```sql
SHOW PARTITIONS;
```

Its result shows the state of each partition on this node, and you can use it to find the following.

- How many partitions the cluster has, and which ones are active.
- Which node leads each partition, and whether this node leads it.
- Which nodes host each partition, and in which role (voter, learner, removing).
- Which partitions wait for a replica set.
- Which partition is busy or slow to commit.
- Which partition has a follower that falls behind.

For the nodes of the cluster with their ids and roles, see
[`SHOW CLUSTER MEMBERS`](show-cluster-members.md).
For the partition that serves one table or index span, see [`SHOW RANGES`](show-ranges.md). For the
Kahuna and Kommander meters of the node, see [`SHOW ENGINE STATS`](engine-stats.md).
`GET /v1/cluster/placement` returns part of the same data over HTTP. The
[operator dashboard](operator-dashboard.md#reading-the-partitions-tab) shows the same rows in its Cluster
view.

`PARTITIONS` is not a reserved word. You can use it as a table name or a column name, and also as an alias.
The statement takes no argument and no `LIKE` filter.

## Result columns

One row for each partition. Partition 0 is the first row; the data partitions follow in ascending
`partition_id` order. A removed partition is not shown.

| Column | Type | Meaning |
|--------|------|---------|
| `node` | string | Endpoint of the node that answers. All values in the row are this node's view. |
| `partition_id` | int64 | Raft partition id. 0 is the system partition. |
| `kind` | string | `system` for partition 0, `data` for all other partitions. |
| `state` | string | `active`, `splitting` or `draining`. |
| `routing` | string | `hash_range` or `unrouted`. An unrouted partition receives no hash-routed key; key-range sharding places spans on it. NULL for partition 0. |
| `hash_start` | int64 | Start of the hash range. NULL for partition 0 and for an unrouted partition. |
| `hash_end` | int64 | End of the hash range. NULL for partition 0 and for an unrouted partition. |
| `generation` | int64 | Map generation, the split, merge and move fence. NULL for partition 0. |
| `leader` | string | Leader endpoint. **NULL means that this node knows no leader it can reach. Another node can still know one.** |
| `leader_source` | string | `local` or `gossip`. NULL when `leader` is NULL. See [Leader columns](#leader-columns). |
| `leader_is_local` | bool | This node hosts the partition and believes that it leads it. |
| `hosted_locally` | bool | This node hosts the partition. |
| `term` | int64 | Raft term on this node. NULL when this node does not host the partition. |
| `commit_index` | int64 | Commit frontier on this node. NULL when this node does not host the partition, or when the partition has not committed any entry. |
| `replication_factor` | int64 | Effective replication factor. 0 means full replication. |
| `voters` | string | Comma-joined endpoints with the voter role. **Empty means legacy full replication. It does not mean that there are no replicas.** |
| `learners` | string | Comma-joined endpoints with the learner role. Empty when none. |
| `removing` | string | Comma-joined endpoints with the removing role. Empty when none. |
| `awaiting_placement` | bool | The partition is active and its replication factor asks for a replica set, but it does not have one yet. |
| `log_ops_per_sec` | float64 | Write rate of the leader (moving average). |
| `wal_queue_depth` | int64 | WAL writes queued at the leader. |
| `commit_wait_ms` | float64 | Time from enqueue to durable write at the leader (moving average). |
| `max_follower_lag` | int64 | The largest number of committed entries that a follower's durable frontier is behind. Leader only. |
| `stalled_followers` | int64 | Number of followers whose disk is in a WAL stall, as seen by the leader. Leader only. |

## Node-local answer

The statement reads the in-memory Raft state of the node that executes it, and nothing else. It calls no peer and
reads no WAL or KV data.

All nodes have the same committed partition map. This means that all nodes list the same partitions. The
leader, the term, the commit index and the follower health are this node's view. During an election,
two nodes can show different values for the same partition. That difference is expected and is not an
error. To compare nodes, run the statement on each node.

Each run reads live values. The statement uses no cache.

## Leader columns

When this node believes that it leads a partition, `leader` is the endpoint of this node and
`leader_is_local` is true.

For the other partitions, `leader` is a best-effort hint. The `leader_source` column shows where the
hint comes from.

- `local`: this node hosts the partition, and the value is the belief of this node. When this node
  does not have a belief yet, for example during an election, Kommander gives the newest gossiped
  claim. The column shows `local` in that case too.
- `gossip`: this node does not host the partition. The value is the newest load report in which a
  peer claims the partition.
- NULL: this node knows no leader it can reach.

When this node hosts a partition and has heard from no leader for it for longer than the leaderless
threshold (3 × `kahuna.end_election_timeout_ms`), `leader` is NULL. The belief of the node still
names the last leader, and on the minority side of a network split that can be a node that is gone.
The [health probe](cluster-health.md#partitions-without-a-leader) lists the same partitions in
`leaderlessPartitions`.

A node learns the leaders of the partitions that it does not host only from load-report gossip.
Gossip is on when `replication_factor` is above 0, when `enable_leader_balancer` or
`enable_placement_rebalancer` is on, or when `enable_load_reports` is on. With gossip off, the leader
is NULL for each partition that the node does not host.

The leader value is a hint, and correctness does not depend on it. Execution always resolves the
leader again. This means that a stale hint can cost a network hop, but it does not cause a wrong answer.

## Replica columns

An empty `voters` string means legacy full replication: all roster voters host the partition. It
does not mean that the partition is unreplicated. The system partition always uses full replication.
This means that its `voters` string is always empty and its `replication_factor` is 0.

Under replica placement, `voters`, `learners` and `removing` together list all the nodes that host the
partition. A learner receives the log but does not vote. A removing replica hosts the partition
but no longer counts toward the quorum.

`awaiting_placement` is true for a partition that is active, has an empty replica list, and has a
replication factor above 0. All roster voters host such a partition until the placement pass gives
it a replica set.

## Load and follower health

`log_ops_per_sec`, `wal_queue_depth` and `commit_wait_ms` describe the leader. On the leader they come
from the local WAL scheduler. On any other node they come from the last load report of the leader.
**A value of 0 can mean "no report yet"** as well as "idle".

`max_follower_lag` and `stalled_followers` exist only on the node that leads the partition. The
reason is that only the leader records what each follower acknowledged. On the other nodes both
columns are NULL.

- The lag of one follower is the leader's commit index minus the follower's durable frontier. A
  follower that has not reported a durable frontier yet counts as behind by all entries of the log.
- A follower that has not acknowledged the current leader yet is left out. Its lag is unknown, which
  is different from "caught up". When no follower has reported, `max_follower_lag` is NULL.
- Under full replication, the followers are the peers that this node sees.

## NULL values

| Column | NULL when |
|--------|-----------|
| `routing`, `hash_start`, `hash_end`, `generation` | Partition 0, which is not an entry of the hash-routing map. `hash_start` and `hash_end` are also NULL for an unrouted partition. |
| `leader`, `leader_source` | This node knows no leader, or it hosts the partition and has heard from no leader for it past the leaderless threshold. |
| `term` | This node does not host the partition. It is also NULL for partition 0. Kommander does not give the term of the system partition. |
| `commit_index` | This node does not host the partition, or the partition has not committed any entry. |
| `max_follower_lag` | This node does not lead the partition, or no follower has reported. |
| `stalled_followers` | This node does not lead the partition. |

For any other column, NULL means that its read failed. A partition can move or be removed between the
map read and a later read for that partition. The cells that the failed read feeds are then NULL, and
the statement returns the other rows as usual.

## Standalone node

A standalone node hosts and leads all partitions. In each row, `leader_is_local` and
`hosted_locally` are true, and `leader` is the local endpoint. The replica columns are empty.

A standalone node does not have followers. `max_follower_lag` is NULL and `stalled_followers` is 0.
The Raft roster of a standalone node contains two phantom witness peers. They store no data, and the
statement does not list them as followers.

## Joining node

A node that is joining the cluster does not have a committed partition map yet. It returns the
partition 0 row only. The statement does not wait for the map.

## Privileges

`SHOW PARTITIONS` requires a **superuser** or the [`MONITOR`](sql-authentication.md#4-granting-privileges) privilege when authentication is
enabled. It has the same bar as `SHOW ENGINE STATS`: leaders, replica sets, commit frontiers and write
load describe the cluster topology and the workload of the node, and no per-database grant limits
them. `GET /v1/cluster/placement` gives the same data and requires a superuser. With authentication
disabled, any client can run it.

The statement needs no database. It does not open a database or start a transaction.

## What it does not report

- **No tables or key spaces.** A partition stores the key spaces of many tables. To find the partition
  of a table or index span, use [`SHOW RANGES`](show-ranges.md).
- **No cluster-wide form.** All columns describe the node that answers.
- **No changes.** Leadership transfer, replication-factor change and split stay on their own
  surfaces.
