# `SHOW CLUSTER MEMBERS`

`SHOW CLUSTER MEMBERS` lists the nodes of the cluster with their node ids and roles.

```sql
SHOW CLUSTER MEMBERS;
```

```text
┌─────────┬─────────────────┬───────┬────────────────┐
│ node_id │ endpoint        │ role  │ joined_version │
├─────────┼─────────────────┼───────┼────────────────┤
│ 1       │ localhost:7071  │ voter │ 1              │
│ 2       │ localhost:7072  │ voter │ 2              │
└─────────┴─────────────────┴───────┴────────────────┘
```

The rows are the committed Raft roster, which `GET /v1/cluster/membership` returns over HTTP. Use the
statement to see that a new node is a voter before you add the next one
([growing a one-node cluster](growing-a-one-node-cluster.md)).

The statement takes no argument and no `LIKE` filter. `MEMBERS` is not a reserved word. You can use it as
a table name or a column name, and also as an alias.

## Result columns

One row for each member, in roster order.

| Column | Type | Meaning |
|--------|------|---------|
| `node_id` | int64 | The `raft_node_id` of the member. NULL when the roster does not have it. See [Unknown node ids](#unknown-node-ids). |
| `endpoint` | string | The Raft address of the member, `raft_host:raft_port`. |
| `role` | string | `voter`, `learner` or `leaving`. |
| `joined_version` | int64 | The version of the roster that added the member. A founding member has 1. |

- A `voter` counts toward the quorum.
- A `learner` receives the data and does not vote. A node that joins is a learner until it catches up.
- A `leaving` member moves its replicas to the other nodes before it leaves the cluster.

## Roster and liveness

The role does not show that a node is up. A node that stops keeps its row and its role. Raft removes a
dead member after a grace period, which is 10 minutes by default. To see if a node can serve requests, use
its [health probe](cluster-health.md).

The node that executes the statement answers from its own memory and calls no peer. All nodes have the
same roster. A node that is behind can show the previous one for a moment.

## Unknown node ids

The node that creates the roster of a new cluster knows its own id only. It records the other nodes of
`peers` by endpoint, and their `node_id` is NULL on every node. A node that joins later reports its id.

## Standalone node

A standalone node returns one row, for itself. A node that is joining returns no rows until it receives
the roster.

## Privileges

When authentication is enabled, `SHOW CLUSTER MEMBERS` requires a **superuser** or the
[`MONITOR`](sql-authentication.md#4-granting-privileges) privilege, as
[`SHOW PARTITIONS`](show-partitions.md) does. `GET /v1/cluster/membership` requires a superuser.

The statement opens no database, so it runs with no database in scope.
