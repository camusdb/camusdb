# Index usage — `SHOW INDEX USAGE`

CamusDB counts, for each index, how often statements read through it and how often writes change it.
The `SHOW INDEX USAGE` statement returns these counts for a database or for one table.

```sql
SHOW INDEX USAGE;                        -- every index of every table in the context database
SHOW INDEX USAGE FROM orders;            -- the indexes of one table
SHOW CLUSTER INDEX USAGE;                -- the same, with one row per index and node
SHOW CLUSTER INDEX USAGE FROM orders;
```

Each node counts the statements it ran. The plain form returns the counts of the node that runs it. The
[cluster form](#cluster-form) returns the counts of every node.

It is the CamusDB form of PostgreSQL's `pg_stat_user_indexes` and CockroachDB's
`crdb_internal.index_usage_statistics`. The counts are **on by default**.

## What it is for

An index that no statement reads costs one write for each row an `INSERT` adds, and more for an
`UPDATE` that changes its key. `SHOW INDEXES` lists the indexes, and `SHOW STATISTICS FOR` gives their
sizes, but neither says whether an index is read. This statement does.

An index is a candidate to drop when all of these conditions are true on every node over a long window.

- `reads` is 0,
- `constraint_reads` is 0, and
- `writes` is not 0.

A unique index or a primary key enforces a constraint. Zero reads alone do not make it removable.
An index that backs a foreign key shows its use in `constraint_reads`.

## What is counted

| Counted as | When |
|---|---|
| `reads` | A statement opens a read through the index: a unique lookup, a range scan, an `IN`-list seek set (one read per list), a semi-join or `EXISTS` probe, an index nested-loop probe batch, or a forced-index scan. |
| `constraint_reads` | A write checks a key through the index: a unique key an `INSERT` or `UPDATE` writes, the parent key a foreign-key check looks up, or the child key a parent delete or update probes. |
| `entries_read` | The index entries that those reads returned. |
| `writes` | The index entries that an `INSERT`, `UPDATE` or `DELETE` wrote or removed. An `UPDATE` that changes a key counts 2 (the old entry and the new one). An `UPDATE` that does not change the key of an index counts 0 for it. |

A full table scan reads the rows directly and does not count on any index.

`EXPLAIN` alone plans the statement and does not execute it. This means that it adds no counts.
`EXPLAIN (ANALYZE)` executes the statement and is counted.

Writes are counted when the write batch is accepted. If the transaction rolls back later, the writes
it staged remain in the counts.

## Result columns

| Column | Type | Meaning |
|---|---|---|
| `node` | `STRING` | The node that answered. |
| `database` | `STRING` | The context database. |
| `table` | `STRING` | The table. |
| `index` | `STRING` | The index name; `~pk` for the primary key. |
| `unique` | `BOOL` | True for a unique index or the primary key. |
| `reads` | `INT64` | Statement reads opened through the index. |
| `constraint_reads` | `INT64` | Reads that enforce a unique key or a foreign key. |
| `entries_read` | `INT64` | Index entries returned by all reads. |
| `last_read_at` | `STRING` | ISO-8601 UTC time of the newest read or constraint read; `NULL` when there was none since `tracked_since`. |
| `writes` | `INT64` | Index entries written or removed by DML. |
| `tracked_since` | `STRING` | ISO-8601 UTC time from which this node has counted the index. |

Each readable index has a row, also when all its counts are 0. An index with all-zero counts is the
case the statement is meant to find. An index in the middle of a backfill is not listed, the same as in `SHOW INDEXES`: it
takes writes and cannot be read yet.

### Reading `tracked_since`

The counts are complete from `tracked_since` onward. Its value depends on when the node first saw the index.

- An index that existed when this node first opened its table counts from the **node start**. A table
  that this node has not opened also shows the node start, with zero reads. This is correct, because a
  read opens the table.
- An index that appeared later, on a table this node already tracked — the case of `CREATE INDEX`
  after the start — counts from the **time the node first saw it**.

Always compare a window with `tracked_since` before you call an index unused. An index with zero reads
since an hour ago is not evidence of anything.

## Cluster form

`SHOW CLUSTER INDEX USAGE` asks every cluster member for its counts and returns one row per index and
node. It has the columns above and two more.

| Column | Type | Meaning |
|---|---|---|
| `counting` | `BOOL` | False when `index_usage_enabled` is off on that node. Its counts do not grow, and 0 reads there says nothing. |
| `error` | `STRING` | Why the node did not answer. `NULL` on every other row. |

A member that does not answer within `cluster_activity_peer_timeout_ms` gives one row at the top of the
result, with its `node` and its `error`, and all other columns `NULL`. The statement still returns the
rows of the other nodes. A member that runs a version without this statement also gives such a row.

The list of indexes comes from the catalog of the node that runs the statement. A peer sends its counts
from memory and does not open the database for it.

An index is unused in the cluster when all of these conditions are true.

- No row has an `error`.
- `counting` is true on every row of the index.
- `reads` and `constraint_reads` are 0 on every row of the index, and `writes` is not 0 on at least one.

The window of that answer starts at the latest `tracked_since` of the index's rows. The Cluster scope of the
[operator dashboard](operator-dashboard.md#reading-the-indexes-view) applies these rules and adds up the
counts.

The statement takes one slot of `cluster_activity_max_concurrent_fan_outs`, as the other
[cluster forms](query-activity.md#cluster-forms) do. Past that cap it returns `CADB0558`. On a standalone
node it returns the rows of that node.

## Worked example

```sql
SHOW INDEX USAGE FROM orders;
```

| index | unique | reads | constraint_reads | writes | last_read_at | tracked_since |
|---|---|---|---|---|---|---|
| ~pk | true | 912044 | 48120 | 48120 | 2026-10-26T15:59:58.201Z | 2026-10-12T08:00:01.004Z |
| orders_status_idx | false | 18821 | 0 | 61402 | 2026-10-26T15:59:41.880Z | 2026-10-12T08:00:01.004Z |
| orders_legacy_ref_idx | false | 0 | 0 | 48120 | NULL | 2026-10-12T08:00:01.004Z |

`orders_legacy_ref_idx` took 48,120 writes in two weeks and served no read and no constraint check on
this node. Another node can still read it. Run `SHOW CLUSTER INDEX USAGE FROM orders` before you drop it.

## Settings

```yml
index_usage_enabled: true
```

| Setting | Default | What it does |
|---|---|---|
| `index_usage_enabled` | `true` | Runtime-mutable and node-scoped. Off: no new counts, and the counts already taken are kept. |

The cost is a few interlocked additions per index access path and per write batch. No cost is added per row.

## Privileges

Both forms require a **superuser** or the [`MONITOR`](sql-authentication.md#4-granting-privileges)
privilege, the same bar as `SHOW ENGINE STATS`. The counts describe the workload of all tables on the
node, and a per-table grant cannot narrow them. The node that runs the cluster form checks the user. The
peers accept the request on the node secret.

## Limits

1. **It does not survive a restart.** The counts live in memory and start at zero when the node
   starts. Keep readings outside the node if you need a window longer than the node's uptime.
2. **The plain form is one node's view.** To call an index unused, use the cluster form and check that
   every node answered. A node that left the cluster took its counts with it, and they are in no answer.
3. **Inspection does not load tables.** The index list comes from the database's catalog. The
   statement does not load all the tables of the database into memory.

## Related

- [Operator dashboard](operator-dashboard.md#reading-the-indexes-view) — the Indexes view, which shows these counts for one database, of one node or of the cluster.
- [Statement statistics](statement-stats.md) — `SHOW STATEMENT STATS`, the statements behind the reads.
- [`SHOW STATISTICS FOR`](show-statistics.md) — index sizes and the optimizer's view of the data.
- [`SHOW ENGINE STATS`](engine-stats.md) — node-level metrics.
- [Slow query log](slow-query-log.md) — single slow statements, with the full-scan flag.
