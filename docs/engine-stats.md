# `SHOW ENGINE STATS`

CamusDB embeds Kahuna (the transactional KV store) and Kommander (the Raft implementation) **in the
CamusDB process**. Both libraries publish operational metrics through `System.Diagnostics.Metrics`.
Since they are in-process, CamusDB observes these metrics directly and exposes them as a SQL statement.

```sql
SHOW ENGINE STATS;
SHOW ENGINE STATS LIKE 'raft.executor%';
```

This statement shows engine internals. For table statistics, the optimizer's view of your data, see
[`SHOW STATISTICS FOR <table>`](show-statistics.md), [`ANALYZE`](automatic-analyze.md) and
[the query planner guide](query-planner.md). For placement, where a table's data
lives across partitions, see [`SHOW RANGES`](show-ranges.md). For the Raft partitions themselves, with
their leaders, replicas, commit frontiers and load, see [`SHOW PARTITIONS`](show-partitions.md).

## What it is for

Kommander logs a latency warning when a dispatch is slow. The following line is an example.

```text
warn: Kommander.IRaft[0] [RaftPartitionExecutor/1] Slow dispatch: CheckLeader took 468ms
```

That line tells you a dispatch was slow *once*. `SHOW ENGINE STATS` tells you, from the SQL console,
whether it is a spike or a pattern. The query below reads the dispatch latency histogram.

```sql
SHOW ENGINE STATS LIKE 'raft.executor.operation_duration_ms';
```

| node | source | metric | tags | kind | count | total | min | max | last |
|---|---|---|---|---|---|---|---|---|---|
| localhost:8004 | kommander | raft.executor.operation_duration_ms | operation_class=Control,partition_id=1 | histogram | 12043 | 9821.5 | 0.01 | 468.2 | 0.03 |

The `max` is the worst dispatch since the process started; `last` is the most recent one. A `max` far
above the `total/count` average, with a `last` back at normal, is the signature of a periodic stall.
It does not indicate sustained pressure. [Correlating a slow dispatch with a background cycle](#correlating-a-slow-dispatch-with-a-background-cycle)
shows how to find what it lines up with.

## Result columns

| column | meaning |
|---|---|
| `node` | the local Raft endpoint this row came from |
| `source` | which meter published it: `kommander` or `kahuna`; `camusdb` for a count maintained by CamusDB; `camusdb.server` for the `CamusDB.Server` meter, which records only while performance diagnostics are on |
| `metric` | instrument name as the library publishes it |
| `tags` | canonical `k=v` pairs, comma-separated and key-sorted; empty when the metric is untagged |
| `kind` | `counter`, `histogram`, or `gauge` |
| `count` | for a counter, its total; for a histogram, the observation count; for a sampled gauge, `1` |
| `total` | counter total, or histogram sum; NULL for a gauge |
| `min` / `max` / `last` | histogram distribution; `last` only for a gauge; all NULL for a counter |

Rows are ordered by `source`, `metric`, `tags`. This means that the output of two invocations diffs cleanly.

## Reading the window correctly

Three properties of the output decide how to read the numbers.

- **Counters and histograms are cumulative since process start.** There is no reset. To measure a
  window, run the statement twice and subtract — a single reading of `raft.wal.batches_total` does not
  tell you the current rate.
- **Gauges have no history.** They are sampled at the instant the statement is executed, and only
  `last` is filled in. An observable *counter* is reported as a gauge whose `last` is its running total.
- **The statement is node-local and never forwards to the leader.** In a cluster each node answers
  only for itself, which is what you want when one node is slow. To see the cluster, query
  each node. The `node` column is there so output pasted into an issue says which
  one it came from.

## Correlating a slow dispatch with a background cycle

The usual cause of a once-a-minute latency spike is a periodic background cycle contending with the
Raft executor. To find it, take two readings a minute apart.

```sql
SHOW ENGINE STATS LIKE 'raft.executor%';   -- reading 1
-- wait
SHOW ENGINE STATS LIKE 'raft.executor%';   -- reading 2
```

If `raft.executor.operation_duration_ms.max` jumped between the two readings while
`raft.executor.operations_total` grew only slightly, the stall was not caused by load. Then widen the
filter and look for what *did* advance in the same interval — `kahuna.kv.write.*` for write-path
batching, `raft.wal.*` for WAL flush behavior, `kahuna.backup.*` for a backup or PITR cycle.

Kahuna's **collection-tick** statistics show most directly whether a collect cycle caused the stall.

| metric | tells you |
|---|---|
| `kahuna.collect.cycle.duration` | how long a collect cycle held the actor's mailbox thread — spikes here line up with the latency spikes they cause |
| `kahuna.collect.evicted` | entries reclaimed, tagged `reason=tombstone\|expiry\|lru\|idle` |
| `kahuna.collect.inspected` | entries walked, tagged `scan=expiry\|lru`; far exceeding evicted means cycles are burning budget on pinned entries |
| `kahuna.collect.backlogged` | cycles that carried work past their budget — approaching the cycle count means collection is not keeping up |

The following metrics are also useful starting points.

| metric | tells you |
|---|---|
| `raft.executor.operation_duration_ms` | per-operation dispatch latency, by partition and operation class |
| `raft.executor.rejections_total` | proposals refused because a partition queue was full — sustained non-zero means overload |
| `raft.wal.batch_size` | WAL batching efficiency; a mean near 1 means no coalescing is happening |
| `raft.heartbeat_delay_ms` | leader scheduling pressure; well above the heartbeat interval means CPU starvation |
| `raft.elections_started_total` | leadership churn |
| `kahuna.kv.write.batches` / `kahuna.kv.write.entries` | write aggregator effectiveness — entries ÷ batches is the average coalescing factor |

### Range auto-split outcomes

These five are cumulative process counters, each tagged with the `keyspace` it acted on. They are the
only way to tell "the range is not hot yet" from "the range is hot, and the split was refused". The
placement views show the shape of the key space, and they do not show the splitter's decisions. A counter
that has not fired yet does not appear as a row. See [key-range-sharding.md](key-range-sharding.md) for the policy that
drives them.

| metric | tells you |
|---|---|
| `kahuna.range.splits` | splits committed, by either the count branch or the load branch |
| `kahuna.range.split.indivisible_refusals` | the load is on one key, and no boundary can relieve it; splitting is not the fix |
| `kahuna.range.split.no_relief_skips` | no peer was available to host the child; the split would have added a Raft group and relieved no load |
| `kahuna.range.split.settle_skips` | the range split recently and is being left to settle; rising against a low split count means the settle window is long relative to the load |
| `kahuna.range.merge.warm_skips` | two neighbours are small enough to merge but too warm; merging would re-trigger a split |

## Permissions

`SHOW ENGINE STATS` requires a **superuser** or the [`MONITOR`](sql-authentication.md#4-granting-privileges) privilege when authentication is
enabled. It is deliberately held to a higher bar than `SHOW DATABASES`: that statement is filtered down
to what the caller can already reach, whereas engine metrics describe Raft topology and whole-node
workload volume, which no per-database grant scopes down. With authentication disabled, it is available
like any other statement.

## Configuration

```yml
engine_metrics_enabled: true   # default
```

Observing the meters costs one delegate call and a dictionary lookup per measurement; with the flag off
no listener is attached and the meters revert to their zero-cost unobserved state. You should turn it
off only to benchmark that overhead itself.

When collection is disabled, the statement **succeeds and returns zero rows**. This means that a script
polling a fleet does not have to special-case which nodes have it enabled.

This setting is independent of the `diagnostics:` section, which configures OpenTelemetry/Prometheus
export. You can enable either one alone, and both can read the same meters.

### Statement statistics

When [statement statistics](statement-stats.md) have been enabled on the node, three `camusdb` rows
describe the state of their table.

| metric | tells you |
|---|---|
| `statement_stats.shapes` | shapes held now (gauge) |
| `statement_stats.evicted` | shapes removed, with their totals, to make room for new ones (counter, one per shape) |
| `statement_stats.dropped` | executions that were not counted because their shape is new and the table was full of shapes in use (counter, one per execution); a value that moves means the workload has more shapes than `statement_stats_max_shapes` |

### Join fallbacks

With `spill_enabled` off, a hash join whose build side passes `hash_join_max_build_rows` rows or
`hash_join_max_build_bytes` estimated bytes is executed as a nested-loop join. That join compares each row of one side with each row of the other.
However, the plan shows a hash join. One `camusdb` row counts these fallbacks.

| metric | tells you |
|---|---|
| `join.nested_loop_fallbacks` | hash joins that ran as a nested-loop join since the process started (counter); a value that grows means some joins take time in proportion to the product of their two sides |

The row is present when `spill_enabled` is off, or when a fallback ran since the process started. With
spill on, a large build goes to the Grace hash join and the fallback does not run. The count is for
each execution of the join. A statement that executes one join more than once adds more than one.

Each fallback also writes a warning to the server log, at most one each minute. The warning names the
database, the right side of the join and the limit that the build passed, and gives the number of
fallbacks since the previous warning.
The warning does not include SQL text. To find the statement, run it with [`EXPLAIN (ANALYZE)`](explain.md) and look for
`ran=nested-loop-fallback`, or look for slow joins in the [slow query log](slow-query-log.md).

## Related

`SHOW ENGINE STATS` describes the node. For the individual statements that were slow on it, with the
full-scan and spill facts that explain each duration, see the
[slow query log](slow-query-log.md). For running totals per statement shape see
[`SHOW STATEMENT STATS`](statement-stats.md), and for which indexes statements read see
[`SHOW INDEX USAGE`](index-usage.md). For the state of each Raft partition on the node, see
[`SHOW PARTITIONS`](show-partitions.md).
