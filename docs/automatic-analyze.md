# Automatic ANALYZE (background statistics refresh)

CamusDB refreshes the optimizer's statistics automatically. As tables change, a background job
detects when a table's histograms and distinct-value counts have gone stale and re-`ANALYZE`s it. A
user does not need to run `ANALYZE TABLE`. The job is designed to avoid spikes in memory, CPU or disk
use, and it does not interfere with foreground queries or writes.

This document describes how it works and how to tune it. For the statistics themselves and how the
planner consumes them, see [`docs/query-planner.md`](./query-planner.md). Manual `ANALYZE TABLE` is
unchanged and remains the authoritative way to force a refresh.

To see what a table's statistics currently are — including how stale they have become and whether
this job has refreshed them yet — use
[`SHOW STATISTICS FOR <table>`](./show-statistics.md).

> **Status:** the feature is **on by default** (`auto_analyze_enabled = true`). Set it to `false` in
> `config.yml` to go back to manual-only `ANALYZE`.

## Why it exists

The cost-based optimizer relies on per-table statistics — row counts, per-column min/max, histograms,
and number-of-distinct-values (NDV) — to estimate selectivity and pick plans. Those are built by
`ANALYZE`. Between `ANALYZE` executions, DML updates the row/index counts, but **histograms and NDV drift**: after
enough inserts/updates/deletes they no longer describe the data, and the planner makes poor choices
(wrong index, wrong join order). Automatic ANALYZE closes that gap by refreshing stale tables in the
background, modeled on CockroachDB's automatic statistics collection.

## How staleness is detected

Each committed row mutation (insert + update + delete) increments a per-table
`MutationsSinceAnalyze` counter, tracked in `StatisticsManager` and persisted alongside the rest of a
table's statistics. A table is considered **stale** when its mutations since the last analyze reach a
threshold that grows with the table's row count.

```
mutations_since_analyze >= fraction_stale_rows * row_count + min_stale_rows
```

- `fraction_stale_rows` (default `0.20`) is the proportional trigger — a fifth of the table changing.
- `min_stale_rows` (default `500`) is an absolute floor. It prevents small tables and light churn from
  causing constant re-analysis.
- A table that has never been analyzed follows the same rule: it is stale after `min_stale_rows` mutations
  plus the proportional part.
- An empty table that has not been mutated is not stale.

Deletes count as churn too. This means that a table that is fully rewritten (same row count, all rows
replaced) trips the threshold.

## How a background ANALYZE runs (cheap and non-interfering)

The background collector produces the **same statistics** as manual `ANALYZE`, but with three hard
guarantees that keep it from disrupting a busy node.

### 1. Bounded, constant peak memory

The background path uses samples and sketches of a fixed size. This means that peak memory depends on the
sample size and does not grow with the table. Manual `ANALYZE` has the same property with a larger bound:
it holds up to `stats_analyze_sample_rows` (default `100,000`) values per column, and its statistics are
exact up to that size.

- **Histograms** are built from a bounded [reservoir sample](../CamusDB.Core/Statistics/ReservoirSampler.cs)
  (Vitter's Algorithm R) of at most `auto_analyze_histogram_sample_rows` (default `10,000`) values per
  column. The most common values of the sample (`stats_top_values`) are kept with the histogram, with
  their sample counts, which the estimates read as shares.
- **NDV** is estimated with a small [HyperLogLog](../CamusDB.Core/Statistics/HyperLogLog.cs) sketch
  (~2 KB per column at the default precision). An exact distinct-set is not built.
- **Row and index-entry counts** stay exact — they're running integers, O(1) memory.

Both sketches use deterministic, seeded hashing. A given data set therefore yields reproducible
statistics.

### 2. Throttled scan

The scan is paced to `auto_analyze_max_rows_per_second` (default `50,000`), delaying between batches
so that it does not saturate a core or the KV read path. It also re-checks ownership and load at each batch
boundary (`auto_analyze_ownership_check_rows`, default `1,000` rows).

**Under foreground load the scan slows down. It does not stop.** The load is the number of data requests
in progress on the node that sweeps, over HTTP and gRPC. Each request counts once. An open transaction
that waits for its client does not count. Above `auto_analyze_load_pause_threshold` (default `32`) the rate
is:

```
max_rows_per_second * load_pause_threshold / load
```

For example, with the defaults a load of 64 gives 25,000 rows per second. The rate goes back up when the
load falls. Two floors apply, and the higher one wins:

- A tenth of the full rate.
- The rate that reads the table in half of the PITR window (`kahuna.pitr_window_seconds`, one hour by
  default). The scan reads one snapshot from start to end, and the store keeps the history of a snapshot
  for at least that window. A slower scan of a large table would lose its snapshot (`CADB0847`) before it
  finished, on each attempt.

When `auto_analyze_max_rows_per_second` sets no cap, the full rate under load is 50,000 rows per second.

### 3. Lock-free reads — no interference, no priority inversion

The background scan opens a **dedicated** serializable read-only snapshot transaction (a single minted
HLC timestamp, no range locks, no read-set folding). Because it takes no locks, it can neither block
nor be blocked by a foreground query or writer, and it cannot cause a writer to abort. Manual `ANALYZE`
reads in the same way: it opens its own snapshot and does not read through the transaction of the caller.

### Atomic, delta-safe publication

When the scan finishes, the new statistics are published in a **single KV transaction**. A partial mix
of old and new fields is not possible. Publication also preserves any DML that committed **during**
the scan. The row and index counts become what the scan counted, plus what committed while it ran:

- **Changes on the node that ran the scan** are counted from the start of the scan.
- **Changes on other nodes** are counted when they reach the stored statistics later than two flush
  intervals (`stats_flush_interval_ms`) after the start. What arrives earlier can be older than the
  snapshot, and the scan counted it already. A scan that ends before that point leaves the changes of the
  other nodes out.

The result is stored with the time of the scan's snapshot. Of two analyses of one table, the one with the
later snapshot stays. A scan whose table was truncated or refreshed while it ran is not published.

Min/max is replaced with the freshly scanned truth (so it corrects delete-drift); histograms and NDV
are rebuilt wholesale.

If the scan is cancelled or the publish fails, **no statistics are persisted** and the staleness
counter is not reset. A shutdown, a leadership loss, a table that opts out or
`auto_analyze_enabled = false` cancels the scan. The table is left marked stale and is retried later, from
its first row. The operation is idempotent and safe to re-run.

A page that the store cannot serve for now does not cancel the scan. This happens during a leader election,
or while the write of a row waits for its outcome. The scan waits (250 ms, then longer, up to 5 s) and reads
on after the last row it has, in the same snapshot. After 8 retries in a row with no new row it fails, and a
later sweep starts it again.

## Turning it off for one table

A specific table can be exempted from **automatic** collection while the other tables of the database
are analyzed as usual. This is useful for a high-churn append-only log, where periodic re-analysis is
wasted work.

```sql
ALTER TABLE application_logs SET (sql_stats_automatic_collection_enabled = false);  -- opt out
ALTER TABLE application_logs SET (sql_stats_automatic_collection_enabled = true);   -- opt back in
```

The setting gates **only the background scheduler**. A manual `ANALYZE TABLE application_logs` works
as usual. It defaults to enabled (an unset table is analyzed normally). It is stored with the table's
schema, does not affect row encoding, and survives restarts. In a cluster it can be issued on any node: a node that
does not lead the database's schema log sends the change to the node that does.

## Scheduling and cluster behavior

A background loop, owned by the engine and modeled on the orphan-reclaimer, sweeps on an interval
(`auto_analyze_check_interval_ms`, default `60,000`). Four rules govern each sweep.

1. **One node per cluster sweeps.** Only the node that leads the database-registry partition performs
   the sweep. N nodes therefore don't each analyze the same table, and a failover hands the work to
   the new leader.
2. **Discovers candidates from authoritative metadata.** The owner enumerates all databases in the
   registry and each table's per-object meta key, and reads each table's persisted staleness. It adds
   the changes that it ran itself and has not flushed yet. It does not use its local open-object list.
   This means that a table created and mutated on one node is found and analyzed by the owner, even if
   the owner has not opened it.
3. **Slows down under load.** Above `auto_analyze_load_pause_threshold` foreground requests in progress,
   each scan reads slower (see [Throttled scan](#2-throttled-scan)). Load does not skip a sweep and does
   not cancel a scan: a node that is always busy would then never refresh its statistics. Because the
   reads are lock-free, this addresses only raw CPU/IO contention — there is no lock-based priority
   inversion to solve.
4. **Bounds concurrency and spreads work.** At most `auto_analyze_max_concurrent` (default `1`) tables
   are analyzed at once. The candidate order is shuffled so that a burst of simultaneously-stale tables
   is spread across sweeps, and no tail of tables is starved.

### Exactly-once publication (the fence)

Each stage re-checks leadership, from discovery to the scan, but the definitive guarantee is a
**per-table publish fence**: immediately before writing the new generation, the analyzer acquires a
cluster-visible exclusive lock on `{dbId}/meta/analyze:{tableId}` and re-confirms ownership *under the
lock*. Two nodes can't both hold the lock. A former leader that lost its lease mid-scan fails the
under-lock ownership check and aborts. This means that exactly one node ever publishes, even across a
failover.
The scan itself remains lock-free; only the brief publish is fenced.

A per-node in-flight claim additionally prevents the timer loop and any forced run from overlapping on
the same table on one node.

## Statistics in a cluster

The statistics of a table are stored one time for the cluster, and each node plans with a copy in memory.
Each node counts the rows that it inserts, updates and deletes itself. A copy meets the stored statistics
in two ways:

- **At a flush.** About every `stats_flush_interval_ms` (default 5 s), a node that changed a table adds its
  changes to the stored counts, under a lock. It reads the stored counts for this, so its copy then has
  the changes of the other nodes too.
- **At a refresh.** A statement that uses a copy older than `stats_refresh_interval_ms` (default 30 s) starts
  one read of the stored statistics in the background. The statement is planned with the copy as it is,
  and does not wait. A table that nobody queries is not read. For one such interval after the node saw
  the stored statistics change, the limit is one flush interval, and at least one second. During and shortly after a
  load, a node therefore learns the changes and the `ANALYZE` of the others within about 5 s.

A load that goes through several nodes therefore ends with the full row count on each of them. Without a
refresh, the node that flushes first would keep its own share of the rows.

Histograms, distinct counts and NULL shares come from one `ANALYZE`. A node takes them over together when
the stored ones have a later snapshot than its own. The minimum and maximum of a column are the widest
bounds that any node saw since the last `ANALYZE`.

A node drops the cached plans of a table in three cases:

- The statistics of the table load for the first time on the node.
- A new `ANALYZE` arrives, from the node itself or from another one.
- The changes of other nodes grew or shrank the table to twice or half the rows since the last time.

Smaller changes and the changes of the node itself keep the cached plans.

## Monitoring

The node that sweeps writes one `Information` line when a scan ends, and one when load first brings a scan below
half of its full rate:

```
Auto-analyze of table orders in database shop slowed to 20000 rows/s: 80 foreground requests in progress
Auto-analyzed table orders in database shop: 1000000 rows in 31.4 s, 22.8 s of it slowed by load, 0 read retries
Auto-analyze of table orders in database shop stopped after 412000 rows and 9.1 s (leadership_lost); nothing was published
```

A scan that fails writes a warning with the error and the number of rows it had read. When diagnostics are
enabled, the same facts are in five metrics. They have no table name, because it has no bound.

| Metric | Type | Tags | Meaning |
|---|---|---|---|
| `camus.auto_analyze.scans` | counter | `outcome` | Scans that ended |
| `camus.auto_analyze.rows` | counter | `outcome` | Rows that those scans read |
| `camus.auto_analyze.duration` | histogram, ms | `outcome` | Time from the start of a scan to its end |
| `camus.auto_analyze.slowed_time` | counter, ms | — | Time that scans ran below their full rate because of load |
| `camus.auto_analyze.read_retries` | counter | — | Times that a scan read again after a page the store could not serve for now |

`outcome` is one of `completed`, `leadership_lost`, `opted_out`, `disabled`, `fence_held`, `shutdown` and
`failed`. A `completed` scan published its statistics, and the others did not, with one exception: a scan
that loses the publish lock just after it wrote them counts as `failed`. The rows of every outcome but
`completed` were read for nothing, so a high share of them shows a table whose scans do not finish.

## Configuration

All knobs live in `CamusDBOptions` (see [`docs/configuration.md`](./configuration.md) for how config is
loaded). The feature is on by default; the tuning defaults around it are deliberately conservative.

| Setting | Default | Meaning |
|---|---|---|
| `auto_analyze_enabled` | `true` | Master switch. Off ⇒ the loop does not start; statistics refresh only on manual `ANALYZE`. |
| `auto_analyze_check_interval_ms` | `60000` | Sweep interval. `<= 0` also disables the loop. |
| `auto_analyze_fraction_stale_rows` | `0.20` | Proportional staleness trigger. |
| `auto_analyze_min_stale_rows` | `500` | Absolute mutation floor before a table is ever stale. |
| `auto_analyze_max_concurrent` | `1` | Max background analyses running at once on a node. |
| `auto_analyze_max_rows_per_second` | `50000` | Scan-rate throttle (CPU/IO cap). `<= 0` disables throttling. |
| `auto_analyze_histogram_sample_rows` | `10000` | Reservoir size per column — the memory bound. |
| `auto_analyze_hll_precision` | `11` | HyperLogLog index bits (register count `2^p`); ~2 KB/column, ~2.3% error. |
| `auto_analyze_load_pause_threshold` | `32` | Foreground requests in progress above which a scan slows down. `<= 0` disables the slowdown. |
| `auto_analyze_ownership_check_rows` | `1000` | Rows between mid-scan ownership/load re-checks. |

## Resource-safety summary

- **Memory** is bounded by the reservoir sample plus the HLL sketches — independent of table size.
- **CPU/disk** are bounded by the rows/second throttle and single-analysis concurrency, on one node.
- **Foreground work** is never blocked or aborted (lock-free snapshot reads), and the scan slows down
  while the node is busy.
- **Failure** leaves statistics internally consistent and the table marked stale for retry. This
  applies to a crash or a failover, and to a cancel or a failed publish. No generation is partially
  applied or applied twice.

## Relationship to manual `ANALYZE TABLE`

Manual `ANALYZE TABLE` reads the whole table without a rate limit. Row counts, index entry counts and
minimum and maximum values are always exact. Histograms and distinct counts are exact while a column has at
most `stats_analyze_sample_rows` values. Past that, a histogram comes from a uniform sample of that size. A
distinct count stays exact up to that many distinct values, and is then an estimate with a standard error
of 0.8 %. The `status` column of the result says when a histogram came from a sample.

The statement refuses to run in a transaction that has uncommitted writes (`CADB0522`), because it reads
committed data only. Like the background path, it publishes atomically and resets the staleness counter.
You can always run it by hand, and it takes precedence in the moment. Automatic ANALYZE refreshes
the statistics between manual analyses.

## Known limitations

- **Row and mutation counts are approximate.** Each node adds its own changes to the stored counts, and no
  flush replaces the changes of another node. Three cases still move the counts away from the exact values.
  A node that stops without a clean shutdown loses the changes it had not flushed. A flush whose commit
  answer is lost can add its changes a second time. An `ANALYZE` that runs while other nodes write splits
  their unflushed changes at the time of its snapshot by an estimate. The next `ANALYZE` corrects the
  counts.
- **Another node uses new statistics after a delay.** On the node that ran the `ANALYZE`, the next statement
  is planned with the new statistics. Another node takes them over at its next flush of the table, or at the
  next refresh, at most one `stats_refresh_interval_ms` later while statements use the table (see
  [Statistics in a cluster](#statistics-in-a-cluster)). Until then it plans with the older ones, and its cached
  plans agree with the plans it would build fresh. A statement that is already running continues to use its plan.
  With `stats_refresh_interval_ms: 0`, a node that does not write the table keeps its copy until it restarts,
  or until it opens the database again.
