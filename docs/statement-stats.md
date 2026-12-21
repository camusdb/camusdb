# Statement statistics — `SHOW STATEMENT STATS`

CamusDB can record running totals for each statement shape that a node executes. The totals are
returned as a SQL result set.

```sql
SHOW STATEMENT STATS;
SHOW STATEMENT STATS LIKE '%FROM orders%';
```

It is the CamusDB form of PostgreSQL's `pg_stat_statements` and CockroachDB's statement statistics.
The feature is **off by default** and **bounded in memory**. See [Limits](#limits) before you build
anything on it.

## What it is for

The [slow query log](slow-query-log.md) shows single statements that crossed a threshold. It cannot
show a statement that is fast each time but is executed a million times an hour. It also cannot show
that a statement became slower than it was yesterday. Statement statistics show both. Each
item in this list names the column that shows it.

- which statements use the most time in total (`total_ms`);
- which statements read far more rows than they return (`rows_read` against `rows_returned`);
- which statements do full table scans (`full_scans`) or spill to disk (`spills`);
- which statements fail, and which fail with a code the client must retry (`errors`, `retries`);
- which statements changed their plan (`plan_changes`);
- which statements have two regimes, fast most of the time and slow some of the time (`cv`).

## What is recorded

`SELECT`, `INSERT`, `UPDATE` and `DELETE`, including the `RETURNING` forms and `INSERT … SELECT`.
Schema changes, transaction control and the `SHOW` family are not recorded. This means that reading
the statistics doesn't change them.

A statement is recorded when it ends. A statement ends when its cursor is drained or when it
fails, and also when the client stops reading. This is the same point at which the slow query log records a statement, and the two
features share one set of execution counters.

### Shapes

Executions are grouped by **shape**, a fingerprint of the statement with its literals removed. The
fingerprint follows these rules.

- Each literal (number, string, boolean, `NULL`, bytes, object id) and each placeholder becomes `?`.
  `WHERE id = 1`, `WHERE id = 2` and `WHERE id = @id` are one shape.
- A list made only of constants becomes one `?*`. An `IN (…)` list of 3 values and one of 300 values
  are one shape. A multi-row `VALUES` list of constants is one shape at any length. This means that batch
  inserts of different sizes share a row.
- Identifiers are kept, and are compared case-insensitively, like the engine compares them.

The shape id is a 16-character hex digest. For the same build, it is the same on all nodes and after a
restart. The key of a row is the database plus the shape id.

The shape comes from the parse tree and doesn't need a plan. A recorded statement has a parse tree
in any configuration, including when the plan cache is off. The fingerprint is computed once per
distinct statement text and cached with the parse tree. For an application that sends parameterized
statements, the fingerprint is computed once.

## Turning it on

```yml
statement_stats_enabled: true
statement_stats_max_shapes: 2000
```

| Setting | Default | What it does |
|---|---|---|
| `statement_stats_enabled` | `false` | Master switch. Runtime-mutable: `SET CLUSTER SETTING statement_stats_enabled = true` affects the next statement. Turning it off stops recording, and the totals are kept. |
| `statement_stats_max_shapes` | `2000` | Shapes held at most. Runtime-mutable: a higher value admits new shapes from the next statement, and a lower value evicts the excess at once. See [Eviction](#eviction). |

The sample text of each shape is cut to `slow_query_log_max_sql_length`. This means that one setting
bounds the statement text that both features store. Both settings are node-scoped.

## Result columns

Each additive column is a **running total** since `first_seen_at`. To measure a window, read the
statement twice and subtract. See [Reading the window correctly](#reading-the-window-correctly).

| Column | Type | Meaning |
|---|---|---|
| `node` | `STRING` | The node that answered. |
| `database` | `STRING` | The database of the statement. |
| `shape_id` | `STRING` | The shape fingerprint, 16 hex characters. |
| `kind` | `STRING` | `select`, `insert`, `update` or `delete`. |
| `sample_sql` | `STRING` | The text of the first statement seen for the shape, with any password literal replaced by `'***'`, then cut to `slow_query_log_max_sql_length`. |
| `calls` | `INT64` | Executions that ended. |
| `errors` | `INT64` | Executions that failed. |
| `total_ms` | `FLOAT64` | Sum of the durations. |
| `sum_sq_ms` | `FLOAT64` | Sum of the squared durations. With `total_ms` and `calls`, it gives the variance of any window: `(Δsum_sq / Δcalls) − (Δtotal / Δcalls)²`. |
| `min_ms`, `max_ms` | `FLOAT64` | Shortest and longest duration since the shape was first seen. |
| `mean_ms`, `stddev_ms`, `cv` | `FLOAT64` | Mean, standard deviation and coefficient of variation (stddev ÷ mean), derived from the totals when `SHOW STATEMENT STATS` is executed. They describe the shape since it was first seen. |
| `rows_read` | `INT64` | Rows read from storage, with the slow query log's definition. |
| `rows_returned` | `INT64` | Rows returned, or rows affected for a write. |
| `full_scans` | `INT64` | Executions in which some part did a full scan of a relation. |
| `spills` | `INT64` | Executions in which a blocking operator wrote to a spill file. |
| `retries` | `INT64` | Failed executions whose error code means "replay from `BEGIN`": `CADB0502`, `CADB0504`, `CADB0505`. See [the retry contract](serializable-retry-contract.md). |
| `plan_changes` | `INT64` | Executions whose plan was different from the plan of the execution before. |
| `last_plan` | `STRING` | A hash of the last plan, or `NULL` for a shape that never built a plan (an `INSERT … VALUES`). |
| `first_seen_at`, `last_seen_at` | `STRING` | ISO-8601 UTC. `first_seen_at` is the start of the totals: a new value means that the shape was evicted and the totals started again. |

Rows come back sorted by `cv`, highest first. A statement whose duration has two regimes — a plan that
changes, a cache that is sometimes cold — has a high `cv`, and it is the statement to look at first.

### What `plan_changes` compares

The plan hash covers the decisions that change how data is read: the plan's node kinds, the table that
each scan reads, whether a scan reads the rows or an index, and which index. It does not include
bounds, literals or estimates. Two executions that differ only in their literals have the same hash.
A new index or a fresh `ANALYZE` that changes an access path gives a different hash.

The hash is taken when the plan is built. It doesn't depend on what the execution touched. An
execution whose outer side was empty doesn't probe its inner index. That is a property of the data,
and the plan is the same.

## Worked example

```sql
SHOW STATEMENT STATS LIKE '%orders%';
```

| kind | calls | total_ms | mean_ms | cv | rows_read | rows_returned | full_scans | plan_changes | sample_sql |
|---|---|---|---|---|---|---|---|---|---|
| select | 48210 | 96120.4 | 1.99 | 2.71 | 115704000 | 48210 | 48210 | 0 | SELECT * FROM orders WHERE customer_id = 17 |
| update | 1203 | 3110.9 | 2.58 | 0.41 | 1203 | 1203 | 0 | 0 | UPDATE orders SET status = 2 WHERE id = 9 |

Because the first shape is fast each time, the slow query log doesn't see it. However, it uses 96
seconds of the node's time and reads 2,400 rows for each row it returns. `customer_id` isn't
indexed, and the shape does a full table scan each time. Compare [`SHOW INDEX USAGE`](index-usage.md) for the other side of the
same question.

## Privileges

`SHOW STATEMENT STATS` requires a **superuser** or the [`MONITOR`](sql-authentication.md#4-granting-privileges) privilege, the same bar as
`SHOW SLOW QUERIES`. The sample text contains the literals of the user who first executed the shape.
A superuser reads it as written. An account with `MONITOR` reads it with each literal shown as `?` and
the comments removed, and the `LIKE` filter matches that masked text.

## Reading the window correctly

- **Totals are cumulative since the shape was first seen.** A shape appears with zero totals the first
  time it is executed. Subtract two readings for a rate.
- **Totals can start again.** A shape that was evicted and then runs again starts from zero, with a new
  `first_seen_at`. A restart of the node does the same to all shapes. When `first_seen_at` is different
  in the two readings, the second reading is the whole change. Do not subtract the first one.
- **A shape in use keeps its totals.** A shape with two or more calls is not evicted in the hour after
  its last call. A reader that polls more often than once an hour sees each window of such a shape.

## Eviction

The table holds at most `statement_stats_max_shapes` shapes. When it is full, a new shape takes the
place of an old one. This keeps the table useful after a job that runs many statements once, such as a
logical dump that reads each table of each database.

- **A shape with one call can be evicted at any time.**
- **A shape with more calls can be evicted when it has been idle for one hour.**
- **The shape with the lowest score is evicted first.** The score is the time of the last call plus one
  day for each doubling of the calls. A shape with 2 calls is kept like a shape with one call that ran
  one day later, and a shape with 1,000 calls like one that ran about ten days later. The one-call
  shapes of a dump therefore replace each other before they replace regular work.

One eviction removes 5 % of the capacity, so the number of shapes held moves between 95 % and 100 % of
the capacity on a node that sees new shapes.

When no shape can be evicted, the new shape is not admitted and its executions are not counted. The
workload then has more shapes in use than the table holds.

[`SHOW ENGINE STATS`](engine-stats.md) reports the state of the table, with the source `camusdb`.

| Metric | Meaning |
|---|---|
| `statement_stats.shapes` | Shapes held now. |
| `statement_stats.evicted` | Shapes evicted since the node started. A value that moves is normal on a node that runs one-off statements. |
| `statement_stats.dropped` | Executions that were not counted because no shape could be evicted. It adds one per execution: one refused shape that is executed 100 times adds 100. A value that moves is the signal to raise `statement_stats_max_shapes`. |

### Memory

One shape uses about 0.4 KB plus 2 bytes for each character of its sample text. Memory is used only for
the shapes held, not for the configured capacity. This table gives the memory of a full table.

| `statement_stats_max_shapes` | Samples of 200 characters | Samples of 4,096 characters, the default cut |
|---|---|---|
| 2,000 | 2 MB | 17 MB |
| 25,000 | 20 MB | 215 MB |
| 60,000 | 48 MB | 520 MB |

A lower `slow_query_log_max_sql_length` makes the samples shorter. It applies to the samples taken after
the change.

## Limits

1. **It does not survive a restart.** The totals live in memory. Keep readings outside the node if you
   need history.
2. **It is one node's view.** The result describes the node that answered the statement. Inspect a cluster one
   node at a time, and sum the rows if you need a cluster total.
3. **It is bounded.** At most `statement_stats_max_shapes` shapes; see [Eviction](#eviction).
4. **The sample is the first text seen.** A slower or later text does not replace it.

## Related

- [Operator dashboard](operator-dashboard.md#reading-the-top-statements-view) — the Top statements view, which ranks these totals by time.
- [Slow query log](slow-query-log.md) — single statements over a threshold, with their full text.
- [Index usage](index-usage.md) — `SHOW INDEX USAGE`, which indexes are read and which are not.
- [`EXPLAIN` and `EXPLAIN ANALYZE`](explain.md) — the plan of one statement.
- [`SHOW ENGINE STATS`](engine-stats.md) — node-level metrics, including `statement_stats.dropped`.
