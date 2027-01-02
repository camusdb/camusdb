# EXPLAIN Output Reference

> **Stability notice:** `EXPLAIN` output is diagnostic only and may change while the query
> planner is in alpha. Node names, column names, and detail formats documented here are
> considered **stable** within a minor version; any breaking change will be noted in the
> changelog. Do not build production logic that parses this output.

---

## Syntax

```sql
EXPLAIN SELECT ...
EXPLAIN (PHYSICAL) SELECT ...   -- identical to plain EXPLAIN
EXPLAIN (LOGICAL)  SELECT ...   -- same plan, stage column = "logical"
EXPLAIN (ANALYZE)  SELECT ...   -- executes the query and adds actual counters
EXPLAIN [( ... )]  SELECT ... FOR UPDATE [NOWAIT | SKIP LOCKED]   -- a locking read, see below
```

When `ANALYZE` is not given, `EXPLAIN` builds the physical plan but does **not** open any table
cursor or read any row data. `EXPLAIN (ANALYZE)` executes the full query and drains the result. It
shows the actual runtime counters next to the estimated columns.

An unrecognized option word (e.g. `EXPLAIN (VERBOSE) ...`) returns an error. The option is not
silently ignored.

Each form reads data the same way as the query. In a Read Committed transaction, it reads at one
statement timestamp, as the `SELECT` does.

> **Locking reads.** Each form allows a [`FOR UPDATE` clause](./select-for-update.md#explain), as
> in PostgreSQL. The plan then has a `lock_rows` row below the `limit` and above the `sort`.
> - Plain `EXPLAIN` takes no lock. It needs `SELECT` and `UPDATE` on the table, as the statement
>   does, but it also works in a read-only or optimistic transaction.
> - `EXPLAIN (ANALYZE)` executes the statement and takes real row locks. These locks are held until
>   the transaction ends. All checks of the statement apply, and `NOWAIT` fails it as it fails the
>   statement. In autocommit, it is executed in a writable transaction.

> **Subquery note:** a statement runs an uncorrelated subquery one time before it plans the outer
> query, and it plans with the result.
> - Plain `EXPLAIN` does not run an `IN` or `NOT IN` subquery. It plans that subquery, and uses its
>   estimated row count in the outer plan. See
>   [IN subquery in a plain EXPLAIN](#in-subquery-in-a-plain-explain).
> - Plain `EXPLAIN` does run an uncorrelated scalar subquery, an uncorrelated `EXISTS`, and the
>   subquery of a comparison with `ANY` or `ALL`. These read storage. The outer query is not executed.
> - `EXPLAIN (ANALYZE)` runs each of them, as the statement does.

> **FROM-less limitation:** a [FROM-less `SELECT`](./fromless-select.md) does not build a plan
> tree. `EXPLAIN` renders a fixed, uncosted `constant-source` → `project` (→ `limit`) shape. As for
> any plan, the rows come parent first (`limit`, `project`, `constant-source`), each with its
> `depth`. `EXPLAIN (ANALYZE)` returns an error (there is no table access to measure — leave out
> `ANALYZE`). Unlike a real query, `EXPLAIN` of a FROM-less `SELECT` does **not**
> pre-materialize its projection subqueries; they appear only as their output column names.
> A FROM-less `SELECT` with a `WHERE` is executed as a query over one row. It has a real plan,
> which is a `function-scan` of `*single_row*`, and `EXPLAIN (ANALYZE)` works on it.

---

## Result-row schema

### Plain EXPLAIN

| Column           | Type      | Description |
|------------------|-----------|-------------|
| `stage`          | `STRING`  | `"physical"` for `EXPLAIN` / `EXPLAIN (PHYSICAL)`, `"logical"` for `EXPLAIN (LOGICAL)` |
| `node`           | `STRING`  | Canonical node name (see table below) |
| `detail`         | `STRING`  | Node-specific key facts (see table below) |
| `estimated_rows` | `INT64`   | Cost-model estimate of the node's output cardinality. `NULL` when the plan was not costed. |
| `estimated_cost` | `FLOAT64` | Cost-model weighted cost for the node (unitless; lower is cheaper). `NULL` when not costed. |
| `depth`          | `INT64`   | The level of the node in the plan tree. The root is `0`, and each child is one level deeper than its parent. `NULL` on the [trailing informational rows](#trailing-informational-rows) and on the span rows. |

`estimated_rows` / `estimated_cost` come from the cost model. When table statistics are
available, the estimates use them: row counts, per-column min/max, and (after `ANALYZE`)
equi-depth histograms and distinct-value counts. Otherwise, fixed defaults are used. This means
that the exact numbers depend on what statistics have been collected and will differ between
deployments. When an estimate looks
wrong, [`SHOW STATISTICS FOR <table>`](show-statistics.md) shows the inputs that produced it and
whether they were collected at all. `estimated_cost` also
includes a network term (`NetworkFactor`) for range-sharded deployments; it is 0 on a single node.
Hash, merge and nested-loop join estimates use the distinct-value counts and unique keys of the
join-key tables, and count the rows of each side that pass its filter (`build-filter=`,
`probe-filter=`, `right-filter=` and the filter of the left scan); an index-nested-loop join
estimates one row for each outer row. For a join over a
join, the alias qualifier of the left key names its table, and the key's distinct count in that table
is used. A key that is unique in its table is not taken as unique there. An earlier join can
repeat it. These estimates come from the plan annotation. The join-order search uses separate
estimates, and the two can differ. `(LOGICAL)` and `(PHYSICAL)` currently
render the same physical tree, differing only in the `stage` label. For more information about
the cost model, see
[`docs/query-planner.md` → Part V](./query-planner.md#part-v--the-cost-based-optimizer).

### EXPLAIN ANALYZE

`EXPLAIN ANALYZE` returns the same columns as `EXPLAIN` and adds six more.

| Column            | Type       | Description |
|-------------------|------------|-------------|
| `actual_rows`     | `INT64`    | Rows emitted (yielded) by this operator to its parent. |
| `rows_read`       | `INT64`    | Rows fetched and decoded from storage before filtering (scan operators). `0` for pipeline operators (they read from a cursor and do not read storage). |
| `actual_time_ms`  | `FLOAT64`  | Inclusive wall-clock milliseconds of the operator, its inputs included. On the root row, it is the total time of the plan. See [Operator times](#operator-times). |
| `kv_lookups`      | `INT64`    | KV point-lookups issued (unique-index lookups). |
| `kv_scan_entries` | `INT64`    | KV scan entries visited (table or range-index scans). |
| `estimate_trace`  | `STRING`   | How the node's row estimate was made, as one JSON object: the formula, the rule that dominates it, the input rows and one entry for each factor with the rule, the value and the statistics it read (`ndv`, `rows`, `alternative`, `textbook`, `keyed`). A join the join-order search estimated lists the leaves, the groups and the column classes of its table subset. `NULL` when the node is not estimated. The plan-quality harness records it for each node and groups the estimate errors by rule; see `docs/plan-quality-harness.md`. |

`actual_rows` ≤ `rows_read` for scan nodes: `rows_read` counts rows decoded from storage
before predicate evaluation; `actual_rows` counts rows that passed all filters and were
yielded upstream.

#### Operator times

`EXPLAIN (ANALYZE)` puts a timer on the row cursor of each operator. Other queries are not timed.

- Each timing starts at a request for a row and ends when the row, or the end of the rows, arrives.
  A request executes the inputs of the operator. This means that the time includes their time.
- The time between two requests is the work of the parent on the row it got. That time belongs to
  the parent and is left out.
- A parent asks for the rows of its inputs during its requests. As a result, no row shows more time
  than the row it hangs under.
- The root row shows the total time to read the plan. A `filter` row is evaluated in the scan below
  it and shows the time of that scan.
- A `derived-table-scan` row whose query is shown under it, and the root row of that query, show the
  time of the requests to that query.
- When an operator is executed more than one time (a hash join fallback reads its build input
  again), its time is the sum of all executions.

The timers cost two reads of the monotonic clock for each row at each operator. In a Release build
on an Apple laptop, that is about 18 ns for each row at each operator, plus about 11 ns for the row
counter that ANALYZE always kept. A render query with 64,000 result rows moves 715,764 rows through
its operators. For that query the timers add about 13 ms to a run of about 2.4 s, which is less than
1 %. The worst case is a query whose operators do almost no work for each row. A `count(*)` over a
filtered derived table of 1,000,000 generated rows ran about 4 % slower under `EXPLAIN (ANALYZE)`
with the timers. The figure compares the best time of 7 tries with the timers on and off.

#### Join plans

A join plan is a chain. Each join node has one plan input, which is its left side. The join node
names its right side (a table or a derived table), and the right side does not get a separate row.
This changes what the `EXPLAIN (ANALYZE)` counters of a join row count.

- `actual_rows` is the number of rows the join produced.
- `rows_read`, `kv_lookups` and `kv_scan_entries` count the reads of the **right side**. What they
  count depends on the join type.
  - `nested-loop-join` reads a base-table right side from storage once and compares each left row
    with those rows. The rows are kept in memory, or in a spill file when spilling is on. This
    means that `rows_read` is the right rows one time. When the left side is empty, the join does
    not read the right side. It reads the right side again for each left row (`rows_read` is left
    rows × right rows, and the detail shows `ran=nested-loop-rescan`) in two cases: the right-side
    filter calls a volatile function, or spilling is off and the right side has more rows than
    `HashJoinMaxBuildRows` or more estimated bytes than `HashJoinMaxBuildBytes`.
  - A `nested-loop-join` with `lateral` executes its `LATERAL` derived table for each left row. With
    `lateral=expressions(<columns>)` it evaluates the expressions of the derived table, or of each row
    of its `VALUES` list, on each left row and does not run the derived table. However, a scalar
    subquery in those expressions is executed for each distinct value it reads. The detail shows how
    many times the body was executed and how long it took (`lateral-runs=`, `lateral-ms=`, see
    below). See [LATERAL](joins.md#lateral).
  - A `nested-loop-join` with `range-seek=<index>(<bounds>)` does not store right rows in memory.
    For each left row, it reads only the index range that the left row's bounds give.
    `kv_scan_entries` counts the index entries of all those ranges, and `rows_read` counts the
    right rows fetched. See
    [Range seek](joins.md#range-seek). When the bounds close a range on one right column, the estimate
    is left × right × 0.005 for each such range (rule `join-range`), as in PostgreSQL, in place of the
    0.1 join fallback.
  - `index-nested-loop-join` probes a page of outer rows at a time (`IndexScanFetchBatchSize`
    rows): the distinct keys of the page cost one index read and one row read in total, and the
    detail shows the number of pages as `probe-batches=`. When a probe binds every key column of a
    unique index, it adds one `kv_lookups` for each distinct non-NULL key. Any other probe adds one
    `kv_scan_entries` for each index entry it visits. The probe is bounded at the key, and no entry
    past it is visited. A key with more entries than one probe page is read separately, page by
    page. `rows_read` counts the right rows it fetched, before the right-side filter. A key that an
    earlier outer row probed, or that another outer row of the same page probes, is answered from
    the join's memo and does not add to these counters (`probe-memo-hits=`).
  - `index-semi-join` and the anti joins by index also probe a page of outer rows at a time. The first
    page holds 8 outer rows, and each later one twice as many, up to `IndexScanFetchBatchSize`. Each
    distinct key of a page adds one `kv_lookups`, and a probe that scans adds one `kv_scan_entries` for
    each entry it reads. `rows_read` counts the inner rows read; a probe stops at the first match, and
    can read as many rows again ahead of it.
  - `hash-join` reads its right side one time, as the build or as the probe.
  - A `hash-join` or `nested-loop-join` whose right table has a pushed filter on an indexed column
    reads that table through the index; the detail shows `right-index=<name>` (or
    `right-in-list=<name>`), and `rows_read` counts only the rows the index returned.
  - `merge-join` adds the reads of its ordered right input (an index walk or a sorted scan).
    That input is a node, but the plan walk does not render it.
- A leaf row (`table-scan`, `index-range-scan`, `index-in-list`) counts the reads it makes, as on a
  single-table plan. A `derived-table-scan` row counts the rows of its materialized result, and its
  `rows_read` is `0`: the rows of its query under it count the reads (see
  [Derived tables and CTEs](#derived-tables-and-ctes)). A derived table on the right side does not
  add to the join's `rows_read`. A `function-scan` row does not read storage: its
  `rows_read`, `kv_lookups` and `kv_scan_entries` are `0`, and `actual_rows` counts the rows it
  generated.
- `actual_time_ms` is on each row, as on a single-table plan (see [Operator times](#operator-times)).
  A `derived-table-scan` row whose query is shown under it has the time of that query, as the root of
  that query has.

In a join query, the work after the last join is not a plan node. This work is the filter applied
after the joins, grouping, ordering, `LIMIT` and projection. The root row is therefore the last
join, and the final result does not get a row. Because the cursor is lazy, a `LIMIT` shows as a
join that produced fewer rows.

The detail of a join row can also show values that are known only after execution.

| Suffix | Meaning |
|--------|---------|
| `ran=grace-hash` | The hash build was larger than the spill threshold, and the join was executed as a Grace hash join. |
| `ran=nested-loop-fallback` | The hash build was larger than `HashJoinMaxBuildRows` rows or `HashJoinMaxBuildBytes` estimated bytes with spilling off. The join was executed as a nested-loop join. [`SHOW ENGINE STATS`](engine-stats.md#join-fallbacks) counts these fallbacks, and each one writes a rate-limited warning to the server log. |
| `ran=nested-loop-rescan` | The nested-loop join read its right side again for each left row (see above). |
| `ran=broadcast` | The build was small enough to ship. The join probed the other side span by span. One `broadcast-span` row follows for each span. |
| `probe-memo-hits=<n>` | The index nested-loop join answered `n` probes from its memo of earlier probes: outer rows whose key an earlier outer row had already probed, or whose key another outer row of the same probe page probes. For a semi or anti join by index, `n` outer rows had the key of another outer row of the same page. A hit does not read anything. This means that `kv_lookups`, `kv_scan_entries` and `rows_read` count the distinct keys only. The marker is left out when `n` is 0. |
| `probe-batches=<n>` | The index nested-loop join, or the semi or anti join by index, probed its index in `n` pages of outer rows. Each page costs one batched index read and one batched row read for its distinct keys; a semi or anti join reads the rows in several smaller batches, until each key has a match. An unbatched probe costs one or two reads per outer row. A page whose keys the memo all answered issues no call and is not counted; a non-unique key wider than one probe page is read separately and is not part of the page's batch. The marker is left out when `n` is 0. |
| `join-order-est-rows=<n>` | The join-order search's estimate of the rows of this join. It is shown if the search costed the order (statistics loaded, cost-based join order on), and left out otherwise. |
| `lateral-runs=<n>` | The left rows for which the `nested-loop-join` executed its `LATERAL` body. A body of expressions (`lateral=expressions(…)`) is evaluated for each left row. It appears on each join with a `LATERAL` right side, also when `n` is 0. |
| `lateral-kept-reads=<n>` | The left rows that reused the kept rows of an earlier run of the `LATERAL` body with the same left values. This means that `lateral-runs` plus `lateral-kept-reads` is the left rows. The marker is left out when `n` is 0. |
| `lateral-ms=<ms>` | The time of all executions of the `LATERAL` body and of all reads of kept rows, the right-side filter included. It is part of the join's `actual_time_ms`. The rest of the join's time is its left input and the join's work on each pair: the pairing of the rows and the `ON` predicate. The plan-quality fingerprint leaves this value out. The value changes on each run. |

`estimated_rows` comes from the plan annotation, and the join-order search chose the order with
a separate estimate (`join-order-est-rows`). The two models can disagree. With both next to
`actual_rows`, you can see which one was closer.

A node can run more than one time in one statement. A hash join fallback reads its build input
again, for example. The counters add up over each run, which is the work the statement did.

The `plan-info` row of `EXPLAIN (ANALYZE)` also shows how long planning took and, on a join plan,
how the join order was chosen. `EXPLAIN` shows these values only with `ANALYZE`.

| Suffix | Meaning |
|--------|---------|
| `planning-ms=<ms>` | The time of the bind and plan stages. It includes the subqueries that the bind stage executes to fold into literals. The part of an `IN` subquery is the `subquery-ms=` of the node that tests its values (see [IN subquery under ANALYZE](#in-subquery-under-analyze)). |
| `join-order=cost-based` | The cost-based search chose the join order. |
| `join-order=greedy` | The cost-based search passed its step budget, and the greedy order of the enumerator was built and costed instead. The greedy order starts with the smallest table and, at each step, adds the connected table with the smallest estimated result. |
| `join-order=heuristic` | The cost-based search did not choose the order. The cause is one of these: the search is off, the statistics are not loaded, the join has more than 30 tables, or no order avoids a cross product. |
| `join-steps-costed=<n>` | The number of join steps that the cost-based search costed. It is 0 when the search did not run. For the same query and the same statistics, the count is the same on each run. This means that you can compare it between versions, which you cannot do with a time. |

`ExplainExecutor` builds its planners without the plan cache. `EXPLAIN` plans the query again, also
when `plan_cache_enabled` is on, and it does not show a cached join order.

A `broadcast-span` row has the same columns as a `gather-span` row (see the distributed section
below). The node that owns the probe input counts each probe row that this node decoded, from a
local span or shipped from a peer: the left leaf for a right build, or the join row for a left
build. The rows that a peer scanned and did not ship are only in its `broadcast-span` row.

---

### Derived tables and CTEs

A derived table in `FROM`, an inlined CTE and a view body each execute a separate query. `EXPLAIN`
and `EXPLAIN (ANALYZE)` show the operators of that query one level deeper, under the
`derived-table-scan(alias=…)` row. A derived table nested in that query is shown the same way. A
chain of CTEs therefore shows each level, as in this plan.

```text
hash-join(on=g.id=grp, build=g)
  derived-table-scan(alias=c)                 -- actual_rows=3, actual_time_ms=14.6
    derived-table-scan(alias=b)
      hash-join(on=g.id=grp, build=g)
        derived-table-scan(alias=a)           -- actual_rows=9, actual_time_ms=5.9
          project
            filter(v > 30)
              table-scan(table=items)         -- rows_read=12
```

- A derived table on the right side of a join is not in the join's input chain. For this reason,
  `EXPLAIN` adds a `derived-table-scan` row for it right under the join row, with its query under it.
- With `ANALYZE`, the query of a derived table is executed from the plan shown. Its rows show the
  counters of that execution. The `derived-table-scan` row and the root row of its query have the
  time of that execution.
- A CTE that the statement computes once shows its query once, under the first reader in the plan.
  The other readers read the kept rows; their rows show `actual_rows` and the time of those reads.
- The `estimated_rows` of a `derived-table-scan` row is the estimate of the root row of its query
  (rule `derived-plan`). In a chain of CTEs, the estimates are carried up from the bottom. A set
  operation, a work table and the reader of a recursive CTE have no single plan and count as 10,000
  rows (rule `derived-default`). A function in `FROM` with constant arguments has its exact count
  (`function-rows`).
- A `nested-loop-join` with `lateral=expressions(…)` is estimated at the rows of the body for each left
  row: one for a `SELECT`, one for each row of a `VALUES` list (rule `lateral-rows`). Its right filter and
  its `ON` condition read computed columns, and computed columns do not have statistics. Each
  comparison is therefore given a fixed selectivity: a third for a range, 0.1 for an equality, 0.9 for
  `<>`, combined through `AND`, `OR` and `NOT` (factor `predicate-default`).
- A `LATERAL` derived table executes its query for each left row and is shown as one row, with
  `lateral` in the join detail. The join detail shows the execution count and time (`lateral-runs=`,
  `lateral-kept-reads=`, `lateral-ms=`). A set operation shows its operands (`operand(left)`,
  `operand(right)`), and a function in `FROM` shows `function-scan`. A derived table in a
  set-operation operand or in a subquery is shown as one row.

### The lock step under EXPLAIN ANALYZE

The `lock_rows` row of a locking read adds three counters to its detail. They are printed also
when they are zero. PostgreSQL does not have them: it shows only the rows in and out of the step.

| Counter | Meaning |
|---------|---------|
| `locked=<n>` | Row locks the step got. This includes the rows that `recheck-dropped` counts. Their locks are held until the transaction ends. |
| `skipped-held=<n>` | Rows that `SKIP LOCKED` left out because another transaction held them. Always 0 for the other wait policies, which fail the statement on a held row. |
| `recheck-dropped=<n>` | Rows the step locked and then did not return: a concurrent commit deleted the row, or changed it so that it no longer matches the `WHERE` clause, after the scan chose it. |

`actual_rows` of the step is `locked − recheck-dropped`. In the following example, rows 2 and 3 are
locked by another transaction.

```text
EXPLAIN (ANALYZE) SELECT id FROM jobs ORDER BY id LIMIT 3 FOR UPDATE SKIP LOCKED

node       detail                                                                 actual_rows
limit      3                                                                      3
lock_rows  for update, skip locked, locked=3, skipped-held=2, recheck-dropped=0   3
...
```

The step sent rows 1, 2 and 3 (it locked row 1 and skipped rows 2 and 3), and then rows 4 and 5.

## Canonical node names

One row is emitted per physical plan node, in depth-first order (parent before children). The
`depth` column gives the level of each row. A node can have more than one child: a set operation has
its two `operand` rows, and a join can have a `derived-table-scan` row for its right input (see
[Derived tables and CTEs](#derived-tables-and-ctes)) before its left input. The row order alone does
not show where the subtree of the first child ends. A client that draws the tree must read `depth`.

| Node name                | When it appears | Key detail fields |
|--------------------------|-----------------|-------------------|
| `table-scan`             | Full table scan or forced-index scan | `table=<name>` (forced-index adds `, forced-index=<name>`, and `, index-only=true` when the index holds every column of the statement) |
| `index-lookup`           | Equality on a **unique** index | `index=<name>, key=<value>` |
| `index-range-scan`       | Range predicate (`<`, `>`, `BETWEEN`), or equality on a **non-unique** index | `index=<name>, from>=<val>, to<<val>`, in the key order of the index (see [Range on a descending index column](#range-on-a-descending-index-column)) |
| `index-in-list`          | `x IN (v1, v2, …)`, or `x = v1 OR x = v2 OR …`, where `x` is the first key column of an index, or the first key column after the columns that `=` conjuncts fix (`studio_id = ? AND id IN (…)`). An OR of full-key equalities that differ in one column is the same list. One index seek per distinct value, results unioned. When the seek key is the whole key of a unique index, each seek is a point lookup. Otherwise each seek reads all entries that start with the seek key | `index=<name>, values=<n>` (count of seek values), and `prefix=<k>` when the seek key starts with `k` key columns that equalities fix (see [IN list after an equality prefix](#in-list-after-an-equality-prefix)) |

An index with expression key parts ([expression-indexes.md](expression-indexes.md)) adds
`, expressions=[<expr>, …]` after `index=<name>` on `index-lookup`, `index-range-scan` and
`index-in-list`, for example ``index=users_lower_email, expressions=[lower(`email`)], key='a@x'``.

| Node name                | When it appears | Key detail fields |
|--------------------------|-----------------|-------------------|
| `filter`                 | Residual predicate not satisfied by the chosen index | `<expr>`, with the conjuncts in the order they are evaluated |
| `subquery-filter`        | The conjuncts of the `WHERE` that hold a correlated subquery, and the conjuncts that must run after them. It is a stage of its own above the scan, and usually above a semi or anti join. Only a query of one table shows it (see [Order of the filters](#order-of-the-filters)) | `<expr>`, with the conjuncts in the order they are evaluated |
| `aggregate`              | `GROUP BY` or aggregate functions | `group=[<exprs>], aggs=[<calls>]`, and `top_k=[<alias> DESC\|ASC, k: <n>]` for a top-k grouping (see [Aggregate with GROUP BY](#aggregate-with-group-by)) |
| `having-filter`          | `HAVING` clause applied after aggregation | `<expr>` |
| `sort`                   | `ORDER BY` not satisfied by scan ordering | `<col> ASC/DESC, ...` |
| `limit`                  | `LIMIT` / `OFFSET` | `<n>` or `<n> offset <m>` |
| `project`                | Column projection after other pipeline stages | _(no detail)_ |
| `distinct`               | `SELECT DISTINCT` | `streaming: true` (index-ordered, O(1) memory) or `hash` |
| `<method>-semi-join`     | `IN (subquery)` or `EXISTS (subquery)` run as a semi join; `<method>` is `hash` or `index` | `outer=<col>, inner=<table>.<col>` for each key, then `inner-filter=<expr>`, `residual=<expr>` and `index=<name>` when present |
| `<method>-anti-join`     | `NOT EXISTS (subquery)`, or `NOT IN (subquery)` when neither key column can be NULL | as for the semi join |
| `<method>-null-aware-anti-join` | `NOT IN (subquery)` with SQL three-valued semantics | as for the semi join |
| `nested-loop-join`       | Join where no index on the right side can be used | `on=<expr>, right=<alias>` |
| `index-nested-loop-join` | Join that probes an index of the right side by its first key columns | `on=<expr>, index=<name>, left=<col>, right=<col>`; with two or more bound key columns, `left=(<value>, …), right=(<col>, …)` in key order, where a value is a left column or a constant: `left=(1, ol.item), right=(w, i)` |
| `hash-join`              | Equi-join using an in-memory hash table; chosen over INLJ when the outer side is large relative to the inner | `on=<left>=<right>, build=<alias>` or `build=(<alias>, <alias>, …)` when the build is a join of two or more tables (a pushed-down filter on the right table is appended as `build-filter=` when the right table is the build, or `probe-filter=` when the left side is the build) |
| `merge-join`             | Equi-join using a streaming two-pointer merge; chosen when both sides have free index ordering on the join key | `on=<left>=<right>, right-order=forced-index=<name>\|sort` (right-filter appended when present) |
| `derived-table-scan`     | Subquery in the `FROM` clause | `alias=<alias>` |
| `window`                 | The window functions of a `SELECT`, one entry per distinct `(PARTITION BY, ORDER BY)`. Under `ANALYZE`, the detail adds `partitions=<n> rows=<n> spilled=<n>` ([window-functions.md](./window-functions.md#explain)) | `partition=[…] order=[…] functions=[…]` |
| `function-scan`          | A set-returning function in the `FROM` clause, such as `generate_series` (no table access). With constant arguments, `estimated_rows` is the exact row count | `<function>(<args>), alias=<alias>, column=<column>` |
| `constant-source`        | The single synthetic row of a **FROM-less** `SELECT` (no table access) | `1 row` |
| `union`                  | `UNION [ALL]` | `all`, or `distinct: hash` (`, spill` when spill is enabled) |
| `intersect`, `except`    | `INTERSECT [ALL]`, `EXCEPT [ALL]` | `hash` or `all, hash` (`, spill` when spill is enabled) |
| `operand`                | One operand of the set operation above it; the rows that follow are that operand's plan. Under `ANALYZE`, `actual_rows` is the rows the operand returned | `left` or `right` |
| `lock_rows`              | `SELECT … FOR UPDATE`: locks each candidate row, reads it again and checks the `WHERE` clause again. Under `ANALYZE`, the detail adds `locked=<n>, skipped-held=<n>, recheck-dropped=<n>` (see below) | `for update`, `for update, nowait` or `for update, skip locked` |

Several of these nodes follow rules that the tables do not show.

- A set operation renders each operand's plan under an `operand` row; see
  [`docs/set-operations.md`](./set-operations.md#explain). A FROM-less operand reads a one-row
  `function-scan(*single_row*(), …)`.
- A top-level `AND` conjunct that is an uncorrelated `IN`/`NOT IN`, or a correlated `EXISTS`/`NOT EXISTS`
  with an equality key, becomes a semi or anti join that reads the inner table once. `hash` reads the
  inner table into a hash table; `index` probes an index for each outer row. The index must start with
  the inner key column, and it can hold more key columns. The planner chooses by cost, and
  `@{FORCE_INDEX=<name>}` on the inner table forces `index`. Under `ANALYZE` the
  detail adds `ran=<method>`, the method the node used: `hash`, `grace-hash` (the hash table spilled),
  `nested-loop-fallback` or `index`. A conjunct under `OR`, `NOT` or `CASE`, and a subquery that does not
  qualify, keeps the general path, and no join node appears. An uncorrelated subquery is materialized. A
  correlated subquery is evaluated for each row that reaches the `subquery-filter`. See
  [query-planner.md §4e](./query-planner.md#4e-semi-and-anti-joins--semijoinnode).
- A `distinct` row shows `streaming: true` when the input arrives in index order covering
  all (NOT NULL) DISTINCT columns; otherwise `hash`. The planner reads a whole index for this order only
  when that costs less than a table scan (see
  [query-planner.md](./query-planner.md#optimization-passes)).
- `hash-join` `build=<alias>` names the side materialised into the in-memory hash table; the
  planner picks the smaller estimated side as the build side to minimise memory. For a left outer
  join, the build side is always the right table. This means that the preserved side is the probe.
- When the right table is the build, `build=` is the alias of that table. When the left side is the
  build, `build=` names the tables of the left input. One table prints as its alias, for a table
  scan and for an index scan. A join of two or more tables prints each alias in join order, in
  parentheses. In the following plan, the join of `brands` and `products` is the build, and the
  `reviews` rows with five stars probe it.

  ```text
  hash-join(on=p.id=product_id, build=(b, p), probe-filter=r.stars = 5)
    index-nested-loop-join(on=b.id = p.brand_id, index=products_brand_idx, left=b.id, right=brand_id)
      table-scan(table=brands)
  ```

  A left input that names no table prints `build=left`.
- A filter pushed down to the right table of a `hash-join` is named by the role of that table.
  It is `build-filter=` when the right table is the build, and `probe-filter=` when the left side
  is the build. In the following plan, `players` is the build and the filter applies to the
  `items` rows that probe it.

  ```text
  hash-join(on=p.id=owner_id, build=p, probe-filter=i.rarity = 'legendary', right-index=items_rarity_idx)
    table-scan(table=players)
  ```
- Each join node appends `kind=left-outer` for a `LEFT [OUTER] JOIN` (a `RIGHT JOIN` is executed as
  a left join with the operands swapped). An inner join renders no kind. The following plan is a
  left outer hash join.

  ```text
  hash-join(on=e.game_id=id, build=g, kind=left-outer)
    table-scan(table=environments)
  ```

  See [`docs/joins.md`](./joins.md) for the contract and the pushdown rule the plan reflects.
- `merge-join` streams both inputs when both arrive pre-ordered (ForcedIndex scan or an upstream
  sort). Only the current equal-key run is buffered. Memory use is O(run size), and it does not grow
  to O(n+m).
- **Where a join predicate appears.** For an inner-join tree, the planner places each predicate
  conjunct at the join where the last of its tables enters
  ([`query-planner.md` → Cost-based join-order enumeration](./query-planner.md#cost-based-join-order-enumeration)).
  Where the query text writes the conjunct does not decide its place. A conjunct can therefore
  appear on an earlier join than the `ON` it was written in. A cross-table `WHERE` conjunct such as
  `c.z = a.z` can move from the filter after the last join onto a join. `nested-loop-join` and
  `index-nested-loop-join` render the `on=` predicate of the join in full.
  `hash-join` and `merge-join` render only their key pairs: an equi-conjunct that moved into the join
  shows up as one more key (`on=b.y=y, a.z=z`), and a conjunct that is not a key is evaluated in the
  join but is not shown. A key computed from an expression shows the expression in parentheses
  (`on=(n.n * 0.5)=f`); see [Expression keys](joins.md#expression-keys). The filter applied after the
  last join is not a plan node and is not shown either. A `nested-loop-join(on=true, …)` is a cross
  product. The planner uses one only if the predicates need it (no conjunct connects the two sides).

> **The plan reflects the active planner config.** Which access path a table uses, and the order
> of join nodes, depend on whether the cost-based optimizer is enabled. By default
> `cost_based_access_path_enabled` and `cost_based_join_order_enabled` are on; with them off, `EXPLAIN`
> shows the heuristic plan. With statistics collected (run `ANALYZE <table>`) the cost-based passes
> can show a different (cheaper) index or join order than before statistics exist. The output is
> correct for whatever configuration produced it. See
> [`docs/query-planner.md` → Part V](./query-planner.md#part-v--the-cost-based-optimizer).

The examples below focus on the `stage` / `node` / `detail` columns (the stable part of the
output). Each row also carries `estimated_rows` / `estimated_cost` as described above; the
`EXPLAIN ANALYZE` examples show the full column set.

## Trailing informational rows

After the plan-node rows, `EXPLAIN` may append a few informational rows. They are not plan
operators — `estimated_rows` / `estimated_cost` are `NULL` — but they surface plan-level facts.

| Node name   | When it appears | Detail |
|-------------|-----------------|--------|
| `plan-info` | When the plan carries a shape id (plan-cache metadata) | `shape=<id>, schema-deps=[<table id>@<schema version>, ...]`; the ids are the internal table ids (`TableDescriptor.Id`) |
| `cache`     | When the query carries a `{cache=…}` (or `@{cache=…}`) result-cache hint | `family=<name>, eligible=<true\|false>[, reason=<why>], ttl=<n>ms\|default, strict=<true\|false>` |

The `cache` row shows **whether this result will be cached**, as a static plan property. It does
**not** probe the cache or reveal whether a live entry currently exists (that is inherently racy;
the authoritative run-time outcome is in the query response's `cacheStatus`). `eligible=true` means
the statement can be cached and the feature is on. With `eligible=false`, the `reason` says why
the hint will be ignored.

- `reason=non-deterministic` — the statement calls a volatile function, at any depth.
- `reason=as-of-system-time` — the statement reads the past.
- `reason=cache-disabled` — the result cache is off (`query_result_cache_enabled: false`).
- `reason=previous-edition` — the query reads the previous edition during a
  [schema edition](schema-editions.md) migration.
- `reason=in-transaction` — the transaction has a schema change that is not committed.

`ttl` and `strict` echo the hint's options (`ttl=default` when no `ttl=` was given). Eligibility
here is a property of the statement. At run time the cache applies only to autocommit reads: an
explicit transaction always reads live storage. The hint can stand on any relation of the statement, also in a subquery. The `cache` row is emitted only for a query that
carries a `{cache=…}` hint. See [`docs/query-result-cache.md`](./query-result-cache.md) for the full feature.

---

## Worked examples

### Full table scan

```sql
EXPLAIN SELECT * FROM robots;
```

```
stage     node        detail
physical  table-scan  table=robots
```

The planner chose a full table scan — no usable index for the (empty) `WHERE` clause.

---

### Equality on a non-unique index → index-range-scan

```sql
EXPLAIN SELECT * FROM robots WHERE year = 2023;
```

(Assumes a non-unique `year_idx` on column `year`.)

```
stage     node               detail
physical  index-range-scan   index=year_idx, from>=2023, to<2024
```

For a **non-unique** index, an equality predicate is rewritten as a range scan. For numeric/ordinal
types it is half-open (`>= value`, `< successor(value)`), as shown above. When there is no computable
successor — a **`String`/`Id`/`date`/`datetime`/`float32`/`bytes`** column, a value at its type's
maximum (`true`, the largest `int64`), or a descending column — it uses an **inclusive
`[value, value]`** range instead
(`from>=value, to<=value`); the scan engine appends a high sentinel internally to capture all
`encode(value)+rowId` index entries and then trims to exact-key matches. Either way the result is the same
set of rows — only the bound rendering differs. The `index-lookup` node only appears for **unique** index
equality (primary key or `UNIQUE` constraint), where at most one row can match.

---

### Primary-key equality → index-lookup

```sql
EXPLAIN SELECT * FROM robots WHERE id = '507f1f77bcf86cd799439011';
```

```
stage     node          detail
physical  index-lookup  index=~pk, key='507f1f77bcf86cd799439011'
```

Because `~pk` is unique, the planner issues a single point-lookup. A range scan is not needed.

---

### Range scan with residual filter

```sql
EXPLAIN SELECT * FROM robots WHERE year >= 2020 AND name = 'Bishop';
```

```
stage     node               detail
physical  filter             name = 'Bishop'
physical  index-range-scan   index=year_idx, from>=2020
```

The `year >= 2020` predicate drives an index range scan; `name = 'Bishop'` cannot be pushed into
the index and appears as a residual `filter` above the scan.

> **Tree depth in result rows:** the node name in the `node` column is not indented. The `depth`
> column gives the level that the indentation shows here: `0` for the root, `1`
> for its child, and so on.

---

### Range on a descending index column

```sql
EXPLAIN SELECT * FROM audit
WHERE studio_id = 7 AND created_at >= 1020 AND created_at <= 1040;
```

(Assumes an index `audit_recent` on `(studio_id ASC, created_at DESC, id DESC)`.)

```
stage     node               detail
physical  index-range-scan   index=audit_recent, from>=(7, 1040), to<=(7, 1020)
```

The bounds are in the key order of the index. A descending column stores its high values first, so
`created_at <= 1040` gives the start bound and `created_at >= 1020` gives the end bound. The scan
reads only the entries in the range. A keyset cursor such as
`created_at <= c AND (created_at < c OR id < i)` starts the scan at `(7, c)`. NULL sorts last on a
descending column, and the scan never returns a row with NULL in a bound column.

---

### IN list after an equality prefix

```sql
EXPLAIN SELECT * FROM audit WHERE studio_id = 7 AND id IN (101, 102, 103);
```

(Assumes `PRIMARY KEY (studio_id, id)`.)

```
stage     node            detail
physical  filter          studio_id = 7
physical  index-in-list   index=~pk, prefix=1, values=3
```

Each value seeks the key `(studio_id, value)`. That is the whole primary key, so each seek is a
point lookup, and `rows_read` under `EXPLAIN (ANALYZE)` is the number of values that exist. The
equality stays in the `filter`: a second equality on `studio_id` with another value then removes
every row. The OR `(studio_id = 7 AND id = 101) OR (studio_id = 7 AND id = 102)` is the same list,
and parameters in place of the literals give the same plan. A list so long that its seeks cost more
than the table scan still gives a `table-scan`.

---

### Aggregate with GROUP BY

```sql
EXPLAIN SELECT year, COUNT(*) FROM robots GROUP BY year;
```

```
stage     node        detail
physical  aggregate   group=[year], aggs=[count(*)]
physical  table-scan  table=robots
```

A grouping whose only `ORDER BY` key is an aggregate alias, with a `LIMIT`, adds `top_k` to the
aggregate row, where `k` is `OFFSET + LIMIT`. In the following query, `k` is 6.

```sql
EXPLAIN SELECT name, MAX(year) AS m FROM robots GROUP BY name ORDER BY m DESC LIMIT 5 OFFSET 1;
```

The aggregate row of that plan shows the `top_k` detail.

```
physical  aggregate   group=[name], aggs=[max(year)], top_k=[m DESC, k: 6]
```

The planner shows `top_k` for `COUNT` descending, `MAX` descending, and `MIN` ascending on a NOT NULL
column, when the query does not use `HAVING`. In two cases, the engine uses this shape to read or
send fewer groups.

- In a cluster, for `MAX` descending or `MIN` ascending when it is the only aggregate in the select
  list, each span sends only its local top k groups to the coordinator.
- When a `COUNT` grouping spills to disk, a spill partition that cannot hold a result group is not
  read back.

These steps do not change the query result. The detail text is the only change to the plan.

---

### SELECT DISTINCT — streaming vs hash

```sql
EXPLAIN SELECT DISTINCT code FROM teams;   -- code is NOT NULL with an index
```

```
stage     node              detail
physical  distinct          streaming: true
physical  index-range-scan  index=code_idx
```

When the DISTINCT columns form an index set-prefix and are all NOT NULL, the scan emits rows
in index order and `distinct` deduplicates adjacent rows with O(1) memory. Otherwise the
`distinct` row shows `hash` and a hash set is used. An index that lacks a column of the statement,
such as one in the `WHERE` clause, also gives `hash`, unless a `LIMIT` needs few of the groups.

---

### Hash join — equi-join with no index on the join key

```sql
EXPLAIN SELECT o.name, li.product
        FROM orders o
        JOIN line_items li ON li.order_id = o.id;
-- orders.id is the PK; line_items.order_id has no secondary index
```

```
stage     node        detail
physical  hash-join   on=o.id=order_id, build=li
physical  table-scan  table=orders
```

The plan walk follows the left input of each join. The right input (`line_items`) does not get a
separate row, and the join line names it (`build=li`).

`build=li` means `line_items` is materialized into the in-memory hash table; `orders` is
streamed as the probe side. The planner chose `li` as the build side because it estimated
fewer rows than `orders`. When the build side passes the spill caps (500 000 rows or 256 MiB of
estimated bytes by default), the join is executed as a Grace hash join over spill files. With
spill off, a build side above `HashJoinMaxBuildRows` (default 1 000 000) or `HashJoinMaxBuildBytes`
estimated bytes (default 1 GiB) makes the join switch to a nested-loop join.

---

### Merge join — both sides have a secondary index on the join key

```sql
EXPLAIN SELECT o.name, li.product
        FROM orders o
        JOIN line_items li ON li.order_id = o.ext_key;
-- orders has index orders_ext_key_idx on (ext_key)
-- line_items has index li_order_id_idx on (order_id)
-- both sides estimated > 100 rows → cost model picks merge
```

```
stage     node              detail
physical  merge-join        on=o.ext_key=order_id, right-order=forced-index=li_order_id_idx
physical  table-scan        table=orders, forced-index=orders_ext_key_idx
```

Both sides use a `forced-index` scan so their rows arrive in join-key order. The left side has a
separate row, and the right side is named by `right-order` on the join line (`right-order=sort` when the
right side is sorted instead). The executor streams
both sides simultaneously and buffers only the current equal-key run — no full materialization
of either side. `LeftIsOrdered = RightIsOrdered = true` on the `MergeJoinNode`.

---

### IN subquery rewritten to a semi-join

```sql
EXPLAIN SELECT * FROM robots WHERE owner_id IN (SELECT id FROM owners);
```

```
stage     node              detail
physical  index-semi-join   outer=owner_id, inner=owners.id, index=~pk
physical  table-scan        table=robots
```

The `IN` runs as a semi join, and the subquery is not materialized. Here the planner probes the
primary key of `owners` for each robot; with more robots than owners it reads `owners` once into a hash
table and shows `hash-semi-join`. `NOT IN` produces `anti-join` when `owner_id` and `owners.id` are both
NOT NULL, and `null-aware-anti-join` otherwise.

### NOT EXISTS rewritten to an anti join

```sql
EXPLAIN SELECT email FROM app_users u
WHERE NOT EXISTS (SELECT * FROM posts p WHERE p.user_id = u.id AND p.published = false);
```

```
stage     node            detail
physical  hash-anti-join  outer=u.id, inner=posts.user_id, inner-filter=p.published = false
physical  table-scan      table=app_users
```

The key `p.user_id = u.id` makes the `NOT EXISTS` an anti join, which reads `posts` once. A conjunct of
the body that reads only `posts` is the `inner-filter`; one that reads both tables would be the
`residual`, tested for each pair of rows whose keys match.

---

### ORDER BY satisfied by an index (sort elision)

```sql
EXPLAIN SELECT * FROM robots ORDER BY year;
```

```
stage     node              detail
physical  index-range-scan  index=year_idx
```

No `sort` node appears. The index scan already guarantees the requested ordering, and the sort
is elided.

This also applies to streaming grouping and streaming `DISTINCT`. An `aggregate(... streaming: true)`
emits its groups in the order of the index it reads. This means that `ORDER BY` on the grouping
columns in that order and direction (or on their output aliases) does not need a sort, as in this
query.

```sql
EXPLAIN SELECT status, COUNT(*) AS cnt FROM sales GROUP BY status ORDER BY status LIMIT 20;
```

There is no `sort` row, and the `LIMIT` stops the scan after 20 groups. `ORDER BY` in the other
direction, or on an aggregate (`ORDER BY cnt`), needs a `sort`.

---

### LIMIT pushdown

```sql
EXPLAIN SELECT * FROM robots LIMIT 10;
```

```
stage     node        detail
physical  limit       10
physical  table-scan  table=robots
```

The scan stops reading after the first 10 rows and does not scan the entire table.

---

### EXPLAIN ANALYZE — full table scan

```sql
EXPLAIN (ANALYZE) SELECT * FROM robots;
```

```
stage    node        detail        estimated_rows  estimated_cost  actual_rows  rows_read  actual_time_ms  kv_lookups  kv_scan_entries
analyze  table-scan  table=robots  42              42.0            42           42         3.1             0           42
```

The table contains 42 rows and there is no filter. This means that `actual_rows` = `rows_read` =
`kv_scan_entries` = 42. The scan is the root row, so its `actual_time_ms` is the total time of the plan.

---

### EXPLAIN ANALYZE — non-unique index range scan with a limit

```sql
EXPLAIN (ANALYZE) SELECT * FROM robots WHERE year = 2022 LIMIT 5;
```

(Assumes a non-unique `year_idx` on `year`; 3 robots have `year = 2022`.)

```
stage    node               detail                                estimated_rows  estimated_cost  actual_rows  rows_read  actual_time_ms  kv_scan_entries  kv_lookups
analyze  limit              5                                     5               6.0             3            0          14.2             0                0
analyze  index-range-scan   index=year_idx, from>=2022, to<2023   ...             ...             3            3          13.8             3                0
```

- `limit` node: emits 3 rows (fewer than the cap of 5); `actual_time_ms` = 14.2 ms, the total
  plan time, because `limit` is the root row.
- `index-range-scan` node: `actual_time_ms` = 13.8 ms, which is part of the 14.2 ms of the `limit` row. 3 `kv_scan_entries` (index entries in `[2022, 2023)`), 3
  `rows_read` (rows fetched), 3 `actual_rows` (all passed; no residual predicate).

(`estimated_*` are cost-model estimates and vary with collected statistics.)

---

### EXPLAIN ANALYZE — a join chain

This example is JOB query 1a on a small synthetic copy of the IMDB data, after `ANALYZE` of each
table. The detail is abridged, and the estimated cost and time columns are left out.

```sql
EXPLAIN (ANALYZE)
SELECT MIN(mc.note), MIN(t.title), MIN(t.production_year)
FROM company_type AS ct, info_type AS it, movie_companies AS mc, movie_info_idx AS mi_idx, title AS t
WHERE ct.kind = 'production companies' AND it.info = 'top 250 rank'
  AND mc.note NOT LIKE '%(as Metro-Goldwyn-Mayer Pictures)%'
  AND (mc.note LIKE '%(co-production)%' OR mc.note LIKE '%(presents)%')
  AND ct.id = mc.company_type_id AND t.id = mc.movie_id AND t.id = mi_idx.movie_id
  AND mc.movie_id = mi_idx.movie_id AND it.id = mi_idx.info_type_id;
```

```
node                    detail (abridged)                                            estimated_rows  actual_rows  rows_read  kv_lookups  kv_scan_entries
index-nested-loop-join  index=~pk, right=id, join-order-est-rows=6                   1               6            6          6           0
index-nested-loop-join  index=~pk, right-filter=it.info = 'top 250 rank',
                        join-order-est-rows=6                                        1               6            88         88          0
index-nested-loop-join  index=movie_id_movie_info_idx, join-order-est-rows=63        1               88           88         0           142
index-nested-loop-join  index=company_type_id_movie_companies,
                        right-filter=NOT mc.note LIKE '...' AND (... OR ...),
                        join-order-est-rows=65                                       1               54           1162       0           1163
table-scan              table=company_type                                           1               1            4          0           4
```

Read it from the bottom. One company type passes its filter. The first join probes the
non-unique `company_type_id_movie_companies` index for it, visits 1163 entries and fetches 1162
rows. Of those rows, 54 pass the right-side filter. The plan annotation estimated 1 row at each
step. It estimates one row for each outer row of an index-nested-loop join. The join-order search
estimated 65, 63, 6 and 6, which is much closer to the actual 54, 88, 6 and 6. The `it` join
fetches 88 rows by primary key, and 6 of them pass. Its filter is applied after the fetch.

---

## Verbose / distributed-properties mode

`PlanRenderer.Render(plan, includeDistributedProperties: true)` appends distribution
metadata to each node line, as in this example.

```
table-scan(table=robots) order=[year ASC] decomposable=true dist=partitioned(id)
```

| Suffix            | Meaning |
|-------------------|---------|
| `order=[...]`     | The ordering this node guarantees on its output (e.g. an index scan that satisfies `ORDER BY`). Absent when ordering is undefined. |
| `decomposable=true/false` | Whether the node's work can be split into per-partition local computation plus a coordinator-side merge. Always `false` for sort and limit nodes. `aggregate` is `true` only for `COUNT`/`SUM`/`MIN`/`MAX`; `AVG` is `false`. |
| `dist=...`        | How this node's output rows are distributed across the cluster: `gathered` (single-node / point lookup / sharding off), `partitioned(col1,col2)` (range-sharded by these key columns), or `replicated`. Set only on scan leaves; absent on pipeline nodes. With key-range sharding off, all scans are `gathered`. |

This mode is used by internal tooling and tests; it is not exposed through the SQL `EXPLAIN`
statement.

When `distributed_query_execution` is enabled, ordinary `EXPLAIN` instead shows a `gather`
node for an eligible multi-span primary-row scan and a `distribution` row with
`distributed=yes`. If the scan does not qualify, the row says `distributed=no` and gives the
reason. A gather can run eligible fragments on peer leaders. However, a gather in the plan does
not by itself mean that all spans were dispatched remotely. `EXPLAIN (ANALYZE)` adds a `gather-span` row per span to
show which spans ran remotely, how many rows the peer scanned and shipped, and whether the span
fell back to local execution. A hash join that ran as a broadcast probe adds a `broadcast-span`
row per probed span, with the same detail. For a remote span, `actual_rows` counts only the
probe rows that matched. The peer ships only those rows. Partial aggregation is disabled under
`ANALYZE`. This means that the plan shown is the row-gather path that was executed. See [query planning](query-planner.md#part-iv--distributed-ready-plan-properties)
for eligibility and operator limits.

---

## Notes on filter stats in EXPLAIN ANALYZE

A `filter` is **folded into the scan** during execution. The predicate is evaluated in the scan
loop, and the filter is not a separate pipeline stage. This changes the counters of a `filter` row.

- `filter` rows in `EXPLAIN ANALYZE` show `actual_rows` equal to the scan's post-filter emit
  count (the rows that passed the predicate).
- `kv_lookups` and `kv_scan_entries` are `0` on the filter row — all storage costs are
  attributed to the scan node directly below.
- `actual_time_ms` is `NULL` (filter evaluation time is not separately measured; it is
  included in the scan's wall clock, reported only on the root node). When the filter is the
  root node, it carries the total time of the plan, as each root node does.

A `subquery-filter` is a separate pipeline stage. Its `actual_rows` is the count of the rows that it
keeps, and its `actual_time_ms` includes the subqueries that it ran. The `actual_rows` of the node
below it is the count of the rows that it tested.

## Order of the filters

The conjuncts of a `WHERE` do not run in the written order. An `AND` stops at its first conjunct that is
not TRUE, so the order decides how many rows reach a subquery. `EXPLAIN` shows the conjuncts in the order
they run.

1. A conjunct that reads only the row and cannot raise an error runs first, in the `filter`. In that
   group, comparisons with a constant come first, then comparisons of two columns, then `IN` lists, then
   the other conjuncts.
2. The other conjuncts keep their written order. These are the conjuncts with a correlated subquery, and
   the conjuncts that can raise an error, such as a division, a cast or a function call.
3. A conjunct that calls a function with a new value for each call, such as `random()`, stays in its
   place, and no conjunct moves past it.

Rule 2 keeps a guard in front of the expression that it guards. In `WHERE b <> 0 AND 10 / b > 1`, the
division does not run for a row where `b` is 0. The same is true when the guard is a subquery.

The `subquery-filter` starts at the first conjunct with a correlated subquery. It runs above a semi or
anti join, so a subquery runs only for the rows that the join keeps. When the condition of a semi or anti
join can raise an error, the `subquery-filter` runs below the join.

A query with a join uses the same order for the conjuncts that stay after the last join. They have no row
in its plan, as [Join plans](#join-plans) says for all work after the last join.

```sql
EXPLAIN (ANALYZE)
SELECT ps_suppkey FROM partsupp
WHERE ps_partkey IN (SELECT p_partkey FROM part WHERE p_name LIKE 'forest%')
  AND ps_availqty > (SELECT NUMERIC '0.5' * SUM(l_quantity) FROM lineitem
                     WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey
                       AND l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01');
```

```
node             detail                                                          actual_rows
---------------  --------------------------------------------------------------  -----------
project                                                                          45
subquery-filter  ps_availqty > (SELECT ...)                                      45
hash-semi-join   outer=partsupp.ps_partkey, inner=part.p_partkey,                60
                 inner-filter=p_name LIKE 'forest%', ran=hash
table-scan       table=partsupp                                                  8000
```

The table has 8,000 rows. The subquery ran for the 60 rows that the semi join kept.

Some conjuncts leave this order, so a guard in another conjunct does not protect an expression from them:

- An index scan evaluates the conjuncts that it takes before all others.
- In a join, the scan of one table evaluates the conjuncts that read only that table, before the join.
- An `IN` or `EXISTS` that becomes a semi join runs after the `filter`.

To make sure that an expression is evaluated only after its guard, write both in one `CASE`.

## IN subquery in a plain EXPLAIN

An uncorrelated `IN` subquery that does not become a semi join is a list of values in the outer plan.
Plain `EXPLAIN` does not have the values. It checks the subquery, plans it and uses its estimated row
count.

- An `index-in-list` row shows `values=~<n>, subquery=not-run`. The `~` says that `<n>` is an estimate.
- A `filter` row shows `<column> IN (SELECT ...)`.

The statement plans with the real values. When the estimate is far from the real count, the statement can
have a different plan. It also has a different `shape=` id, because the id depends on the length of a list.
`EXPLAIN (ANALYZE)` shows the plan and the id of the statement.

## IN subquery under ANALYZE

`EXPLAIN (ANALYZE)` runs the subquery as the statement does. The row that tests its values gets two more
fields. That row is an `index-in-list`, a `filter` or a `subquery-filter`. In a join plan it can also be
the scan of a table, or the join that filters its right side.

| Field | Meaning |
|-------|---------|
| `subquery-rows=<n>` | The rows that the subquery returned, with duplicates and NULL values. `values=` counts the distinct values. |
| `subquery-ms=<ms>` | The time to plan and run the subquery. It is a part of `planning-ms`, and it is not in the `actual_time_ms` of any node. |

When one row tests the lists of two or more subqueries, the fields are the sums. A list that only the filter
after the last join tests has no row, so only `planning-ms` holds its time.
