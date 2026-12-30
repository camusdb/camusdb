# Query Result Cache — Concepts & Developer Guide

> **Audience:** operators enabling and tuning the cache, developers who want to understand what
> `{cache=…}` does and when it is safe, and engineers maintaining or extending the caching layer.
> **Scope:** how a `SELECT` opts into caching, how a result is served and published, and how writes
> and DDL invalidate entries on the same node. The guide also covers how TTL and strict validation
> bound cross-node staleness, the configuration knobs, and the current limitations.

> **Overview.** The query result cache is an **opt-in, per-node, in-memory** cache of fully
> materialized `SELECT` results. A query joins it with an inline hint —
> `SELECT * FROM orders {cache=recent_orders}` — and an identical later query (same statement, same
> bound values, same schema) can be served from memory. Storage is not read for such a query. The
> `SELECT` can have any shape: a join, a subquery, a derived table, a `WITH` query, a set operation or a
> read of a view. The entry is the result of the complete statement. The
> cache is **correct before it is fast**. A committed write on the same node evicts all dependent
> entries before it becomes visible to a later probe. This means that a same-node reader never sees
> stale data. Writes on *other* nodes are not seen eagerly. Their staleness is bounded by a
> per-entry TTL, or eliminated per hit with the opt-in `strict` mode. The cache is enabled by
> default, but it has no effect until a query opts in with a hint. Set
> `query_result_cache_enabled: false` to turn it off entirely.

---

## 1. Mental model

The cache rests on four ideas.

- **Opt-in per query.** A `SELECT` result is cached only if the statement carries a `{cache=name}`
  hint. The `name` is a *family*. The actual entry key also folds in the database id, the complete
  statement, the cache options and the schema version of each relation. It also contains each bound
  value with its type. Two queries share one entry only if all of those match.

- **Per-node and in-memory (an L1 cache).** Each process owns one cache. It is not shared or
  replicated across a cluster, and it does not survive a restart. A hit on node A does not tell you
  anything about node B.

- **Reads capture a dependency set; writes invalidate against it.** While a cached query executes,
  it records which keyspaces it scanned (for membership) and which rows it read (for content). When
  a transaction commits on this node, its modified keys are mapped back to those dependencies, and
  the overlapping entries are dropped. Missing a dependency would be a correctness bug. Recording a
  slightly too-coarse one costs a false eviction, which is allowed.

- **Same-node writes are exact; cross-node writes are TTL-bounded (or strict).** The publish/commit
  ordering (§6) guarantees that once a write commits on this node, no stale entry for the touched
  keyspace can be served afterward. A write on another node is invisible to this node's cache until
  the entry's TTL expires. The exception is a `strict` entry. Each hit on a strict entry is first
  validated against live storage (§7).

### 1.1 Vocabulary

**Cache family name** — the `name` in `{cache=name}`. A logical namespace for a set of
parameterized entries. `EVICT CACHE 'name'` targets one family. Names are lowercased at parse time.
This means that families are case-insensitive.

**Result fingerprint** — the entry key. A 128-bit hash over a canonical encoding of `(database id,
family name, statement, typed bound values, relations with their schema versions, indexes of the index
hints, installed functions, cache options)`. Two logically different queries never share a fingerprint (§8).

**Dependency set** — what an entry depends on. A dependency is one of the following three kinds.
- **range deps** — keyspace buckets scanned for membership (a table's row bucket, or an index
  bucket). These catch inserts and phantom rows.
- **point deps** — the full KV keys of individual rows that the result uses. These catch content
  updates and deletes that a later range scan could miss.
- **schema deps** — `(tableId, schemaVersion)` pairs the plan and row decoder relied on.

**Keyspace bucket** — the coarse unit of invalidation. A row bucket is `{dbId}:{tableId}|r`; an
index bucket is `{dbId}:{tableId}|i:{indexId}`. A modified KV key is mapped back to its bucket to
find affected entries. Buckets are deliberately coarse to keep the invalidation index small.

**Publish gate** — the small concurrency primitive that makes commit-vs-publish safe: a
monotonically increasing generation counter and the highest commit time per keyspace, plus a set of
in-flight write marks (§6).

**Fence** — the check that refuses a publish when a write to a table that the statement read could be
missing from its rows. The statement takes the fence of a table at its first read of that table (§3).

**T_cache** — the HLC snapshot timestamp at which a strict entry was computed. Strict validation
compares each dependency's `LastModified` against it.

---

## 2. Using the cache

### The hint

Add `{cache=name}` immediately after a table reference. If the table has an alias, the hint goes
after the alias.

```sql
SELECT id, total FROM orders {cache=recent_orders} WHERE status = 1 ORDER BY total DESC LIMIT 20;
```

Options go in the braces, separated by commas. Their order does not matter.

```sql
SELECT * FROM orders {cache=hot_orders, ttl=30s};        -- per-entry TTL override
SELECT * FROM orders {cache=hot_orders, strict};         -- validate each hit against live storage
SELECT * FROM orders {cache=hot_orders, ttl=5m, strict};
```

- **`ttl=<n>[unit]`** overrides the default TTL for this entry. Units are `ms`, `s`, `m`, `h`; a
  bare integer is milliseconds. The value must be a positive integer within `int` range. Any other
  value is a parse error, for example `ttl=0` or an unknown unit. Overflow and non-integer values
  are also parse errors.
- **`strict`** turns on per-hit validation against live storage (§7). Use it when a reader must not
  see cross-node staleness.

**One hint for the statement.** The hint applies to the result of the complete `SELECT`, whichever
relation it is attached to. The relation can be in the outer `FROM`, a join, a derived table, a `WITH`
query, a branch of a set operation or a subquery. No part of a statement is stored alone.

```sql
SELECT o.id, c.name FROM orders o {cache=order_names} JOIN customers c ON c.id = o.customer_id;
SELECT id FROM orders WHERE customer_id IN (SELECT id FROM customers {cache=big_orders} WHERE tier = 3);
```

A statement can repeat its hint with the same name and the same options. Two different hints in one
statement return the error `CADB0400`, because one result has one name and one lifetime. Unknown option
names and unknown hint keys are parse errors.

`INSERT … SELECT`, `CREATE TABLE … AS SELECT`, `UPDATE` and `DELETE` ignore a hint in the query that
they run. They read live storage and store no entry.

The `@`-prefixed form `@{cache=name}` (with the same options) is an accepted alias of `{cache=name}`.
This is convenient because `@{…}` is also the index-hint syntax (`@{FORCE_INDEX=idx}`). Both forms
produce an identical cache hint.

### Manual eviction

```sql
EVICT CACHE 'recent_orders';   -- drop every entry in that family, for the current database
EVICT CACHE ALL;               -- drop every result-cache entry for the current database
```

Both are scoped to the current database. `EVICT CACHE ALL` never touches another database's
entries. The family name is a quoted string and is matched case-insensitively. It is lowercased to
line up with how the hint stores names. `EVICT` is a reserved word. `CACHE` and `ALL` are not
reserved. This means that existing tables or columns named `cache`/`all` continue to work.

### What is (and isn't) cache-eligible

A query goes through the cache path only if it meets **all** of the following conditions.

- It carries a `{cache=…}` hint.
- It is an **autocommit** read. Each statement of an explicit transaction reads live storage, also when the
  transaction is read-only. The reason is `in-transaction`.
- It has no `FOR UPDATE`. A hit would return rows that it did not lock. The reason is `in-transaction`.
- It calls no volatile function (`non-deterministic`), for example `now()`, `random()`, `gen_id()` or
  `nextval()`. A call in a subquery or in the body of a view counts too.
- It has no `AS OF SYSTEM TIME` clause (`as-of-system-time`). An entry holds the current rows, so a
  read of the past can neither use one nor store one.
- The cache feature is enabled.

All other queries read live storage.

The shape of the `SELECT` is not a condition. Joins, correlated and uncorrelated subqueries, derived
tables, `LATERAL`, `WITH RECURSIVE`, set operations, window functions, views and materialized views are
all eligible. A hit runs no part of the statement: no subquery and no scan. A write to any table that the
statement read, at any depth, evicts the entry.

**A statement that runs on several nodes.** A distributed join or aggregate with a hint runs on the node
that received it when it is a miss, because a peer returns rows and no record of what it read (§4). The
node fetches the rows from their partitions. Do not put a hint on a query that needs the CPU of the other
nodes and is rarely repeated.

During a [schema edition](schema-editions.md) migration, some queries read a derived view of the
catalog, and these queries do not use the cache. They are a query that names the previous edition, and a
query with no edition while the new edition is `Active` or `RollingBack`. A hinted query of this kind
reports `bypass` with `cache-disabled`. A query that names the new edition reads the shared catalog and
uses the cache as usual. With no live migration, every query uses the cache as usual.

### Privileges

An entry is shared by all users of the node. A hit asks for the same privileges as a run, and returns the
same error when one is missing:

- `SELECT` on each table and view that the statement names, for the user who runs it;
- `SELECT` on each relation in the body of a view, for the owner of that view;
- `EXECUTE` on each function, for the user or for the owner of the view that calls it.

A user who can read a view needs no privilege on the tables behind it, for a run and for a hit.

### Reads after a write on another node

A client can send the causal token of its last write with a query, so the query reads at a snapshot that
is not older than that write ([gRPC client protocol](grpc-client-protocol.md), §4.2). The token has the
following effect on a query with a hint.

- A run, which is a miss or a bypass, obeys the token.
- A hit with no `strict` does **not** compare its entry with the token. When the write was on the same
  node, the write evicted the entry, so the hit shows it. When the write was on another node, the hit can
  return rows that are older than the token, for at most the TTL of the entry.
- A hit with `strict` compares its entry with the store. It shows every write that ended before it.

Use `strict` on a query that must show a write of another node.

### Observing what happened

Each response to a hinted query carries the cache metadata in the following table. A client does
not have to guess from timing.

| Field | Meaning |
|-------|---------|
| `cacheStatus` | `hit`, `miss`, `bypass`, `stale-revalidated`, or `evicted-before-publish` |
| `cacheBypassReason` | why a bypass or failed publish happened (see below); null otherwise |
| `cacheName` | the family name — present for every query with a hint |
| `cachedAtHlc` | the HLC at which a served entry was computed (hits only) |
| `ageMs` | approximate wall-clock age of a served entry in milliseconds (hits only) |

These fields are omitted entirely for a query that does not have a hint. Existing clients are not
affected.

The same five values are returned over gRPC. There, they cannot be part of a response envelope,
because the verdict is known only once the cursor has been drained. They are sent as a trailing
`CacheMetadata` message. On the unary `ExecuteQuery` stream, the message is appended after the last
row. On a batched `BatchExecute` query, it is carried on the `QueryComplete` terminator. An absent
message means the statement carried no hint, exactly as an absent `cacheStatus` does on REST.

**Status meanings.**

- `hit` served stored rows.
- `miss` executed live and stored a fresh entry.
- `bypass` executed live and did not store an entry. The query was ineligible, or a write was in
  flight.
- `evicted-before-publish` executed live and returned correct rows, but the fresh entry could not be
  stored.
- `stale-revalidated` found an entry that failed its check (§3), and then executed live. The check of a
  strict entry is the comparison with the store.

**Reasons.** The following reasons come with `bypass`.

- `in-transaction`: the read belongs to an explicit transaction, or it locks rows with `FOR UPDATE`. This
  reason also comes with `evicted-before-publish`, when a second cached statement started on the same
  transaction while this one was still open. A client request has a transaction of its own, so only code
  that embeds the engine can cause it.
- `non-deterministic`: the statement calls a volatile function, at any depth.
- `as-of-system-time`: the statement reads the past.
- `cache-disabled`: the feature is off, or the query reads a derived catalog of a schema edition. The
  query was otherwise eligible.
- `in-flight-write`: a write was committing into the scanned keyspace. This reason also comes with
  `evicted-before-publish`, when a write committed while the query ran.

The following reasons come with `evicted-before-publish`.

- `oversized-result`: the result exceeded the per-entry row/byte cap, or the cache is full.
- `dependency-limit`: there were too many dependencies to record completely, or a strict entry's
  per-row dependencies were truncated.
- `unrecorded-read`: the query read a table or an index and recorded no dependency on it (§4). A client
  request has a transaction of its own, so this reason in a response is a fault of the engine. Report it.

The reasons `join`, `derived-source`, `inner-hint` and `correlated-subquery` come from servers of an older
version, which did not cache those statements. A current server does not send them.

The metric `camus.query_cache.requests` counts each hinted query that ends with no error once, with its
status in the `result` label. See [standalone-performance-diagnostics.md](standalone-performance-diagnostics.md).

---

## 3. The read path

A statement with a hint runs through `CachedStatementRunner`, after its views are written out and before
the bind. It executes the following steps for an eligible statement.

1. **Open the relations.** Open each relation and check each view that the statement names, at any depth
   (`StatementRelations`). This gives the errors of a missing relation and of a missing privilege. A hit has
   no bind, which is where a run finds them.
2. **Fingerprint.** Build the entry key from the statement, the bound parameters, the relations, the
   indexes that its index hints find and the cache options (§8).
3. **Probe.** Look the fingerprint up. A live (non-expired) entry is a candidate hit. An entry holds the
   rows and the output columns, so a hit needs no plan.
   - **Non-strict hit:** check that the entry's schema deps are current, then yield the stored rows.
   - **Strict hit:** validate against live storage (§7). If the entry is valid, yield the stored rows.

   An entry that fails its check is evicted, and the statement runs live. The final status is then
   `stale-revalidated`.
4. **Strict-without-snapshot guard.** A strict entry is meaningful only if `T_cache` is a real HLC
   snapshot. If the read has no snapshot, serve live rows and do not publish.
5. **Take a new snapshot.** An autocommit statement moves its snapshot to the present time. The snapshot
   that it started with can be older than a commit that already ended, and the entry would be refused for
   that commit (§6).
6. **Fence the named tables.** Make the dependency collector (§4), and take the fence of each table that
   the statement names. If a write is already in flight for one of them, serve live rows and do not publish
   (`bypass` with `in-flight-write`).
7. **Execute and collect.** Put the collector on the transaction of the statement, and bind, plan and
   execute the statement. The bind already runs the uncorrelated subqueries, so the collector is there
   before it. Each scan records what it reads. The first record of a table takes the fence of that table,
   if step 6 did not take it.
8. **Publish.** After the stream fully drains, attempt to store the entry through the publish gate.
   The gate re-checks the generation and the highest commit time. If a write that the statement did not
   see committed into one of the buckets, the entry is not stored (§6). A fence that found such a write
   in step 7 has the same effect. Row/byte/dependency caps also gate the store here.

A cancelled or faulted enumeration never publishes. The runner marks the drain complete only after
the last row, and publish is skipped otherwise. This is the *no partial publish* invariant.

**A statement that starts again.** With `transactional_ddl_enabled`, a `SELECT` that met a schema change
runs again from its bind. Each attempt does the steps above. An attempt that is dropped stores nothing,
also when it already read its last row, and it releases the callers that wait for it.

**Single-flight.** Between steps 4 and 5, concurrent requests for the same fingerprint collapse onto
one execution. The first caller becomes the owner and executes the rest of the sequence, and the others
wait. The slot carries a *completion signal only*, and rows are not passed through it. When the
owner signals that it published, each waiter repeats step 3 itself. A waiter serves the entry only
if its probe finds and validates it, and it executes live otherwise. The re-probe is needed because
a write can commit and evict the entry between the owner's publish and the moment waiters wake. A
waiter is a query that began *after* that invalidation. Handing it the owner's materialized rows
would serve state older than a committed write. It would also skip the schema and strict checks
that other readers perform. A waiter that times out, or whose owner failed, executes independently. The
first waiter that times out becomes the owner of a new execution. An owner whose client went away before
it read a row therefore delays one group of callers and no more.

**First-touch fence.** The fence of a table holds the generation of its **row** bucket at the first
read, whether a write was in flight at that moment, and whether a write above the read snapshot of the
statement was already committed. The following rules apply.

- **A scan records before it reads its first row.** A fence that is taken after a read can miss a write
  between the two.
- **A later read of the same table keeps the first fence.** Only the first fence is from before every
  read.
- **The fence is on the row bucket, also for an index scan.** Each `INSERT`/`UPDATE`/`DELETE` on a table
  writes the row key, so the generation of the row bucket changes on *any* write to the table.
- **The fence belongs to the read.** A list of tables that is made before the run can miss a table that a
  nested query reads. The scan that reads the table always knows it. Step 6 is an early check of the
  tables that the statement names. It finds a write before there is work to waste.

---

## 4. Dependency capture

The scan and join operators feed a per-statement collector (`QueryDependencyCollector`) as they read.
The collector is attached on the cached path only. An uncached query pays one null check for each
recording call.

The collector is on the transaction of the statement (`KvTransaction.DependencyCollector`). Each nested
query of a statement has a ticket and a plan of its own, but it reads with the same transaction. Every
plan of the statement therefore records in the same collector, and no plan can lose it.

**Check of each read.** The store asks the collector about each read of the statement. A scan or an index
lookup must have a record of its key space, and a read of rows by their ids must have a record of the schema
version of the table. If the record is not there, the statement returns its rows, and the entry is refused
with `unrecorded-read`. A read path that has no record would store an entry that no write evicts, so the
check makes that fault visible in the response. The following cases are not faults.

- The planner reads the rows of a small table to price a join order. The read decides no row of the result,
  so it asks for no check (`KvTableStore.ScanRows` with `forEstimate`).
- Code that embeds the engine can keep a cursor open on a transaction and start a cached statement on the
  same transaction. The later reads of the first cursor refuse the entry of the second.

A statement with a collector reads every span on its own node. It sends no fragment to another node: not
for a filtered scan, for a broadcast join or for a partial aggregate. A peer returns rows and no record of
what it read.

The recorded dependencies depend on the scan shape.

- **Full table scan** records the row bucket as a range dep and the table's schema version as a
  schema dep. Each fetched row's key is recorded as a point dep.
- **Index scan / lookup / range / IN-list** records the index bucket as a range dep, along with the
  schema version. Each fetched row's key is recorded as a point dep. Both the index range *and* the
  row points matter. The index range catches phantom inserts and membership changes. The row point
  catches an update to a projected column that isn't part of the index.
- **Covering index scan** (`index-only=true` in `EXPLAIN`) reads no row. For an entry that is not strict,
  it records the index bucket and the schema version only, so an update of a column outside the index
  keeps the entry. For a strict entry it also records the key of each row that it returns, because strict
  validation finds a deleted row only through that key (§7).
- Rows that a residual filter later drops are recorded too. A row that doesn't match today could
  match after an update. This means that it is a real dependency.
- **Inner table of a semi or anti join** records its row bucket, its large value bucket and the bucket of
  the index that the join can probe, along with its schema version. An inner row is recorded as a point
  dep when it passed the filter of the subquery, or when it gave an index probe its match. A row that the
  filter dropped is not recorded: a delete of it changes nothing, and the row bucket catches an update.
- **Correlated `EXISTS` over one table** that runs for each outer row reads the store without a plan
  (`ExistsSubqueryExecutor`). It records the same dependencies as a scan or an index scan, for each row that
  it reads. An outer row that gets the answer of an earlier run records nothing, because the earlier run is
  part of the same statement. A `NULL` outer value reads nothing: an equality with `NULL` is never true.

**Caps and truncation.** Point dependencies are capped per entry. Beyond the cap they are dropped
and the range dep provides coverage. This is safe for non-strict entries, because same-node
invalidation matches on the range. If an entry exceeds the **total** dependency cap, the collector
is marked and the entry is not published at all. The query bypasses the cache, and an incomplete
set is not stored. Missing coverage is never acceptable. Over-coverage is acceptable.

---

## 5. Invalidation on the same node

Invalidation is driven from the transaction boundary. Batch writes and point writes are covered in
the same way.

**Row and index writes.** `KvTransactionsManager.CommitAsync` collects the transaction's modified
keys and derives their keyspace buckets. After a successful Kahuna commit, it asks the cache to drop
each entry whose dependency set overlaps a modified key or bucket. A modified row key matches both a
row-bucket range dep (via its bucket) and a row point dep (exactly). This all happens through the
publish gate. It is therefore atomic with respect to a concurrent publish (§6). A rolled-back
transaction does not invalidate any entry.

**Source of the modified keys.** The coordinator of the transaction holds the exact list. `CommitAsync`
closes the session before it sends the commit, and the answer carries that list. The close is sent once.
It gets no list when the node of the session is out of reach, or when an operation of the transaction does
not end in time. The commit then goes on without the list, and the cache drops every entry that read rows
or an index of a table that the transaction wrote to (`InvalidateByTables`). The transaction records a
table before it sends the first write to it (`KvTransaction.ReserveMutations`), so a write that still runs
is covered too. More entries go than necessary in this case, and the next query reads the rows again.
`CommitCacheFence` makes the choice between the two.

`camus.transaction.close.duration` counts and times the closes. Its `result` label is `answered` or
`unanswered`.

**Schema and catalog changes.** DDL doesn't touch row/index keys the same way. Schema invalidation
is therefore separate. After a successful DDL commit, the executor evicts the entries that have a
schema dependency on the affected table (`InvalidateByTableId`). Dropping a table or a database
evicts by table id or by database. The fingerprint already folds in schema versions. A query issued
after a schema change computes a *different* fingerprint and cannot collide with a pre-change entry
in any case.

The dependency index (`DependencyIndex`) maps buckets, point keys and `(database, table)` schema
keys to the entry ids that depend on them. Invalidation cost therefore scales with the touched
keyspaces and the overlapping entries. The total number of cached entries does not affect it. The
invalidation by table is the exception: it walks all buckets, and there is one for each table and index
that a cached result read.

---

## 6. The publish gate (commit-safe ordering)

The dangerous race is a query that misses and publishes an entry at the same moment a write commits
into the same keyspace. If the publish landed after the write's invalidation, the stale entry would
survive. `CachePublishGate` closes this window with three values for each keyspace.

- The **generation counter** is bumped on each committed write and is not decremented.
- The **highest commit time** is the largest commit timestamp of those writes.
- The **in-flight mark** count is raised before a commit and cleared after.

**Write path** (in `CommitAsync`): mark the modified keyspaces in-flight *before* the Kahuna commit,
and resolve that mark by the finalize outcome. The deciding condition is whether the write could be
visible. The following table shows the action for each outcome.

| Finalize outcome | What it means | Gate action |
| --- | --- | --- |
| `Committed` | terminal success | bump generations, raise the highest commit time, invalidate *under the gate's lock*, clear marks |
| `MustRetry` past the retry bound, `Errored`, or a cancellation/exception after a commit request went out | **outcome unknown** — the coordinator can apply a commit and lose the response, which means the rows may already be readable here | same as `Committed`, with a new reading of the local clock as the commit time |
| `Aborted`, a confirmed rollback, or any failure *before* the first commit request | definite non-commit | clear the marks only |

Fencing a write that turns out not to have landed costs one re-execution. Skipping the fence for a
write that did land serves rows older than a committed write, which §1 promises
cannot happen on this node. For this reason, the unknown case is resolved conservatively. If the
caller later retries the same handle and resolves it, the second fence is a harmless no-op.
Generations only move forward, and the entries are already gone.

**Read path**: take the fence of a keyspace before its first read (`Observe`). If a write is in flight on
the keyspace, or a write above the read snapshot is already committed, the statement publishes nothing.
After execution, publish **only** through `TryPublishUnderGeneration`. Under the same lock that the commit
path uses, it inserts the entry only if both of the following are true for each keyspace:

- the generation hasn't moved;
- the highest commit time is at or below the read snapshot of the statement.

A publish either lands entirely before the write's invalidation (and is then removed by it) or is
discarded. There is no interleaving in between.

**The commit time rule.** An autocommit read chooses its snapshot `T` when it begins, before the
statement is bound and planned. The generation is read later, at the first read of the table. A write can
commit above `T` and resolve its marks between the two. The generation is then current, but the rows at `T` are from before the
write. The comparison of the commit time with `T` refuses that entry. The rule relies on two properties
of the store:

1. A read at `T` returns every commit at or below `T`. It waits for a transaction whose commit time is
   already fixed at or below `T`.
2. After a read at `T`, a write to a row or into a range that was read commits above `T`.

Both hold when the nodes have different clocks. A refused entry costs one more miss. The node moves its
clock past each commit it finishes, so the next read has a snapshot above the commit.

The lock covers in-memory bookkeeping only. It is not held across a Kahuna commit, which keeps it
cheap. False rejections are acceptable, for example when a query re-executes because an unrelated
row in the same bucket changed. A stale entry that survives a committed write is not acceptable.

---

## 7. TTL and strict validation (bounding cross-node staleness)

The same-node guarantees above do not cover a write on a *different* node. That node's commit does
not reach this node's in-memory index. Two mechanisms bound the resulting staleness.

**TTL.** Each entry has an expiry (the per-hint `ttl`, or the configured default). Expiry is
checked on probe, where an expired entry misses and is removed. A background sweep also drops
expired entries periodically. They do not remain in memory.

**Strict validation.** A `strict` entry is validated against live storage on each hit before its
rows are served (`StrictValidator`). The checks are made in the following order.

1. **Schema deps** — if any depended-on table is gone or now at a different schema version, the
   entry is stale.
2. **Point deps** — probe each row key for the latest committed value. Absent (deleted) or
   `LastModified` newer than `T_cache` (updated) means stale.
3. **Range deps** — scan each bucket; any key with `LastModified` newer than `T_cache` means a
   phantom insert or untracked change.

All reads are non-transactional (latest committed). Validation is bounded by a probe-key limit and
**fails closed**. If validation would exceed the limit, the entry is treated as stale and the query
is re-executed. A failed validation evicts the entry. The next probe then doesn't re-validate a
known-stale one.

Note the following two correctness details.

- **Physical deletes need point deps.** A deleted row's key is gone, and a range scan can't see it.
  Only the row's point dependency catches the delete. For this reason, a strict entry whose point
  deps were truncated by the cap is **not stored at all**. If its point deps are incomplete, it
  could not detect a delete. The query bypasses publish. The rows of the inner table of a semi or anti
  join count toward the same cap, and so do the rows that a covering index scan returns.
- **Strict needs a snapshot.** If the autocommit read does not have a pinned HLC snapshot, `T_cache`
  would be meaningless. The `LastModified` comparisons would then fail. Such strict entries are not
  published. The query serves live rows.

Strict validation can be as expensive as a range scan. It is an opt-in correctness mode for
multi-node reads. Do not use it as a general performance path.

---

## 8. Fingerprinting

The fingerprint must never let two logically different queries share an entry. It is a 128-bit
non-cryptographic hash (XxHash128) over an **injective** canonical string. It guards against
accidental collisions and is no security boundary. A fast hash over an unambiguous encoding is
therefore sufficient.

The canonical form contains the following parts:

- the database id, the family name and the cache options;
- the hash of the complete statement (below);
- each bound parameter, sorted by name;
- the id, the schema version and the contents generation of each relation that the statement names, in the
  order of the statement. The order says which name each id had, so two tables that exchange their names
  give another key. A refresh of a materialized view changes its contents generation;
- the id of the index that each `FORCE_INDEX` hint finds, or a mark for a hint that finds no index that can
  be read. A new, dropped or renamed index does not change the schema version of its table. A hint whose
  index name stops to exist is therefore a miss, and the run returns its error;
- the version of the installed extensions, functions and procedures of the database.

The encoding has two safeguards, typed values and length prefixes.

- **Typed values.** Each value is tagged by type. This means that integer `1` and string `"1"`
  never encode the same way. The same is true of `NULL` and an object id.
- **Length-prefixing.** Each variable-length value is length-prefixed. A value that contains the
  structural delimiters can't be confused with a different set of values. Float formatting is
  culture-invariant so a node's locale can't change the fingerprint.

**The statement hash** (`StatementValueHash`) is a second 128-bit hash. It covers the complete statement
tree with each view replaced by its body: every operator, name, literal, alias, sort direction and hint, in
every subquery, `WITH` query and branch of a set operation. A new body of a view therefore gives a new key.

The hash is not the query **shape id** of the plan cache. The shape id replaces each literal with a
placeholder, so it cannot tell `LIMIT 1` from `LIMIT 2`.

The hash reads the text of the statement after the parse. `'a'` and `"a"` are therefore two entries,
although they are one value. The cost is proportional to the length of the statement. The parser cache
keeps the parsed tree of a repeated text, and the hash is kept with that tree, so a repeated text is
hashed once. A statement that sends its values as parameters profits most.

---

## 9. Configuration

The cache is **on by default**. It has no effect until a query opts in with a `{cache=…}` hint.
The knobs are set in the same `config.yml` the rest of the server reads. All knobs except
`query_result_cache_enabled` can also change on a running node with `SET CLUSTER SETTING`
(see `docs/runtime-cluster-settings.md`). `query_result_cache_enabled` needs a restart, because a
disabled node builds no cache at all. Each kind of knob picks up a live change in a different way.

- **`default_ttl_ms`** governs entries published after the change. An entry retains the expiry it
  was stamped with. Lowering the TTL does not shorten entries already resident.
- **`max_entries` / `max_bytes`** trim the resident population down to the new cap at once
  (least recently used first), and govern later publishes.
- **`sweep_interval_ms`** re-arms the background sweep timer at the new interval.
- The per-entry caps, dependency caps, single-flight wait and strict-validation budget are read
  per query. The next query uses the new value.

| Key | Default | Meaning |
|-----|---------|---------|
| `query_result_cache_enabled` | `true` | Master switch. When off, hints are reported as `bypass` / `cache-disabled` and no cache/gate work is done. Turn off to eliminate all cache memory and the small per-write gate bookkeeping on deployments that do not use `{cache=…}`. |
| `query_result_cache_default_ttl_ms` | `5000` | TTL for entries whose hint does not set `ttl`. |
| `query_result_cache_max_entries` | `1024` | Entry count cap (LRU eviction beyond it). |
| `query_result_cache_max_bytes` | `67108864` | Total byte budget across all entries (64 MiB). |
| `query_result_cache_max_entry_bytes` | `1048576` | Per-entry byte cap (1 MiB); larger results are not stored. |
| `query_result_cache_max_entry_rows` | `10000` | Per-entry row cap; larger results are not stored. |
| `query_result_cache_max_deps` | `4096` | Total dependency cap per entry; exceeding it bypasses publish. |
| `query_result_cache_max_point_deps` | `2048` | Point-dep cap per entry; exceeding it drops points (and bypasses strict entries). |
| `query_result_cache_max_ranges` | `256` | Range-dep cap per entry. |
| `query_result_cache_singleflight_wait_ms` | `250` | How long a concurrent miss of the same fingerprint waits for the in-flight owner before executing independently (§3, *Single-flight*). |
| `query_result_cache_strict_validation_max_keys` | `10000` | Probe-key budget for strict validation; exceeding it fails closed. |
| `query_result_cache_sweep_interval_ms` | `10000` | Background TTL-sweep interval. |

Any cap breach fails safe. The query returns correct live rows, and the cache either does not store
the entry or evicts other entries to make room. It never stores an incomplete or oversized entry.

**Operator guidance.** The cache is on by default but inert until a query opts in. Add a
`{cache=…}` hint to read-heavy, frequently-repeated, parameterized queries where the data changes
far less often than it is read. A query that does not have a hint is not cached. In a cluster, note
that each node caches independently. With the default non-strict entries, a reader on one node can
lag a write on another by up to the TTL. Lower `default_ttl_ms` to tighten that bound. You can also
use `{cache=…, strict}` on the specific queries that must not lag, at the cost of a validation scan
per hit. Size `max_bytes` / `max_entries` to the working set you want resident. Oversized results
won't be cached. If a deployment does not use hints and you want to shave the small per-write gate
bookkeeping, set `query_result_cache_enabled: false`.

---

## 10. Limitations and non-goals

- **Single-node L1 only.** No cross-node sharing, no eager cross-node invalidation, no persistence
  across restart. Cross-node freshness is TTL-bounded or strict-validated. It is not eager.
- **The complete statement is the unit.** A subquery, a `WITH` query or a view is not stored alone, so two
  different statements that share a part share no entry.
- **A miss runs on one node.** A hinted statement sends no fragment of its work to another node.
- **Autocommit reads only.** Explicit transactions (including `READ ONLY`) always read live storage.
- **Deterministic reads only.** Wall-clock time and session state are not part of the key. A statement
  that reads them with a built-in function bypasses the cache. An extension function that depends on
  such an input must be declared volatile, or the cache keeps a single evaluation of it.
- **Write paths do not read the cache.** `UPDATE`/`DELETE … WHERE` evaluate against live storage.

Possible future directions include cluster-wide eager invalidation and an index-scan fence that
is narrower than the row bucket. A shared or persistent second tier is another option. None of these change the correctness contract
above.

---

## 11. Where the code lives

The core types are in `CamusDB.Core/Cache/`.

- `IQueryResultCache` / `QueryResultCache` / `NullQueryResultCache` — the cache contract, the
  in-memory implementation (LRU, byte accounting, TTL sweep, secondary indexes), and the
  disabled-state stand-in used by tests.
- `CachePublishGate` / `CacheGenerationToken` — the commit-safe generation fence and in-flight marks,
  including the committed-vs-unknown-vs-aborted resolution rules (§6).
- `SingleFlightSlot` — the per-fingerprint completion signal concurrent misses wait on (§3).
- `CachedStatementRunner` — the read path of §3: eligibility, relations, key, probe, single-flight and miss.
- `HintedStatement` — the hint of a statement with the facts of its tree that the key needs, kept with the tree.
- `CachedQueryRunner` — wraps execution so publish happens only after a full, successful drain, with
  cap and dependency checks.
- `QueryDependencyCollector` / `QueryDependencySet` / `DependencyIndex` — dependency capture with the
  first-touch fence (§3), the immutable captured set, and the bucket→entry index used for invalidation.
- `ResultFingerprintBuilder` — the injective canonical encoding and 128-bit hash.
- `StatementValueHash` — the hash of the statement that is part of the fingerprint (§8).
- `ResultCacheEligibility` — the volatile function and `AS OF SYSTEM TIME` checks (§2).
- `StrictValidator` — per-hit validation of strict entries against live storage.
- `CacheHintOptions` / `QueryCacheStatus` (statuses + bypass reasons) / `CacheMetadataHolder` — the
  parsed hint, the result/reason enums, and the response side-channel.

The cache is wired into the following files.

- `SQLParser/` — the `{cache=…}` hint grammar and the `EVICT CACHE` statement.
- `Commands/Executor/Controllers/Queries/SelectStatementExecutor.cs` — starts a hinted statement through
  `CachedStatementRunner`.
- `Commands/Executor/Controllers/Queries/StatementRelations.cs` — the relations and views of a statement,
  with their privilege checks.
- `Commands/Executor/Controllers/Queries/ConsistentSelectCursor.cs` — the attempts of a statement that met a
  schema change.
- `Commands/Executor/Controllers/QueryExecutor.cs` and `Queries/QueryScanner.cs` — scan-level dependency
  recording.
- `Transactions/KvTransaction.cs` — carries the collector of the cached statement that runs (§4).
- `Transactions/KvTransactionsManager.cs` — the commit-time invalidation and gate protocol.
- `Commands/Executor/CommandExecutor.cs` — DDL invalidation hooks and the `EVICT CACHE` handlers.
- `CamusDB/Program.cs` — constructs the singleton cache when enabled (or passes none when disabled).
- `Config/` — the `query_result_cache_*` knobs.
