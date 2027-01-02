# Query Result Cache — Concepts & Developer Guide

> **Audience:** operators enabling and tuning the cache, developers who want to understand what
> `{cache=…}` does and when it is safe, and engineers maintaining or extending the caching layer.
> **Scope:** how a `SELECT` opts into caching, how a result is served and published, and how writes
> and DDL invalidate entries on the same node. The guide also covers how the writes of other nodes evict
> entries, what TTL and strict validation add, the configuration knobs, and the current limitations.

> **Overview.** The query result cache is an **opt-in, per-node, in-memory** cache of fully
> materialized `SELECT` results. A query joins it with an inline hint —
> `SELECT * FROM orders {cache=recent_orders}` — and an identical later query (same statement, same
> bound values, same schema) can be served from memory. Storage is not read for such a query. The
> `SELECT` can have any shape: a join, a subquery, a derived table, a `WITH` query, a set operation or a
> read of a view. The entry is the result of the complete statement. The
> cache is **correct before it is fast**. A write on the same node hides all dependent entries before its
> commit request leaves the node, and removes them when it commits. This means that a same-node reader never sees
> stale data. In a cluster, a write on *another* node evicts the entries a short time after its commit, when
> this node applies the write. A per-entry TTL bounds the cases where that eviction is late or is not
> possible, and the opt-in `strict` mode checks each hit against the store. The cache is enabled by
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

- **Same-node writes are exact; writes of other nodes follow the replica.** The publish/commit ordering (§6)
  guarantees that no stale entry is served from the moment at which the rows of a write of this node can be
  readable. The same is true while the outcome of the commit is unknown. A write on another node evicts the
  entry when the replica of this node applies the write (§7). A hit can return the older rows until then. A node
  that has no replica of the table shows the write when the TTL of the entry expires. Each hit on a `strict`
  entry is first validated against live storage. Its rows are the ones that a live query gives at that moment.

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
- **schema deps** — the id, the schema version and the contents generation of each table that the plan and
  the row decoder relied on.

**Keyspace bucket** — the coarse unit of invalidation. A row bucket is `{dbId}:{tableId}|r`; an
index bucket is `{dbId}:{tableId}|i:{indexId}`. A modified KV key is mapped back to its bucket to
find affected entries. Buckets are deliberately coarse to keep the invalidation index small.

**Publish gate** — the small concurrency primitive that makes commit-vs-publish safe. For each table it knows the
writes that are in progress, the writes that ended while a cached statement ran, and the highest commit time (§6).

**Held entry** — an entry that a commit in progress makes stale. It stays in memory, and no reader gets it, until
the outcome of the commit is known (§6).

**Fence** — the check that refuses a publish when a write to a table that the statement read could be
missing from its rows. The statement takes the fence of a table at its first read of that table (§3).

**Watch** — a stream that the store sends to a node. It names each key that a commit changed, from any node,
in the order in which the replica of this node applies the commits (§7).

**T_cache** — the HLC snapshot timestamp at which a strict entry was computed. Strict validation
compares each dependency's `LastModified` against it.

**T_check** — the HLC timestamp at which strict validation reads the store. The node takes it from its clock after it
found the entry (§7.3).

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

In a cluster, the statement evicts on every node. The node that runs it evicts at once. The other nodes evict
when they apply a marker that the statement writes to the store. A marker expires after five minutes. A node
that has no watch on the markers (§7) keeps its entries until their TTL. The statement fails when it cannot
write the marker. Send it again in that case: a repeated eviction is harmless.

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
reports `bypass` with `previous-edition`. A query that names the new edition reads the shared catalog and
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
  return rows that are older than the token until this node applies the write, and for at most the TTL of the
  entry (§7).
- A hit with `strict` compares its entry with the store, at a time that is not before the token. It shows the same
  writes as a run that starts at that moment.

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
| `ageMs` | approximate age of the rows of a served entry in milliseconds, from the moment the statement took its snapshot (hits only) |
| `cacheEvictedBy` | which writes evict the served entry (hits only): `every-write`, or `local-writes` when a write of another node shows only after the TTL (§7) |

These fields are omitted entirely for a query that does not have a hint. Existing clients are not
affected.

The same six values are returned over gRPC, with the names in snake case (`cacheEvictedBy` is `evicted_by`).
There, they cannot be part of a response envelope, because the verdict is known only once the cursor has been
drained. They are sent as a trailing `CacheMetadata` message. On the unary `ExecuteQuery` stream, the message
is appended after the last row. On a batched `BatchExecute` query, it is carried on the `QueryComplete`
terminator. An absent message means the statement carried no hint, exactly as an absent `cacheStatus` does on
REST.

**Status meanings.**

- `hit` served stored rows.
- `miss` executed live and stored a fresh entry.
- `bypass` executed live and did not try to store an entry. The query was ineligible, a write was in
  flight, or a recent run of the same query met a limit.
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
- `cache-disabled`: the feature is off. The query was otherwise eligible.
- `previous-edition`: the query reads the previous edition of the schema during a
  [schema edition](schema-editions.md) migration.
- `in-flight-write`: a commit of this node makes the entry of the query stale, and its outcome is not known yet.
  Or a commit with unknown keys writes to a table of the query (§5). This reason also comes with
  `evicted-before-publish`, when a write that concerns the query committed while the query ran.
- `strict-validation-limit`: the check of the strict entry has more keys to read than
  `query_result_cache_strict_validation_max_keys` (§7.3).

A result that is refused for a limit is refused again at the next run. The node therefore remembers the reasons
`oversized-result`, `dependency-limit` and `strict-validation-limit` of a query for 30 seconds. In that time the
query reports `bypass` with the same reason. It then runs at the speed of a query with no hint. A change of a cache
setting clears this memory.

The following reasons come with `evicted-before-publish`.

- `oversized-result`: the result exceeded the per-entry row/byte cap, or the rows and the dependencies of the
  entry are larger than the complete cache.
- `dependency-limit`: there were too many dependencies to record completely, or a strict entry read more
  rows than it can name.
- `ttl-elapsed`: the rows were older than the TTL when the client had read the last one (§7.2). It comes only
  in a cluster, and not for a query with `strict`.
- `unrecorded-read`: the query read a table or an index and recorded no dependency on it (§4). A client
  request has a transaction of its own, so this reason in a response is a fault of the engine. Report it.

The reasons `join`, `derived-source`, `inner-hint` and `correlated-subquery` come from servers of an older
version, which did not cache those statements. A current server does not send them.

The metric `camus.query_cache.requests` counts each hinted query that ends with no error once, with its
status in the `result` label. `camus.query_cache.refusals` counts those with a reason, with the reason in the
`reason` label. The metrics of the watches are in §7. See
[standalone-performance-diagnostics.md](standalone-performance-diagnostics.md).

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
   - **Each hit:** compare the entry with the tables that step 1 opened (`CatalogDependencyCheck`). Each table
     must have the same schema version and contents, and each index that the entry read must still be readable
     (§5).
   - **Strict hit:** also validate against live storage (§7.3).

   An entry that fails its check is evicted, and the statement runs live. The final status is then
   `stale-revalidated`. Only the entry that was checked goes away: an entry that another reader stored in the
   meantime stays. On a database branch, a hit also asks for the protection of the rows that the branch
   inherits, as a read of the store does. When that protection is lost, the entry is not used and the live read
   gives its answer or its error.

   A hit returns rows that are new objects, and the arrays, `bytes` and `jsonb` values in them are copies. Code
   that embeds the engine can change them, and the entry and the other hits do not change.
   When the entry is held by a commit, or a recent run met a limit, the statement runs live and stores nothing
   (`bypass` with the reason of §2).
4. **Strict-without-snapshot guard.** A strict entry is meaningful only if `T_cache` is a real HLC
   snapshot. If the read has no snapshot, serve live rows and do not publish.
5. **Open the watches.** In a cluster, ask for the watch on each table that the statement names and for the
   watch on the eviction markers of the database (§7). An open watch costs nothing here. A refused one does
   not stop the statement.
6. **Take a new snapshot.** An autocommit statement moves its snapshot to the present time. The snapshot
   that it started with can be older than a commit that already ended, and the entry would be refused for
   that commit (§6).
7. **Fence the named tables.** Make the dependency collector (§4), and take the fence of each table that
   the statement names. If a write with unknown keys is in progress for one of them, serve live rows and do not
   publish (`bypass` with `in-flight-write`).
8. **Execute and collect.** Put the collector on the transaction of the statement, and bind, plan and
   execute the statement. The bind already runs the uncorrelated subqueries, so the collector is there
   before it. Each scan records what it reads. The first record of a table takes the fence of that table,
   if step 7 did not take it.
9. **Publish.** After the stream fully drains, attempt to store the entry through the publish gate.
   The gate compares the writes that are in progress, and those that ended after the fences, with the reads of
   the statement. If one of them can be missing from the rows, the entry is not stored (§6). A fence that found such
   a write in step 8 has the same effect. Row/byte/dependency caps also gate the store here. When an entry of the
   same key exists, the one with the newer snapshot stays.

A cancelled or faulted enumeration never publishes. The runner marks the drain complete only after
the last row, and publish is skipped otherwise. This is the *no partial publish* invariant.

**A statement that starts again.** With `transactional_ddl_enabled`, a `SELECT` that met a schema change
runs again from its bind. Each attempt does the steps above. An attempt that is dropped stores nothing,
also when it already read its last row, and it releases the callers that wait for it.

**Single-flight.** Between steps 4 and 5, concurrent requests for the same fingerprint share one execution. The
first caller is the owner and executes the rest of the sequence, and the others wait. The slot carries a
*completion signal only*, and rows are not passed through it. A waiter that wakes repeats step 3, as every other
reader does, because a write can evict the entry between the publish of the owner and that moment. The rows of the
owner would then be older than a committed write.

The following rules apply when the owner gives no entry.

- **The owner ended and stored nothing.** One waiter is the next owner, and the others wait for it.
- **The wait ran out** (`query_result_cache_singleflight_wait_ms`). One waiter takes the flight over, because the
  owner can be a cursor that nobody reads, and the others wait for it. When the first owner is only slow and stores
  its entry later, that entry wakes all waiters.
- **A caller waited for 4 times that value in total.** It executes on its own.

A query that is slower than this total therefore executes as often as it is asked for while there is no entry.

**First-touch fence.** The fence of a table marks the place of its first read in the order of the writes that the
gate knows. It also says whether a write above the read snapshot of the statement was already committed. The
following rules apply.

- **A scan records before it reads its first row.** A fence that is taken after a read can miss a write
  between the two.
- **A later read of the same table keeps the first fence.** Only the first fence is from before every
  read.
- **The fence is on the table, also for an index scan.** The gate keeps the writes under the row bucket of their
  table, also a write that has index keys only.
- **The fence belongs to the read.** A list of tables that is made before the run can miss a table that a
  nested query reads. The scan that reads the table always knows it. Step 7 is an early check of the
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
  schema dep. A strict entry also records the key of each fetched row as a point dep. An entry that is not
  strict needs no key, because each write to the table matches the row bucket.
- **Index scan / lookup / range / IN-list** records the index bucket as a range dep, along with the
  schema version. A strict entry also records the exact keys that each read asked for, so that its check does not
  read the complete index (§7.3). Each fetched row's key is recorded as a point dep. Both the index range *and* the
  row points matter. The index range catches phantom inserts and membership changes. The row point
  catches an update to a projected column that isn't part of the index.
- **Covering index scan** (`index-only=true` in `EXPLAIN`) reads no row. For an entry that is not strict,
  it records the index bucket and the schema version only, so an update of a column outside the index
  keeps the entry. For a strict entry it also records the key of each row that it returns, because strict
  validation finds a deleted row only through that key (§7).
- Rows that a residual filter later drops are recorded too. A row that doesn't match today could
  match after an update. This means that it is a real dependency.
- **Inner table of a semi or anti join** records its row bucket and the bucket of the index that the join can
  probe, along with its schema version. An inner row is recorded as a point
  dep when it passed the filter of the subquery, or when it gave an index probe its match. A row that the
  filter dropped is not recorded: a delete of it changes nothing, and the row bucket catches an update.
- **Large values** that a table stores outside its rows have no dep of their own. Each write of such a value also
  writes its row.
- **Correlated `EXISTS` over one table** that runs for each outer row reads the store without a plan
  (`ExistsSubqueryExecutor`). It records the same dependencies as a scan or an index scan, for each row that
  it reads. An outer row that gets the answer of an earlier run records nothing, because the earlier run is
  part of the same statement. A `NULL` outer value reads nothing: an equality with `NULL` is never true.

**Caps.** Point dependencies are capped per entry. When a table reaches the cap, the collector replaces all
point deps of that table with its row bucket. Each write to the table then evicts the entry, also a write to a
row that the statement did not read. The point deps of the other tables stay. A strict entry cannot use the row
bucket in this way, because the validation finds a deleted row only through its key (§7.3), so it is not
stored. If an entry exceeds the **total** dependency cap or the cap on range deps, it is not stored. The query
returns its rows, and an incomplete set is never stored. Missing coverage is never acceptable. Over-coverage is
acceptable.

---

## 5. Invalidation on the same node

Invalidation is driven from the transaction boundary. Batch writes and point writes are covered in
the same way.

**Row and index writes.** `KvTransactionsManager.CommitAsync` collects the transaction's modified
keys and derives their keyspace buckets. Before it sends the commit, it holds each entry whose dependency set
overlaps a modified key or bucket. A modified row key matches both a row-bucket range dep (via its bucket) and a
row point dep (exactly). After the commit it removes the held entries. A rolled-back transaction gives them
back, so it invalidates no entry. §6 has the complete order.

**Source of the modified keys.** The coordinator of the transaction holds the exact list. `CommitAsync`
closes the session before it sends the commit, and the answer carries that list. The close is sent once.
It gets no list when the node of the session is out of reach, or when an operation of the transaction does
not end in time. The commit then goes on without the list, and the cache holds every entry that read rows
or an index of a table that the transaction wrote to (`HoldByTables`). The transaction records a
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

**Dropped indexes.** The indexes of a table are not part of its schema version, so the fingerprint does not
change with them. No write goes to a dropped index, and an entry that depends on its bucket would never be
evicted. The check of each hit (§3) therefore requires that each index bucket of the entry belongs to an index
that is readable in the opened table. A drop takes the index out of that state on every node before the first
node stops the writes to it. An entry that passes the check depends on an index that received every write from
before the statement. The check also finds an entry that a statement stored after the eviction of the DDL.

The dependency index (`DependencyIndex`) maps buckets, point keys and `(database, table)` schema
keys to the entry ids that depend on them. Invalidation cost therefore scales with the touched
keyspaces and the overlapping entries. The total number of cached entries does not affect it. The
invalidation by table is the exception: it walks all buckets, and there is one for each table and index
that a cached result read.

---

## 6. The publish gate (commit-safe ordering)

Two races must be closed. A query can store an entry at the moment at which a write commits, so the entry
lacks the write. And a reader can get an old entry while the commit is on its way: the rows of the write are
readable before the node has the answer of the commit. `CommitCacheFence` and `CachePublishGate` close both.

**Write path** (in `CommitAsync`). Steps 1 and 2 are done *before* the commit request leaves the node.

1. Register the write in the gate, with its modified keys. From now on no result that the write concerns is stored.
2. Hold the entries that the write makes stale. A probe of a held entry finds nothing and reports `in-flight-write`,
   and the query runs live.
3. End the write by its outcome, as in the following table.

| Outcome | What it means | Action |
| --- | --- | --- |
| `Committed` | terminal success | end the write with its commit time, remove the held entries |
| `Errored` | the session of the transaction is gone, so nobody will learn the outcome; the write may have landed | same as `Committed`, with a new reading of the local clock as the commit time |
| `MustRetry` past the retry bound, a lost answer, or a cancellation/exception after a commit request went out | **no outcome yet** — the rows may be readable already, and the write may also land later | the entries stay held, and the write stays in progress, until a repeated commit, the follow-up of the node or a rollback finds the outcome |
| `Aborted`, a confirmed rollback, or any failure *before* the first commit request | definite non-commit | drop the write, give the held entries back |

An entry that two writes hold comes back after both of them ended with no commit. When nothing on the node
follows a transaction any more, its write counts as committed.

**Read path.** Take the fence of a table before its first read (`BeginRead`). After execution, publish **only**
through `TryPublish`. It compares the following writes with the reads of the statement:

- each write that is in progress, also one that began while the statement ran;
- each write that ended after the fence of its table.

A write concerns the statement when it has a key in a bucket that the statement scanned, or the key of a row that
the statement read. The eviction uses the same comparison. A write to other rows of the same table therefore does
not refuse the result of an index read, and every write to a table refuses the result of a full scan. The
comparison with the writes that the gate knows runs with no lock. Only the writes that begin during it are compared
under the lock, together with the store of the entry. A write that begins later finds the entry and holds it.

The result is also refused in the following cases:

- the keys of a write are not known, for example because the close of its session had no answer (§5);
- a write above the read snapshot of the statement was committed before the fence;
- more writes ended during the statement than the gate keeps (16,384 keys for each table).

A write with more than 1,024 keys is compared by its buckets only.

The gate keeps the keys of a finished write only while a cached statement on the table runs. It drops the state of a
table that nothing used for 10 minutes.

**The commit time rule.** An autocommit read chooses its snapshot `T` when it begins, before the
statement is bound and planned. The fence is taken later, at the first read of the table. A write can
commit above `T` and end between the two. It is then not after the fence, but the rows at `T` are from before the
write. The comparison of the commit time with `T` refuses that entry. The rule relies on two properties
of the store:

1. A read at `T` returns every commit at or below `T`. It waits for a transaction whose commit time is
   already fixed at or below `T`.
2. After a read at `T`, a write to a row or into a range that was read commits above `T`.

Both hold when the nodes have different clocks, so the rule also decides about a write that a watch reports
(§7). A refused entry costs one more miss. The node moves its
clock past each commit it finishes, so the next read has a snapshot above the commit.

The lock covers in-memory bookkeeping only. It is not held across a Kahuna commit, and not during the search for
the entries of a commit. False rejections are acceptable, for example when an unrelated row in the same bucket
changed. A stale entry that survives a committed write is not acceptable.

---

## 7. Writes on other nodes

The commit of another node does not run the protocol of §6 on this node. Three mechanisms cover it. Watches
evict the entries a short time after the commit. The TTL limits the age of the rows in every other case.
Strict validation checks each hit, for the queries that must not return older rows at all.

### 7.1 Watches

In a cluster, the first cached statement on a table opens a **watch** on that table in the local replica of the
store. The watch reports the key of each write that the replica applies: rows, index entries and large values,
from any node and any transaction. Kahuna, the store, sends the events from its own apply of the Raft log, so
the watch adds no traffic between nodes.

The node evicts an entry when a reported key matches one of its dependencies and the commit time of the write is
above the snapshot of the entry. An entry with a snapshot at or above the commit time already holds the write,
and stays. The same comparison refuses the result of a statement that still runs (§6).

**Promise.** An entry with `cacheEvictedBy: every-write` goes away when this node applies the write. The time
from the commit to the eviction is the **apply delay**. It has two parts: the replication of the log entry, and, for
a transaction that commits on more than one partition, the settle message that turns its prepared writes into
committed ones. With three nodes in one process the delay was 5 to 6 milliseconds at the median, and 9 to 28
milliseconds at the 99th percentile. A network between the nodes adds its latency. When a settle message is lost,
the store sends it again after 25 milliseconds to 1.2 seconds, and the leader of the partition also looks for such
writes every 5 seconds. `camus.query_cache.watch.delay` measures the delay on a running node.

**Time of the opening.** The watch reports only the writes that the replica applies after the registration. The
store says at which time an older write can have committed at the latest. This time can be ahead of the clock of
the node. A statement with a snapshot below it does not store its result.

**Limits.** A hit can return rows that are older than a committed write of another node in the following cases:

- during the apply delay;
- while the node is cut off from the cluster, or its replica falls behind. The eviction comes when the replica
  applies the write;
- for a short time after the store moves the replica of the table to another node. The watch ends when this node
  learns of the move;
- when the entry has `cacheEvictedBy: local-writes`, because no watch was open.

The TTL ends each of these cases, because it counts from the snapshot of the rows (§7.2). A query that cannot accept
them needs `strict`.

**Entries with no watch.** A node can watch only the partitions that it hosts. With a replication factor below
the number of nodes, some nodes host no replica of a table. The store also accepts at most 65,536 watches on a
node, and an opening ends after `query_result_cache_watch_open_timeout_ms`. In each case the statement still
stores its result. A write of this node evicts the entry, and a write of another node shows after the TTL. The
node asks for the watch again after a pause that grows from 100 milliseconds to 10 seconds. A miss asks, and so
does a hit on an entry with no watch. A hit does not wait for the answer. When the watch opens, all entries of
the table go away, so each later entry has the full promise.

**End of a watch.** The store ends a watch when it cannot prove that it reported every write: the reader was too
slow, a snapshot replaced the state of the partition, a range was split or merged, or the node stops. The node
then evicts every entry of the table and refuses the statements that run. The next miss opens a new watch.

**Cost.** A node that runs no cached statement opens no watch. There is one watch for each table that a cached
result read, and one for the eviction markers of its database. A watch that no entry needs closes after
`query_result_cache_watch_idle_close_ms`. The events carry keys and no values, and one background task for each
watch reads them. A commit does not wait for a watch.

**`EVICT CACHE`.** The statement writes a marker key under `{dbId}/meta/cacheevict:`, and the watch on that
prefix evicts the family on the other nodes. A marker evicts every entry of its family, whatever its snapshot.
The commit time of a marker is not comparable with a snapshot, because no statement reads the marker key.

**Metrics.** The `watch` label is `table` or `evict-marker`.

| Metric | Meaning |
|--------|---------|
| `camus.query_cache.watches` | watches that are open now |
| `camus.query_cache.watch.refusals` | refused openings, by `answer`. `DoesNotExist` means that the node hosts no replica |
| `camus.query_cache.watch.closes` | ended watches, by `reason`. `Overflow` means that the reader was too slow |
| `camus.query_cache.watch.events` | reported writes |
| `camus.query_cache.watch.evictions` | entries that the reported writes evicted |
| `camus.query_cache.watch.delay` | milliseconds from a commit to the end of its eviction on this node. The reader applies the events in batches, and each batch gives one value, for its oldest write |
| `camus.query_cache.watch.unknown_keys` | reported keys of a form that the cache does not know. Each one evicts the table. A value above zero is a fault of the engine. Report it |

### 7.2 TTL

Each entry has an expiry (the per-hint `ttl`, or the configured default). Expiry is
checked on probe, where an expired entry misses and is removed. A background sweep also drops
expired entries periodically. They do not remain in memory.

The moment at which the time starts depends on who can write.

- **In a cluster** the time starts when the statement took its snapshot, with a watch and with none. The rows of a hit
  are therefore never older than the TTL, also when the node is cut off and its watches report nothing. The run of the
  query and a client that reads its rows slowly use a part of the TTL. When the TTL is over before the last row, the
  result is not stored, with the reason `ttl-elapsed`. Give a slow query a `ttl` that is well above its run time.
- **On a single node, and for a `strict` entry**, the time starts when the entry is stored. Every write evicts the
  entry, or each hit checks it, so the TTL only limits how long the entry stays in memory.

### 7.3 Strict validation

A `strict` entry is validated against live storage on each hit before its
rows are served (`StrictValidator`), after the check of its schema and index deps that each hit has (§3). The
checks are made in the following order.

1. **Rows** — read the key of each row of the entry, in batches of 512. Absent (deleted) or
   `LastModified` newer than `T_cache` (updated) means stale.
2. **Index reads** — read the keys that the statement asked each index for: one key, the keys of one value, or a
   range. Any key with `LastModified` newer than `T_cache` means a new or changed index entry. The first 16 keys of
   each interval come in batches, and a scan reads the rest of a longer interval. An entry with more than 512
   intervals checks the indexes that it has no intervals for as a whole.
3. **Scanned tables** — scan the rows of a table that the statement scanned. The scan shows new and changed rows, and
   the rows of the entry that are missing, so step 1 leaves the rows of this table out.

**One read time.** All reads of a check use the same timestamp, `T_check`. The node takes it from its clock after it
found the entry, in the same way as a live query takes its snapshot. The check therefore compares the entry with one
state of the store. Reads of the latest values cannot do that. A row that is added and deleted between two such reads
leaves no trace, and the check could accept a result that was wrong during the whole check. A write that commits after
`T_check` is later than the hit, as it is later than a live query that started at that moment. A read at `T_check` waits
for a commit that is in progress, and it does not wait for a transaction that is open.

The check **fails closed**: when it cannot confirm a key, the entry is stale and the query is re-executed. A failed
check evicts the entry. The next probe then doesn't check a known-stale one.

**Cost.** The check of a lookup or an index range costs two small reads, whatever the size of the table. The check of
a full scan reads the complete table, as the query itself, so `strict` saves only the work above the scan. The
following times are from one node in one process with a table of 20,000 rows. No read crosses a network there. A hit
with no `strict` takes about 5 µs.

| Query | No cache | `strict` hit |
| --- | --- | --- |
| one row by its primary key | 6 µs | 13 µs |
| 10 rows by an index value | 22 µs | 23 µs |

`strict` pays for a query that does much work on few keys, for example a join, an aggregate or a sort over an index
range. It does not pay for a simple lookup.

**Key limit.** The check reads at most `query_result_cache_strict_validation_max_keys` keys. Each key that the store
returns counts, and a read of an index that finds nothing counts as one key. An entry that names more keys than the
limit is refused before the first read. Each later read asks only for the keys that are left. A scan can read up to
one page of 256 keys above the limit, because it needs one more key to see that there are more. For an entry above
the limit the query reports `bypass` with `strict-validation-limit`, runs live, and does not try again for 30 seconds (§2).

Note the following two correctness details.

- **Physical deletes need point deps.** A deleted row's key is gone, and a range scan can't see it.
  Only the row's point dependency catches the delete. For this reason, a strict entry that read more rows
  than the point-dep cap is **not stored at all**. The rows of the inner table of a semi or anti
  join count toward the same cap, and so do the rows that a covering index scan returns.
- **Strict needs a snapshot.** If the autocommit read does not have a pinned HLC snapshot, `T_cache`
  would be meaningless. The `LastModified` comparisons would then fail. Such strict entries are not
  published. The query serves live rows.

On a database branch, a strict entry with a row that the branch inherits is never valid, because the row is not among
the keys of the branch. Such a query runs live each time.

Strict validation is an opt-in correctness mode for reads that must show every write of another node. Do not use it
as a general performance path.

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
  never encode the same way. The same is true of `NULL` and an object id. An array also has the type of its
  elements, because an empty array has no element that shows it.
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

The cache is **on by default**. It has no effect until a query opts in with a `{cache=…}` hint. The knobs are
set in the same `config.yml` the rest of the server reads. All knobs except `query_result_cache_enabled` and
`query_result_cache_cluster_eviction_enabled` can also change on a running node with `SET CLUSTER SETTING`
(see `docs/runtime-cluster-settings.md`). These two need a restart: a disabled node builds no cache at all,
and the reader of the watches is built with the engine. Each kind of knob picks up a live change in a
different way.

- **`default_ttl_ms`** governs entries published after the change. An entry retains the expiry it
  was stamped with. Lowering the TTL does not shorten entries already resident.
- **`max_entries` / `max_bytes`** trim the resident population down to the new cap at once
  (least recently used first), and govern later publishes. A publish that runs at the same time uses the new
  cap.
- **`sweep_interval_ms`** re-arms the background sweep timer at the new interval.
- **`watch_idle_close_ms` and `watch_open_timeout_ms`** apply to the next sweep and to the next opening.
- The per-entry caps, dependency caps, single-flight wait and strict-validation budget are read
  per query. The next query uses the new value.

| Key | Default | Meaning |
|-----|---------|---------|
| `query_result_cache_enabled` | `true` | Master switch. When off, hints are reported as `bypass` / `cache-disabled` and no cache/gate work is done. Turn off to eliminate all cache memory and the small per-write gate bookkeeping on deployments that do not use `{cache=…}`. |
| `query_result_cache_default_ttl_ms` | `5000` | TTL for entries whose hint does not set `ttl`. In a cluster it counts from the snapshot of the query, so a query that takes longer is not stored (§7.2). |
| `query_result_cache_max_entries` | `1024` | Entry count cap (LRU eviction beyond it). |
| `query_result_cache_max_bytes` | `67108864` | Total byte budget across all entries (64 MiB). An estimate of the rows and the dependencies of each entry counts. |
| `query_result_cache_max_entry_bytes` | `1048576` | Per-entry byte cap (1 MiB) for the rows; larger results are not stored. |
| `query_result_cache_max_entry_rows` | `10000` | Per-entry row cap; larger results are not stored. |
| `query_result_cache_max_deps` | `4096` | Total dependency cap per entry; exceeding it bypasses publish. |
| `query_result_cache_max_point_deps` | `2048` | Point-dep cap per entry. A table that reaches it is covered by its row bucket (§4), and a strict entry is not stored. |
| `query_result_cache_max_ranges` | `256` | Range-dep cap per entry. |
| `query_result_cache_singleflight_wait_ms` | `250` | How long a concurrent miss of the same fingerprint waits for one run of another caller. It waits 4 times this value in total before it executes on its own (§3, *Single-flight*). |
| `query_result_cache_strict_validation_max_keys` | `10000` | The most keys that the check of one strict entry reads. An index read that finds nothing counts as one key. A query above the limit runs with no cache (§7.3). |
| `query_result_cache_sweep_interval_ms` | `10000` | Interval of the background sweep, which drops expired entries and closes idle watches. |
| `query_result_cache_cluster_eviction_enabled` | `true` | In a cluster, evict the entries that a write of another node makes stale (§7.1). When off, such a write shows after the TTL. A standalone node ignores it. |
| `query_result_cache_watch_idle_close_ms` | `60000` | How long a watch stays open after the last statement or entry that needs it. |
| `query_result_cache_watch_open_timeout_ms` | `1000` | How long a cached statement waits for a watch to open. After it, the statement stores its result with no watch. |

Any cap breach fails safe. The query returns correct live rows, and the cache either does not store
the entry or evicts other entries to make room. It never stores an incomplete or oversized entry. An entry that
is larger than the complete cache evicts no other entry.

**Operator guidance.** The cache is on by default but inert until a query opts in. Add a `{cache=…}` hint to
read-heavy, frequently-repeated, parameterized queries where the data changes far less often than it is read.
A query that does not have a hint is not cached. In a cluster, note that each node caches independently. A
write on one node reaches the entries of the others after the apply delay (§7.1), so a longer TTL costs little
freshness while the watches are open. Look at `cacheEvictedBy` and at `camus.query_cache.watch.refusals`
before you raise it: an entry with `local-writes` can lag by the complete TTL. Use `{cache=…, strict}` on the
specific queries that must not lag at all, at the cost of a check for each hit (§7.3). Size `max_bytes` /
`max_entries` to the working set you want resident. Oversized results won't be cached. If a deployment does
not use hints and you want to shave the small per-write gate bookkeeping, set `query_result_cache_enabled:
false`.

---

## 10. Limitations and non-goals

- **Single-node L1 only.** Each node has its own entries. The nodes share no entry, and no entry survives a
  restart.
- **Eviction by other nodes is asynchronous.** A client that writes on one node and reads on another can get
  the older rows for the apply delay (§7.1). `strict` is the mode with no such delay.
- **No watch without a replica.** A node that hosts no replica of a table does not see the writes of other
  nodes to it before the TTL.
- **The complete statement is the unit.** A subquery, a `WITH` query or a view is not stored alone, so two
  different statements that share a part share no entry.
- **A miss runs on one node.** A hinted statement sends no fragment of its work to another node.
- **Autocommit reads only.** Explicit transactions (including `READ ONLY`) always read live storage.
- **Deterministic reads only.** Wall-clock time and session state are not part of the key. A statement
  that reads them with a built-in function bypasses the cache. An extension function that depends on
  such an input must be declared volatile, or the cache keeps a single evaluation of it.
- **Write paths do not read the cache.** `UPDATE`/`DELETE … WHERE` evaluate against live storage.

Possible future directions include a watch on a partition that the node does not host. A scan of the store that
returns keys and no values would make the check of a strict full scan cheaper. A shared or persistent second tier is
another option. None of these change the correctness contract above.

---

## 11. Where the code lives

The core types are in `CamusDB.Core/Cache/`.

- `IQueryResultCache` / `QueryResultCache` / `NullQueryResultCache` — the cache contract, the
  in-memory implementation (LRU, byte accounting, TTL sweep, secondary indexes), and the
  disabled-state stand-in used by tests.
- `CachePublishGate` / `CacheGenerationToken` / `CacheWrite` — the order of writes and statements, and the comparison
  of a write with the reads of a statement (§6).
- `CommitCacheFence` — the write path of one transaction: registers its write, holds the entries, and ends both by
  the outcome (§6).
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
- `CatalogDependencyCheck` — compares each hit with the tables that the statement opened (§3).
- `StrictValidator` / `KeyInterval` — per-hit validation of strict entries against live storage (§7.3).
- `CachedRows` — makes the copies that an entry holds and that a hit returns (§3).
- `Cluster/WatchEvictionSubscriber` — opens, shares and closes the watches of a node in a cluster (§7.1).
- `Cluster/CacheWatch` — one watch: its states, its reader and its effect on the gate. `Cluster/TableWatch` and
  `Cluster/EvictionMarkerWatch` say what an event evicts.
- `Cluster/CacheEvictionMarker` — the marker that `EVICT CACHE` writes.
- `Cluster/ICacheWatchSource` / `Cluster/KahunaCacheWatchSource` — the boundary to the store, which a test
  replaces to control the events.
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
- `Storage/Kv/KvIndexAccessor.cs` — records the keys that each index read asks for (§7.3).
- `Transactions/KvTransaction.cs` — carries the collector of the cached statement that runs (§4), and the fence of a
  commit that has no outcome yet (§6).
- `Transactions/KvTransactionsManager.cs` — the commit-time invalidation and gate protocol.
- `Commands/Executor/CommandExecutor.cs` — DDL invalidation hooks, and the start and stop of the watches.
- `Commands/Executor/Controllers/DML/NonQueryStatementDispatcher.cs` — the `EVICT CACHE` handlers.
- `CamusDB/Program.cs` — constructs the singleton cache when enabled (or passes none when disabled).
- `Config/` — the `query_result_cache_*` knobs.
