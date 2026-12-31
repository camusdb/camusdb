# Distributed Schema — Architecture & Developer Guide

> **Audience:** engineers maintaining or extending CamusDB's catalog/DDL layer.
> **Scope:** how schema (tables, columns, indexes) is changed, replicated, persisted,
> versioned, and made visible across a cluster.

> **Overview.** The cluster DDL path is end-to-end: production follower→leader forwarding
> over HTTP with idempotent dedup, a resumable staged online-schema **coordinator** that
> drives `AddColumn`/`AddIndex` through `DeleteOnly → WriteOnly → Public` with an ack gate
> between steps and crash-resumable backfill, index DDL replicated through the schema log
> with indexes owned by `TableSchema`, and an ack-gate membership set sourced from live Raft
> membership. Known limitations and future-work items are collected in §13.

---

## 1. Mental model

CamusDB embeds **Kahuna** (a transactional KV store), and Kahuna embeds **Kommander**
(a Raft implementation). The schema of a database is treated as a **replicated state
machine**:

- **Source of truth = the committed Kommander log.** Each DDL operation is a
  `SchemaChangeLogEntry` (a *delta*) replicated through Raft on a dedicated partition.
  Every node applies the committed deltas **in order**, so every node converges on the
  same schema.
- **The persisted KV blobs are a checkpoint.** They let a node rebuild
  its in-memory schema on open without replaying the entire log. They are written *as a
  side effect* of applying a delta.
- **Schema is versioned with a monotonic counter** (`Schema.SchemaVersion` per database,
  `TableSchema.Version` per table). Versions are how readers, writers, and the replication
  layer reason about "which schema" a piece of data or a transaction belongs to.

Two consequences of this model matter before you read the code:

1. **DDL is a `FromVersion -> ToVersion` step.** An entry is only valid if
   the node is currently at `FromVersion`. This makes apply idempotent and ordered.
2. **Renames and online column/index changes are *metadata-only*** because row bytes are
   keyed and serialized *positionally by immutable IDs*, not by names (see §7). Renaming a
   column never rewrites a single row.

### 1.1 Key concepts & vocabulary

These five ideas explain the subsystem; the rest of the document is detail.

**Consensus.** A cluster has many nodes that can fail, restart, or be slow, yet they must all
agree on *what the schema is and in what order it changed*. Kommander (Raft) provides this: a
change is **proposed** to a leader, replicated to followers, and **committed** only once a
**majority (quorum)** of nodes have durably stored it. A committed entry can never be lost or
reordered. We put every schema change for a database into one ordered Raft log (one partition,
§5.1), so "the committed log" *is* the authoritative, agreed-upon history of the schema. 

**Replicated state machine.** Each node starts from the same empty schema and applies the same
committed deltas in the same order, so each node deterministically arrives at the same schema.
Each node *recomputes* the schema by replaying the agreed log; nodes never copy it from each
other. (The persisted KV blob is only a cached snapshot so a restarting node doesn't have
to replay from the beginning.)

**Acknowledgement (ack).** Commit in Raft means "a majority has stored the delta". Some nodes
may not have *applied* it to their in-memory schema yet. An **ack** is a node reporting *"I
have applied schema version N."* We track acks because two things depend on knowing every node
has caught up, and a majority is not enough for them:

- *Safety of the next step.* We never want three different schema versions live at once (a
  reader could be on N-1 while a writer is already on N+1 — an unbounded spread is impossible to
  reason about). So before proposing the move to version N+1, we **wait until every live node
  has acked N** (the two-version invariant, §6.2). Acks are the gate that enforces this.
- *Honest completion.* When a `CREATE TABLE`/`ALTER` call returns to the client, we want it to
  mean "this change is in effect everywhere". Waiting for all live acks before returning gives
  that guarantee. A majority commit alone means "every node will get it eventually".

**Convergence.** The cluster has *converged* on version N when every live node has applied N and
acked it — i.e. all nodes show the same schema. Because of the ack gate, CamusDB's DDL is
*synchronously* convergent at each step: a step does not start until the previous one has
converged. (Tests assert this directly with `WaitForSchemaConvergenceAsync`.) A node that was
offline during some changes converges on rejoin by replaying the missed committed log entries.

**Coordinator.** A safe online schema change is a *sequence* of small
deltas (e.g. add a column as invisible, then make it writable, backfill existing rows, then make
it readable), with a convergence gate between each. Something has to **own** that multi-step
sequence: emit the next delta only after the previous one has converged, run the backfill at the
right moment, and **survive a leader change** so a half-finished change is carried
to completion rather than left stuck. That owner is the `SchemaChangeCoordinator` (§8.2). It runs
on the schema leader, records its progress durably, and resumes on whichever node becomes leader
next.

Putting it together: **consensus** agrees on each individual delta; **acks** tell us when a delta
has **converged** to every node; the **coordinator** chains convergent deltas into a complete,
crash-safe online schema change.

---

## 2. Component map

| Layer | Type | Responsibility |
|---|---|---|
| SQL / executor | `CommandExecutor` | Entry point for DDL & DML. Owns the DDL transaction, schema-version *pinning*, follower→leader *forwarding*, and the cluster add-column/add-index entry points that drive the coordinator. |
| Online-schema driver | `SchemaChangeCoordinator` | Drives a column or index element through the staged `SetElementState` sequence one adjacent transition at a time, gating each step on the cluster ack, running backfill before `Public`, and persisting its job for leader-change resume. |
| Catalog | `CatalogsManager` | The stable entry point. Delegates only — see the table below for what actually does the work. Still the type every caller holds, so the `Replicate*` primitives the coordinator composes (`ReplicateAddColumnInStateAsync`, `ReplicateAddIndexInStateAsync`, `ReplicateElementStateAsync`, `ReplicateDropIndexAsync`) are reached through it. |

### Inside the catalog package

`CatalogsManager` is a facade. The work is divided by responsibility:

| Directory | Type | Owns |
|---|---|---|
| `Catalogs/` | `RelationCatalog` | create / alter / drop / rename / relink / truncate a relation |
| `Catalogs/` | `ViewCatalog` | views and materialized-view state |
| `Catalogs/` | `TableCommentWriter` | COMMENT ON, single-node path |
| `Catalogs/Replication/` | `SchemaChangeEntryFactory` | builds every `SchemaChangeLogEntry`; nothing else constructs one |
| `Catalogs/Replication/` | `SchemaChangePublisher` | the Raft round-trip, the apply wait, and both ack gates |
| `Catalogs/Replication/` | `SchemaElementReplicator` | column, index, constraint, settings and comment deltas |
| `Catalogs/Apply/` | `SchemaDeltaApplier` and six siblings | applies a committed delta to in-memory schema |
| `Catalogs/Meta/` | `MetaKeys`, `MetaKeyWriter`, `SchemaMetaStore` | key construction and KV input/output |
| `Catalogs/Meta/` | `SchemaLoader`, `SchemaHistoryStore` | the open path and lazy schema history |
| `Catalogs/Meta/` | `SchemaCheckpointWriter` | the durable checkpoint after a commit |
| `Catalogs/Meta/` | `OrphanTableStore`, `CoordinatorJobStore`, `MaterializedViewRefreshJobStore`, `ContentsRetirementStore`, `BranchMetaCopier` | the per-object record families |

**No type under `Catalogs/Apply/` takes an `IKahuna` or a `KvTransaction`.** Apply runs inside the
schema partition's commit pipeline on every node, and a KV write from there re-enters the same
partition and deadlocks it. The separation used to be a comment. The compiler now
enforces it.

| Replication glue | `SchemaReplicator` | Bridges Kahuna's apply/restore callbacks to `CatalogsManager`. Applies committed deltas in-memory (never persists from the callback), records acks, evicts cached `TableDescriptor`s, and registers the coordinator-resume leader callback. |
| KV / consensus | `EmbeddedKahuna` | Routes schema deltas to a Raft partition, replicates+commits them, fans them out to local subscribers, tracks per-node acks, sources live membership from Raft, and fires `OnLeaderChanged` for coordinator resume. |
| Liveness | `SchemaAckTracker` | Per-database, per-node `{version, lastSeen}` map; powers the two-version invariant gate. The live set comes from Raft membership; an optional finite lease expires silent members. |
| Forwarding | `ISchemaDdlForwarder` / `HttpSchemaDdlForwarder`, `SchemaDdlForwardController`, `DdlOperationIdCache` | Ship a DDL *ticket* from a follower to the schema leader over HTTP, re-execute it as leader, and dedup retries by a stable operation id. |
| Models | `SchemaChangeLogEntry`, `SchemaOp`, `SchemaElementState`, `SchemaElementKind`, `TableSchema`, `TableColumnSchema`, `TableIndexSchema`, `PersistedCoordinatorJob`, `DatabaseIndexObject` | The serialized delta, the operation kinds, the online-state enum, the column/index discriminator, the in-memory/persisted shapes, and the durable coordinator job. |
| Storage | `RowEncoder`, `KvTableStore` | Positional row encode/decode with element-state visibility; row/index scans; idempotent index backfill writes (`PutIndexEntriesBatch(backfillMode:)`). |
| Transactions | `KvTransaction`, `KvTransactionsManager` | Carry schema-version *pins* and validate them at commit; lock/modified tracking is lock-guarded for concurrent use. |
| Test harness | `InProcessSchemaCluster`, `FaultInjectingCommunication` | N distinct in-process nodes with real Raft, ack-based convergence await, and pause/kill/force-leader fault injection. |

### Single-node vs cluster: the `isClusterMode` flag

`isClusterMode` on `CommandExecutor` (and threaded into `DatabaseOpener`) says whether the process is
a member of a cluster.

- **Most DDL is replicated in both modes.** The delta is validated locally, then proposed through
  Raft, and the in-memory mutation happens later, in the **apply callback**, on every node. A
  standalone node is the only member of its own schema log, so the proposal is one local round.
  Tables, columns, indexes, foreign keys, `ADD CHECK` and `SET NOT NULL` go this way, and the staged
  ones through the same coordinator (§8.2).
- **A few metadata changes are applied in place on a standalone node** (`isClusterMode == false`):
  `DROP CONSTRAINT` of a CHECK, `DROP NOT NULL`, `SET STORAGE` and comments. They change the
  in-memory table under `Schema.Semaphore` and persist it in a DDL transaction, with no delta. They
  hold the DDL gate (§4.1) from the open of the table to the commit, so no staged change persists
  the same table beside them.

When reading the code, always note which path you are in. The replicated path deliberately does
**not** mutate `database.Schema` inline; it only validates and proposes.

---

## 3. The schema-change delta (`SchemaChangeLogEntry`)

```csharp
class SchemaChangeLogEntry {
    HLCTimestamp Ts;       // hybrid logical clock stamp (from the DDL transaction)
    string Database;       // which database this delta belongs to
    long FromVersion;      // schema version this delta expects to apply onto
    long ToVersion;        // == FromVersion + 1
    SchemaOp Op;           // CreateTable | DropTable | AddColumn | DropColumn |
                           // AddIndex | DropIndex | SetElementState
    byte[] Payload;        // op-specific, UTF-8 JSON (e.g. SchemaCreateTablePayload); read
                           // through GetPayload<T>(), never parsed directly — see §3.1
}
```

Key properties:

- **Deterministic IDs are baked into the entry at creation time** (`CreateTableEntry`,
  `AlterTableEntry`). The leader generates the table/column ID *once*, puts it in the
  payload, and every node uses that same ID when applying. IDs must never be regenerated
  during apply, or nodes would diverge.
- `FromVersion`/`ToVersion` are always adjacent (`+1`). The log is a strict chain.
- The entry is the unit of replication and the unit of idempotency.

`SchemaOp` includes `AddIndex`/`DropIndex` and `SetElementState` (the online-state advance
used for both columns and indexes). Index DDL **is** routed through this log; the replicated
source of truth for indexes is `TableSchema.Indexes`, persisted per-object alongside columns.
A cluster `ADD INDEX` is driven by the coordinator as a staged
`AddIndex(DeleteOnly) → SetElementState(WriteOnly) → [backfill] → SetElementState(Public)`
sequence — see §7.3 and §8.2.

`SchemaOp.AddForeignKey` adds a foreign key to its child table in the `WriteOnly` state. There is
no drop op: a DROP CONSTRAINT is `SetElementState(Absent)` with the foreign-key element kind. See
§8.3.

### 3.1 How an entry is written on the wire

An entry is replicated as a fixed header followed by the entry itself as UTF-8 JSON. The one place
that writes and reads these bytes is `SchemaChangeLogEntryCodec`:

```text
[0]        0x01                    framed format, version 1
[1]        database-id length      1 byte, so at most 255 UTF-8 bytes
[2..]      database id             UTF-8
           from-version            int64, little-endian
           to-version              int64, little-endian
           body                    the whole SchemaChangeLogEntry as UTF-8 JSON
```

The header repeats three fields that are also in the body, on purpose. Every
open database subscribes to its own schema-log partition, several databases can hash to the same
partition, and the node that proposed a change is delivered its own entry **twice** — once through
the replication callback and once through the local apply that lets the proposer observe its change
before the statement returns (§5.2). A subscriber therefore drops far more entries than it applies.
Reading the header answers both reasons to drop one — *not my database*, and *already applied* —
without deserializing anything and without allocating.

The versions alone cannot decide "already applied". A re-delivery of the entry that
produced the current version and a *different* entry claiming that same target version carry
identical from/to versions; the first must be dropped and the second must fail loudly as an
out-of-order change (§6.1). So `ApplyAsync` also compares a 64-bit digest of the entry bytes against
the digest of the delta the node last applied. Same digest means the same delta, and nothing else is
ever dropped from the header. `RestoreAsync` needs no digest: replay delivers the committed tail in
order, and it already treats every entry at or below the current version as done.

**The pre-framing form.** Entries written before this format are the entry as UTF-16 JSON, with a
payload that is itself UTF-16 JSON nested inside as base64. They begin `0x7B 0x00` — `{` in UTF-16 LE
— so a first byte of `0x01` cannot be one of them and the decoder branches on that byte alone. Both
forms decode, and a decoded entry remembers which form it came from so its payload is read with the
matching reader. The old form disappears from a cluster when log compaction retires those entries;
nothing rewrites them.

**Upgrade constraint: every node in a cluster must run the same build.** A build without this codec
cannot read a framed entry — it fails with a JSON error and Kommander raises a replication error.
That is deliberate. The log type string is unchanged, so an old node fails loudly instead of
filtering the entry out by type and silently falling behind. There is no dual-write mode.

### 3.2 Schema ops that an older build does not know

A node applies the schema log in order. An entry whose `SchemaOp` its build does not define fails with
"Unknown schema operation", and the node applies no later entry of that database until it is upgraded.
A change that only a newer build knows therefore stops every later schema change on each older node of
a cluster in a rolling upgrade.

`SchemaOpsPeerGate` refuses such a change before it is proposed. The node that runs the statement asks
each roster peer for the highest `SchemaOp` its build knows (`ISchemaOpsPeerProbe`,
`POST /internal/schema-ddl/schema-ops`), in parallel with a 2-second timeout:

| Answer | Meaning | Effect |
| --- | --- | --- |
| `{"status":"ok","highestSchemaOp":N}` | the build knows ops up to `N` | refused when `N` is below the op |
| HTTP 404 | a build before the endpoint | refused |
| no answer, or another status | the peer is down, cut off or starting | skipped |

The refusal is `NodeBuildTooOld` (`CADB0856`) and names the peers. A skipped peer that comes back on an
older build stops at the entry. The guarded ops are in `SchemaChangePublisher.RequiresEveryLiveNode`,
so the statement waits for that peer and fails with a timeout when the peer does not apply the entry. The
entry is committed then, and the other nodes applied it.

The gate guards the ops in `SchemaOpsPeerGate.IsGuarded`:

| Ops | Statements |
| --- | --- |
| `CreateProcedure`, `ReplaceProcedure`, `DropProcedure`, `SetProcedureOwner` | `CREATE [OR REPLACE] PROCEDURE … LANGUAGE csharp`, `DROP PROCEDURE` and `ALTER PROCEDURE … OWNER TO` of an inline procedure |
| `SetExtensionPublicExecute`, `SetFunctionPublicExecute`, `SetProcedurePublicExecute` | `GRANT` and `REVOKE EXECUTE` for `PUBLIC` |

Each statement that proposes one calls the gate before it takes a lock. A transaction's change set
reaches the log at `COMMIT`, so `ChangeSetCommitter.PrepareAsync` asks again for the guarded ops among
its deltas before it stages anything (§9.2).

**Adding a schema op.** Add the op to `IsGuarded` and call `RequirePeersKnowAsync` from its statement.
`IsGuarded` covers the `COMMIT` check and the strict acknowledgement. The statement check needs the call.
`TestSchemaOpsPeerGate` fails for an op above the highest op of the latest release that is neither guarded
nor an edition op.

`BEGIN EDITION` uses the strict form, `SchemaOpsPeerGate.RequireEveryPeerKnowsAsync`, for the edition
ops (up to `ForgetEditions`, which takes old finished editions out of `SHOW EDITIONS`). It also refuses with `CADB0856` while a peer does not answer, because
that peer can run any build. A migration stays live for a long time, and an older node that comes back
during it stops at the first edition entry. The check runs at the statement and again at the `COMMIT`
of the edition block. A node that is down therefore blocks `BEGIN EDITION` until it comes back or
leaves the roster.

`SetElementState` carries a `SchemaElementKind { Column, Index, ForeignKey }` discriminator
(`SchemaElementStatePayload.ElementKind`, default `Column` so legacy entries deserialize
correctly). The same delta type therefore advances any kind; the apply path branches on
the discriminator. A foreign key is found by its constraint name on the named table (§8.3).

---

## 4. The write path (proposing a DDL change)

This is the cluster path (`isClusterMode == true`). A standalone node runs the same steps with no
forward. Entry point: `CommandExecutor.AlterTable / CreateTable / DropTable / AlterIndex`.

```
┌─────────────────────────────────────────────────────────────────────────┐
│ CommandExecutor.AlterTable(ticket)                                        │
│                                                                           │
│  1. TryForwardAlterTableAsync(database, ticket)                           │
│       └─ if this node is NOT the schema leader → forward to leader        │
│          over the production forwarder, await the forwarded apply, return │
│                                                                           │
│  2. ExecuteDdlInTransaction(database, tx => ...Alter..., tableNames: …)   │
│       ├─ enter database.DdlGate for the tables the statement names (§4.1) │
│       │    = take the DDL semaphore, after any staged change in progress  │
│       │      on one of those tables has finished                          │
│       ├─ begin KvTransaction                                              │
│       ├─ run the action (→ CatalogsManager.AlterTableReplicatedAsync)     │
│       ├─ commit; on exception: rollback + run onAbort compensation        │
│       └─ release the semaphore                                            │
└─────────────────────────────────────────────────────────────────────────┘
```

Inside `CatalogsManager.AlterTableReplicatedAsync`:

```
 a. Under Schema.Semaphore:
      entry = AlterTableEntry(...)         // assigns FromVersion = current, ToVersion = +1
      ValidateSchemaDelta(schema, entry)   // dry-run apply on a CLONE; throws if invalid
 b. ReplicateAndWaitLocalApplyAsync(database, entry)
 c. return GetTableSchema(...)             // read back the now-applied schema
```

`ReplicateAndWaitLocalApplyAsync` is the heart of the protocol:

```
 1. WaitForPreviousVersionAcksAsync(entry.FromVersion)      ← TWO-VERSION GATE (§6)
        every live node must have applied FromVersion before we propose

 2. ReplicateSchemaChangeAsync(db, bytes)                   ← Raft round-trip (§5)
        propose → commit → fan out to local apply subscribers
        throws if outcome != Committed

 3. spin (≤5s) until local apply observed:
        database.Schema.SchemaVersion >= entry.ToVersion
        && WasSchemaDeltaApplied(schema, entry)

 4. WaitForSchemaAcksAsync(entry.ToVersion)                 ← wait for all live nodes
        that hold the database open to ack the NEW version
        before returning to the client
```

So when an `ALTER` returns successfully to the client, the change is (a) committed in Raft,
(b) applied locally, and (c) acknowledged-applied by every live node that holds the database open,
including a node outside the schema partition's replica set, which reaches the version through the
durable checkpoint (§6.5). The gate learns a node's progress from the ack the node pushes after each
apply and, when no ack has arrived, by asking the node directly (§6.2, "pull probes"). A read on any
node that held the database open before the DDL returned therefore sees the change.

### 4.1 The DDL gate: what is serialized, and for how long

Every DDL statement of a database runs on the schema leader under that database's
`SchemaDdlGate` (`DatabaseDescriptor.DdlGate`). The gate has two parts, at two granularities:

- **The semaphore** (`SchemaDdlSemaphore`, one per database per node) makes "resolve the target,
  then propose the delta" atomic against every other DDL of the database, and keeps two proposals
  from being built against the same schema version. It is taken in standalone mode too. Every
  proposal is short: one Raft round trip and its acks.
- **A table hold** (`SchemaDdlGate.HoldTable`) is what a staged change takes for its whole run. A
  staged change — `CREATE INDEX` and the index a foreign key builds, `ADD COLUMN`, a foreign key's
  validation, a `CHECK` or `SET NOT NULL` validation, in a cluster and on a standalone node alike —
  proposes one to three deltas, and visits every row of its table once every write maintains or obeys
  the element. That phase proposes nothing, and at the rate a loaded table allows it takes minutes. An index build or a column fill also waits for
  every open transaction that holds a row of the table. The coordinator **releases the semaphore for
  that phase** and takes it again for each delta (`SchemaChangeCoordinator.RunJobAsync`,
  `ValidateRowConstraintAsync`); the table hold stays for the whole job.

A DDL statement enters the gate for the tables it names (`SchemaDdlGate.EnterAsync`): it takes the
semaphore and, when one of those tables is held, releases it again, waits for the hold to end, and
tries once more. The hold is taken and looked up under the semaphore, so a statement that saw no hold
and a change about to take one cannot both proceed. The consequences, in order of how often they
matter:

- **DDL on another table runs at once.** A `CREATE TABLE`, or any statement on a table with no
  staged change in progress, no longer waits for a backfill elsewhere in the database. Before this,
  the coordinator ran inside the semaphore and a `CREATE TABLE` of an unrelated table waited 87 s
  behind a 20,000-row index build; a migration that created a table during a build stalled behind
  it, and every statement that depended on the table failed meanwhile.
- **DDL on the same table waits, as before.** A running job names its table and its element by name
  and assumes both exist until it is done. `RENAME TABLE` would make its next step miss the table
  and its compensation delete the job with the element half-built; `DROP TABLE` or `TRUNCATE` would
  purge rows under a batch writing their entries; `DROP INDEX` of the index being built would leave
  the entries of the last batches; a second staged change on the table would run two backfills over
  the same rows. `DROP CONSTRAINT`, `DROP NOT NULL` and `SET STORAGE` read no row, but they persist the
  whole table, as each step of the staged change does. So the statement waits for the hold and then
  runs. The caller of the staged statement itself blocks for the whole build, as it always did.
- **A statement reads its table again under the gate.** A statement opens its table by name before it
  enters, and the wait at the gate can be long, so the descriptor it opened can be out of date when it
  gets in: the table can be renamed, dropped and created again, truncated, or have a new index. `ADD
  COLUMN`, `CREATE INDEX`, `DROP INDEX`, the constraint statements, `COMMENT ON` and `ALTER TABLE … SET`
  open the table again under the gate. `DROP TABLE`, `TRUNCATE` and `DROP COLUMN` also require the name
  to name the relation they opened (`SchemaDdlService.RequireOpenedRelationIsCurrent`): a name that is
  gone gives `TableDoesntExist`, and a name that another relation took gives `ConcurrentSchemaChange`.
  `DROP COLUMN` then opens the table again, because a descriptor opened before a `CREATE INDEX` on the
  column does not list that index, and the drop would leave an index with no key column.
- **`DROP DATABASE` and a branch create wait for every staged change** (`EnterExclusiveAsync`), as
  they did when the change held the semaphore. The fork then copies the element in `Public` rather
  than being refused by its stability checks for a change about to complete (database-branching.md §7).
- **A follower holds nothing while it forwards.** The leader serializes the forwarded statement
  through its own gate. `TryForwardDdlAsync` used to hold the follower's semaphore for the length of
  the leader's answer, so a forwarded `CREATE INDEX` made every DDL sent through that follower wait
  for the build as well.
- **A forward outlasts an election.** A leader that died stays the known leader until another node is
  elected, which takes a few seconds. `TryForwardDdlAsync` looks for a leader that takes the change for
  10 seconds from its first failed attempt. When none does, the error tells what is known. If no attempt
  reached a node that could run the change, the code is the retryable `CADB0504`. If an attempt was sent
  and got no answer (`SchemaForwardUnansweredException`), the change may be committed, and the code is
  the generic `CADB0099`. When a later leader refuses the statement, the refusal keeps its
  code, and the message tells that the earlier attempt may have applied the change.
- **The resume takes the gate too.** `ResumeJobsAsync` on a new leader drives each job the same way:
  the gate for each delta, the table hold for the job, the semaphore released for the backfill. A job
  whose table is already held on this node — the statement that started it is still running here —
  is skipped, not driven twice. The resume reads the job list without the gate, so it checks the hold
  again under the gate, and reads the record again (`IsStillToDriveAsync`): the statement of a record
  it read can have ended while the resume waited, and a resume that went on from the old record would
  build an index that its client was told does not exist.
- **An idle database is not evicted under a staged change.** The evictor reads the table holds
  besides the semaphore, because a job that a resume drives holds no reference to the descriptor.
- **No wait for a committing transaction's change set under the semaphore.** The publish and the
  abort of a pending change set take the semaphore of the node that decides and of the schema leader,
  and the resolver decides on the schema leader under the same semaphore (§9.2, "Commit"). A statement
  that waited for a change set while it held the semaphore stopped the publish it waited for, and the
  resolver behind it, until its own wait gave up after the resolver delay plus 15 seconds. So
  `EnterAsync` also waits, with the semaphore released, while a pending change set changes one of the
  named tables (`PendingChangeSetWait`), and gives up with the retryable `CADB0504` at the same
  deadline. On the schema leader no change set can be announced while a flow holds the semaphore, so
  a statement that got in finds none. A flow that holds the semaphore and opens a table of a pending
  change set anyway is refused at once with `CADB0504` (`TableOpener.Open(…, waitForPendingChangeSet:
  false)`). This covers a staged change that took the gate back between its steps, and a staged step
  of a transaction, whose gate entry read the private schema. The open that loads the table's
  descriptor again after a staged `CREATE INDEX` or `DROP INDEX` finished is best effort. The change
  took effect by then, and a refusal would tell the client that it had not.

The gate is observable: the leader logs `DDL on table X of database D waits for the staged change
to index 'ix' in progress on that table` (Information) when a statement waits for a hold, and
`Staged change to index 'ix' of table X runs its backfill outside the DDL gate` (Debug) when a job
releases the semaphore.

---

## 5. Replication transport (`EmbeddedKahuna`)

### 5.1 Partition routing

All schema deltas for one database go to a **single Raft partition**, computed once:

```csharp
SchemaLogPartition(db) => Raft.GetPrefixPartitionKey($"{db}/meta")
```

- `GetPrefixPartitionKey` hashes the **whole string** (unlike `GetPartitionKey`, which
  hashes the prefix before the last `/`). Using the prefix variant here is deliberate so
  that *all* `{db}/meta/...` schema traffic lands on the same partition and is therefore
  **totally ordered** for that database.
- **Partition 0 is reserved.** `SchemaLogPartition` throws if the hash resolves to 0, to
  avoid colliding with Kahuna's reserved partition.

> ⚠️ This is the one routing subtlety that has bitten us before. Schema *metadata keys*
> are per-object (`{db}/meta/table:{tableId}`) for storage scalability, but the *schema
> log* must be single-partition for ordering. Don't "optimize" the log to spread across
> partitions — ordering is the whole point.

### 5.2 Propose → commit → apply

`ReplicateSchemaChangeAsLeaderAsync` (leader only):

```
ReplicateLogs(partition, "SchemaChange", entry, autoCommit: false)   // propose
   → if !Success: return (NotLeader/Timeout/Failed)
CommitLogs(partition, ticketId)                                      // commit quorum
   → if committed & Success:
        InvokeLocalSchemaApplyAsync(partition, entry)                // local fan-out
        return Committed
   → else:
        RollbackLogs(partition, ticketId)                            // abort
        return failure
```

The proposer (`SchemaChangePublisher.ReplicateAndWaitLocalApplyAsync`) turns a result that is not
`Committed` into an error for the DDL statement. `NotLeader` is a routing transient: the schema
leader moved while the proposal was in flight, every forward was answered "not the leader", and
nothing was committed, so it is reported as the retryable `CADB0504` (`TransactionMustRetry`) and
the client runs the statement again. `Timeout` and `Failed` keep the generic `CADB0099`, because
the entry may still commit and a replay could apply the change twice.

Followers receive the committed entry through Kommander's `OnReplicationReceived`
callback, which `RegisterSchemaApply` wires to `SchemaReplicator.ApplyAsync`. On restart /
log recovery, `OnLogRestored` is wired to `SchemaReplicator.RestoreAsync`.

`autoCommit: false` is intentional: the leader wants an explicit commit/rollback boundary
so it only triggers local apply *after* the quorum commit succeeds.

### 5.3 Follower forwarding

A non-leader that is asked to do DDL cannot propose to Raft, so it **forwards the DDL ticket
to the schema leader**, which re-runs the operation on the normal leader path and replies with
the applied version. Two mechanisms exist; the production one ships the ticket over HTTP.

**Production: HTTP ticket forwarding with idempotent dedup.**

```
Follower CommandExecutor.AlterTable(ticket)
  └─ TryForwardAlterTableAsync → TryForwardDdlAsync
       ├─ AmISchemaLeaderAsync? → no
       ├─ resolve leader endpoint (Raft schema-leader identity → HTTP base URL)
       ├─ operationId = Guid.NewGuid("N")        // stable across retries of THIS call
       └─ HttpSchemaDdlForwarder.ForwardAlterTableAsync(leader, ticket, operationId)
             POST {leaderUrl}/internal/schema-ddl  { op, ticket, operationId }

Leader SchemaDdlForwardController
  ├─ leader check: not the schema leader → 503/not-leader (client re-resolves & retries)
  ├─ DdlOperationIdCache.TryGetOrReserve(operationId)
  │     ├─ already completed → replay cached result (no re-execute)   ← sequential retry
  │     └─ in flight        → collapse onto the in-progress execution ← concurrent retry
  ├─ execute the DDL locally as leader (the normal replicated path)
  └─ cache + return the applied result
```

- **`ISchemaDdlForwarder` / `HttpSchemaDdlForwarder`** (`CamusDB.Core`) is the client:
  `ForwardCreateTable/AlterTable/DropTable/AlterIndexAsync`, each carrying the stable
  `operationId`. It is injected into `CommandExecutor` (nullable — single-node builds pass
  `null`). It returns `bool?`: `null` = "not forwarded, handle locally", non-null = the
  forwarded applied result.
- **`SchemaDdlForwardController`** (`CamusDB/App`) is the receiver: it **always** begins with
  an explicit leader check (returns not-leader rather than mis-applying on a stale follower),
  then consults the op-id cache before executing. A leadership change between the check and
  execution surfaces as a typed error and the client re-forwards to the new leader — a finite,
  retry-bounded chain.
  - **The check keys by the database id.** The schema log lives on the partition of `{id}/meta`
    (§5.1); the database *name* hashes to a different partition, which has a different leader
    under leader balancing and may not be hosted at all under replica placement (§6.5). The
    controller opens the database to learn its id before it asks. A name-keyed check refused the
    real leader, so every forward ended in CADB0099 until a client reached the leader directly,
    and accepted a node that was not the leader, which then forwarded the ticket again.
  - **A node never forwards to itself.** A forward that lands back on the same node re-enters
    that path on a node that just said it does not lead, so at best it is refused; while
    `TryForwardDdlAsync` still held the database's `SchemaDdlSemaphore` during the forward, it
    waited on its own hold and the request only ended when the HTTP client gave up (100 s). The
    walk over the replica set after a refusal therefore skips the local endpoint; when it is the
    only candidate left, the coordinator re-checks its own leadership and either runs the ticket
    locally or resolves again after a pause.
  - **A forwarded statement holds nothing on the follower.** The leader serializes the statement through its
    DDL gate (§4.1). The follower reads the pre-forward schema version without a lock, forwards,
    and waits for the local apply; two forwards from one node run concurrently. A hold here only
    made every DDL sent through the follower wait for the leader's answer, which for a forwarded
    `CREATE INDEX` was the whole build.
  - **A forwarded delta is the exception.** A change that this node built itself (a view, a function,
    the entries of a change set at `COMMIT`) is forwarded while the sender holds its own DDL gate. The
    receiver waits for its gate only while it leads the schema log
    (`CatalogsManager.PublishForwardedSchemaDeltaAsync`), and answers "not the leader" when the
    leadership moves during the wait. Without that, the statement that holds the receiver's gate can
    forward its own delta to the sender, and each node waits for the other until the HTTP timeout.
- **`DdlOperationIdCache`** (`CamusDB/App/Services`) is the two-layer dedup: a stable op id
  makes a lost-response retry replay the prior result instead of bumping the schema version
  twice, and an in-flight reservation collapses concurrent duplicates. This is the
  "applied at most once" guarantee.

**Test-only:** `ISchemaReplicationForwarder` (internal) forwards the raw committed *entry*
(not the ticket) directly between in-process nodes. It is wired only in `InProcessSchemaCluster`
so multi-node tests can exercise apply/convergence without standing up HTTP endpoints.

---

## 6. Apply, idempotency, and the two-version invariant

### 6.1 `SchemaReplicator.ApplyAsync` (per committed entry, on every node)

```
read the entry's frame (no decode, no allocation — see §3.1):
  if the frame names another database:                return true
  observe the committed head (fence)
  if ToVersion <= current SchemaVersion
     and the digest matches the delta last applied:   record ack(ToVersion); return true

decode the entry

under Schema.Semaphore:
  if entry.FromVersion != current SchemaVersion:
      if entry.ToVersion <= current && WasSchemaDeltaApplied(...):
          record ack(ToVersion); return true       // duplicate / already applied
      else:
          throw "out of order"                      // gap → cannot apply safely
  if entry.ToVersion <= current SchemaVersion:
      record ack(ToVersion); return true            // idempotent skip

  ApplySchemaDelta(database.Schema, entry)          // mutate in place — leader AND follower
  InvalidateAppliedTableDescriptor(...)             // drop cached descriptor on DropTable
  stamp the write shape of the affected tables      // §9.1 — only when the delta adds a write duty
  record ack(ToVersion)                             // deferred while an earlier commit is in flight, §9.1
```

**`ApplyAsync` never persists.** It runs inside the schema partition's commit pipeline
(it is invoked from `InvokeLocalSchemaApplyAsync`, which the leader's
`ReplicateSchemaChangeAsLeaderAsync` awaits right after `CommitLogs`, and from followers'
`OnReplicationReceived`). Issuing the checkpoint's KV writes from here re-enters the *same*
Raft partition and deadlocks (`ProposalTimeout`). So apply is identical on every node:
mutate in-memory, invalidate descriptor, ack.

**The proposer persists the checkpoint** in `ReplicateAndWaitLocalApplyAsync`, *after*
`ReplicateSchemaChangeAsync` returns and local apply is observed — i.e. outside the partition
pipeline. Persist uses its own KV transaction with bounded retry. This inverts the older
"persist-before-advance" ordering: in-memory now advances first (in the apply callback) and the
checkpoint is written just after. That is safe because the **committed schema log is the source
of truth** and the KV checkpoint is a load-time optimization — a node whose checkpoint write
fails rebuilds from the committed log and does not diverge. If the retries are **exhausted** the
proposer does *not* fail the DDL (the change is already committed and live cluster-wide); instead
it marks the node's schema subsystem **degraded** and steps down its schema-partition leadership
so a healthy peer can take over — see the persist-failure policy in §10. The next checkpoint of a
later entry finds the persisted version behind its base version and writes the whole schema, so the
lost change is on disk again (§10).

`RestoreAsync` (log recovery) is a separate, simpler path: it applies in version order and
logs+skips out-of-order entries; it also only mutates in-memory.

**Idempotency keys to remember:**
- `WasSchemaDeltaApplied(schema, entry)` checks the *effect* (table present? column present?)
  so a re-delivered entry is recognized as already-applied rather than re-run.
- Apply is gated on `FromVersion == current` and `ToVersion <= current` skips. Together
  these make redelivery and restart-replay safe.

### 6.2 The two-version invariant

Borrowed from CockroachDB/Yugabyte: at any instant the cluster tolerates at most **two
adjacent schema versions** in use. We enforce it as a **proposal barrier**:

> Before proposing `FromVersion -> ToVersion`, every *live* node must have already applied
> `FromVersion`.

This is `WaitForPreviousVersionAcksAsync`, called *first* in
`ReplicateAndWaitLocalApplyAsync`. It means a second DDL client cannot race ahead and
stack a third version onto a cluster where some node is still on version N-1.

> **Relaxed for liveness.** The strict "*every* live node must have applied `FromVersion`"
> barrier would let a single slow or unreachable follower stall all DDL for the full gate timeout.
> The gate therefore proceeds on a **majority** after a backstop delay, which trades the strict
> two-version bound for bounded DDL latency — paired with a **catch-up fence** so a lagging minority
> node never serves results against a stale schema. The full contract is **§6.3**.

Implemented by `SchemaAckTracker` (per-db `{node → NodeAck{Report, LastSeen}}`):

- `RecordApplied(db, node, report)` is called by the apply path on every node. A report
  (`SchemaAckReport`) holds the version the node applied and the node's write-shape fences that still
  wait for commits in flight (§9.1). Reports of one node merge in any order: the higher applied
  version is the newer report, and of two reports with the same applied version the fences that both
  name are the ones that still wait. **It also refreshes `LastSeen` on every call**, even an
  idempotent re-apply of the same version — so an apply is itself the interim liveness signal.
- `WaitForAllLiveAsync(db, version, timeout, getLiveMembers, liveNodeLease, ct, scope)` waits until
  every endpoint returned by `getLiveMembers()` has acked `version` in the scope the caller names, or
  returns a timeout. It returns `Stalled` before the timeout when a fence that the scope asks about
  cannot end soon (below).

**A node reports the applied version at once, and a gate names what else it needs.** A node that
applied a version uses it for every new statement, and that is all the proposal barrier asks for
(`SchemaAckScope.Applied`). A commit in flight that was planned before the version concerns only a
reader of the tables it wrote, and that reader asks for the fences:

| Scope | Asks of each live node | Used by |
| --- | --- | --- |
| `Applied` | the version is applied | the proposal barrier above; the last step of an index drop; the confirmation of a publish that another party proposed |
| `FenceOfVersion` | applied, and the fence of that same version ended | the post-commit gate of an entry |
| `ForTables(ids)` | applied, and no fence at or below the version covers one of the tables | the wait before a backfill, a fill or a validation pass; the purge of dropped data; the post-commit gate of a `PendingChangeSet` that changes a live table (§9.2) |
| `EveryFence` | applied, and no fence at or below the version waits | the default of `WaitForSchemaAcksAsync`; a purge record that names no table |

The post-commit gate of a `PendingChangeSet` that changes no live table uses `Applied`. Such a change
set holds views, sequences, functions, or tables that its transaction created. No commit of another
transaction wrote any of those, so no fence of any node concerns it.

The applied version is never held back for a fence. A commit whose coordinator died, and whose client
does not ask again, has no outcome until its session can no longer be alive (§9.1). A node that held
back the applied version for that time acknowledged no later version either, so the barrier refused
every schema change of the database, the abort of a pending change set included, and the tables of
that change set stayed closed to every statement.

**A fence that cannot end soon is reported as stalled, and a gate that needs it gives up at once.** A
commit that returned the non-terminal `CADB0509` to its client stays in flight until it has an outcome.
The node marks a fence as stalled once every commit it still waits for is in that state and its client
has not asked again for one second (`KvTransaction.IsCommitLeftWithoutOutcome`,
`SchemaWriteFence.Stalled`). The mark is never taken back: a commit that gets its outcome ends the
fence.

From that second on the node asks for the outcome itself, with the transaction's handle, until an
attempt returns one (`KvTransactionsManager.FollowUpFinalizeAsync`). The commit's session is usually
alive on a node that could not be reached for a moment, so the commit ends within seconds of the heal,
and the fence with it. An attempt of the node does not clear the mark: it can take as long as the
other node stays out of reach, and a gate must not wait behind it. A node whose schema lease ran out
since the transaction planned its writes rolls the transaction back instead of committing it; when
the commit already took effect, the rollback finds that and the transaction ends as committed.

A gate decides from the marks without waiting out its timeout:

| Gate | Stalled nodes | Outcome |
| --- | --- | --- |
| needs every live node (no quorum backstop) | one or more | `Stalled`: the caller refuses as on a timeout |
| quorum backstop | so many that the other nodes are fewer than a majority | `Stalled` |
| quorum backstop | fewer, and every other node acked | `QuorumBackstop`, without the backstop delay |

The caller of such a gate often holds the DDL lock of the database (§9.2). Before the mark, a
transaction whose change set touched the table of such a commit held the lock for the whole gate
timeout (30 s) before it was refused, and every other schema change of the database waited behind it.
A fence whose commit still runs is waited for as before.

In a cluster with nodes of an older build, a node sends the old ack field with the highest version it
applied with no fence at or below it, which is what the older build reads, and a message without the
new fields is read as a report with no fence. A fence from a node that predates the stalled mark is
read as one that waits.

**Live membership comes from Raft.**
`EmbeddedKahuna.GetLiveSchemaNodes()` supplies the live set, and the lease controls which Raft
signal it uses:

- **Standalone mode** (`isClusterMode == false`): only `Raft.GetLocalEndpoint()`, because
  `GetNodes()` returns phantom witness endpoints that would otherwise wedge the gate forever.
- **Cluster mode, finite lease (default — 30 s):** the local endpoint plus the peers in
  `Raft.GetActiveNodes(lease)` — the leader's **real per-follower liveness** view (Kommander
  tracks each follower's last `AppendLogs` response) — plus every peer that answered a pull probe
  during this gate (below). A peer the leader has not heard from within the lease, and that does
  not answer a probe, is presumed dead and dropped from the gate, so DDL completes without it; a
  **slow-but-alive** peer (still answering Raft, even if it has applied no schema delta) stays in
  the active set and must still ack. 30 s is well above the Raft heartbeat interval, so a
  healthy-but-idle follower is never false-evicted.

  The Raft view alone is not enough under replica placement: `GetActiveNodes` is built from the
  replication acks this node receives as a leader, so it lists the followers of the partitions this
  node leads and nothing else. A node that shares no partition with the proposer is absent from it
  however alive it is, and a gate that trusted the view alone returned before such a node had
  applied the DDL. The probes close that gap.
- **Cluster mode, infinite lease (strict, opt-in via config `-1`):** the local endpoint plus every
  peer from `Raft.GetNodes()` — the gate waits for **every configured** member. Strictest (never
  false-evicts) but a crashed-but-configured node freezes DDL until `SchemaAckWaitTimeout`.

**A node that is not live is skipped only while the gate holds its schema lease.** A peer outside the
live set may be down, or cut off and still running statements with the schema it has. With a finite
lease every node therefore holds a **schema lease** per database while it runs statements on it
(`NodeSchemaLease`): a Kahuna lock `{dbId}/meta/schemalease:{endpoint}` that the node takes at its
first statement and extends while statements or open transactions use it.

| Side | Rule |
| --- | --- |
| Node | A statement binds a table only under a valid lease (`TableOpener`). A node whose lease ran out takes the lock again first. When the lock had expired or another owner had held it, the node reloads the schema from the checkpoint before it runs anything. |
| Node | With authentication on, a statement on a database with functions, procedures or extensions checks `EXECUTE` only under a valid lease (`RoutineAuthorization.RequireSchemaLeaseAsync`), taken in the same way. A call that reads no table, such as `SELECT f(1)` or `CALL p()`, binds no table, and without this rule a node that missed a `REVOKE … FROM PUBLIC` answered it from the old record. |
| Node | A writing transaction records the lease epoch when it plans a write. Its COMMIT is refused with `CADB0502` when the lease is not valid then or the node had to take it as new since. A commit with no outcome is not sent again once the lease ran out. |
| Leader | For every roster peer that is not live, and for every peer it holds no acknowledgement of and that answers no probe, the gate asks Kahuna for that peer's lease lock (`SchemaLeaseFencer`). Kahuna grants it only after the peer's own lease expired. A peer whose lock the gate holds is skipped. A peer whose lock it cannot take blocks the gate like a live node, until it answers or its lease ran out. The gate frees the locks when it ends. |

The second kind of peer is the one a new schema leader meets. The acknowledgements went to the leader
before it, so it holds none, and the gate takes a member without an acknowledgement as one that does
not hold the database open. Raft activity can still show a node that was cut off seconds ago. So the
gate first asks every peer it holds no acknowledgement of (`SchemaAckProber.DiscoverAsync`), and a
peer that does not answer is fenced or waited for.

The lock lasts half of `schema_ack_live_node_lease_ms` (15 s by default) and the node extends it
every third of that (5 s). The node counts its lease as valid from the moment before it sent an
extension until one third of the lock's length before the lock would expire (10 s of validity,
5 s of margin by default). So the node stops before the leader can take the lock, provided that the
clocks of the nodes differ by less than the margin and that a commit attempt which began under a
valid lease ends within the margin.

Effects:

- A schema change that begins right after a node died waits for that node's lease, at most 15 s by
  default, and then goes on. The gate's own timeout is 30 s, so the change completes in one attempt.
  Before the lease, a schema leader elected after the node was lost held no record of it and went on
  at once, also when the node was only cut off.
- A node that never took a lease for the database (no statement ran on it, or it is of a build
  without leases) is skipped at once, as before.
- A node that cannot reach the partition of its lease lock stops running statements on that database
  after 10 s (`CADB0503`, retryable) until it can extend or take the lease again. This also covers a
  process that was stopped for longer than its lease: its first statement after it runs again reloads
  the schema.
- A database that no statement uses holds no lease and costs no renewal.
- With the strict lease (`-1`) the leader never skips a node, so no lease is taken.

Acks are keyed on `Raft.GetLocalEndpoint()`, so each node reports under its real Raft identity.

**Liveness is sourced from Raft activity.** Because membership already filters out
dead peers via `GetActiveNodes`, the `SchemaAckTracker` itself is given an **infinite** lease and
waits for every member of the (already liveness-filtered) set to ack — it does **not** expire a
member on its own apply-derived `LastSeen`. This is what prevents false eviction: a Raft-alive but
schema-idle node has no fresh ack, but it is still in the active set, so the gate keeps waiting for
it. (The tracker's `LastSeen` field is retained as a recorded version stamp but no longer drives
liveness.) The membership filter — `SchemaAckLiveNodeLease` on `EmbeddedKahuna` — **defaults to 30 s**
(config `schema_ack_live_node_lease_ms`, default `30_000`; set `-1` to restore the strict infinite
lease that waits on every configured node). Both it and `SchemaAckWaitTimeout` are tunable on
`EmbeddedKahuna` and via the `schema_ack_live_node_lease_ms` / `schema_ack_wait_timeout_ms` config
keys (validated at startup).

> **Ack transport — push.** `SchemaAckTracker` is a per-`EmbeddedKahuna` instance field (no
> `static`). After each local apply, `RecordAndPublishSchemaApplied` records the ack locally and
> fires a best-effort notification to the current schema-partition leader via `ISchemaAckSender`
> (`HttpSchemaDdlForwarder` in production, `InProcessSchemaDdlForwarder` in the in-process cluster
> and the browser playground). The leader records the remote ack via `RecordRemoteSchemaAck`, so
> `WaitForAllLiveAsync` observes real follower progress in multi-process deployments.
>
> **Ack transport — pull probes.** A member the gate holds no record for is skipped as "never opened
> the database". Pushed acks alone make that reading unsafe: a node whose ack was lost, or whose ack
> went to a previous leader, has no record either, and a node that opened the database a moment ago
> may have its version-0 ack still in flight. So the proposer also asks
> (`SchemaAckProber`, through `ISchemaAckSender.ProbeSchemaAppliedAsync`, served by the
> `/internal/schema-ddl/schema-applied` endpoint): before the gate first evaluates, every roster peer
> the Raft view does not show is asked once, in parallel and bounded by one probe timeout (2 s); then,
> while the gate waits, every member still behind is asked again every 250 ms. A node answers from
> its own tracker record, which is written when the database is registered for schema apply and
> dropped when it is closed or evicted. A version answer is recorded exactly like a pushed ack; a
> "not open" answer drops the member's record (`SchemaAckTracker.RecordClosed`), so a node that
> closed the database no longer holds the gate to its backstop; no answer changes nothing. In a
> healthy, fully replicated cluster the pushed acks land before the first probe interval elapses and
> no probe is sent. Because the probes do not depend on who the acks were sent to, the gate is
> correct on a node that proposed through the entry forwarder as well as on the leader. The gate's
> timeout and quorum backstop remain the liveness backstops for a node that neither acks nor answers.

### 6.3 DDL liveness under a slow/partitioned node — quorum backstop + catch-up fence

The strict barrier of §6.2 (every live node must ack `FromVersion` before the next DDL) makes DDL
hostage to the slowest node: a single follower that is slow to apply, or unreachable, stalls *all*
DDL for the full `SchemaAckWaitTimeout` (30s). The cluster replaces that with a two-part contract — a
**liveness** rule that bounds DDL latency, and a **safety** fence that keeps the relaxation sound.

**Liveness — the quorum backstop.** `SchemaAckTracker.WaitForAllLiveAsync` returns a
`SchemaAckOutcome`:

- `FullConvergence` — every live node acked (the fast path, normal operation);
- `QuorumBackstop` — after `SchemaAckQuorumBackstopDelay` (default **10s**, on `EmbeddedKahuna`) a
  **majority** `⌊N/2⌋+1` of live nodes acked. The committed Raft log already guarantees the delta is
  durable on that majority, so DDL is safe to proceed; minority laggards catch up from the log;
- `Timeout` — neither, by the gate deadline → DDL fails.

The proposer treats `FullConvergence` and `QuorumBackstop` as success. The 10s default is generous
enough to clear a Raft leadership election (3–6s) so a transient election is not mistaken for a slow
follower. **Guarantee:** *DDL completes within the gate timeout whenever a majority of the cluster
applies the delta, regardless of what the minority does — a single slow/unreachable follower caps
DDL latency at ~`SchemaAckQuorumBackstopDelay`, not the full timeout.* Set the delay to
`Timeout.InfiniteTimeSpan` to restore the strict "every node must ack" behaviour.

The post-commit gates of a pending change set and of its publish (§9.2) do not use the backstop. The
commit of the transaction's rows follows the first, and a node that has not applied the pending entry does
not fence the tables the change set touches. The success of `COMMIT` follows the second.

**Why this needs a fence.** The backstop runs on *both* gates, including the §6.2 pre-proposal
barrier. So the proposer can advance `N → N+1` while a minority node is still at `N-1`; under
sustained DDL plus a persistently-slow node the divergence is otherwise **unbounded**, and a node
behind on the schema partition but caught up on a *data* partition would decode a row written under a
newer schema with its stale layout. The quorum backstop therefore weakens the two-version *bound*,
and the fence restores the *guarantee that no node ever serves results against a stale schema*.

**Safety — the catch-up fence.** Each node tracks `DatabaseDescriptor.HeadSchemaVersion`: the highest
schema-log `ToVersion` it has **received** (committed in Raft and delivered to `ApplyAsync` /
`RestoreAsync`), updated monotonically and lock-free via `ObserveSchemaEntryHead` *before* the schema
lock is taken — so the head/applied gap is visible to concurrent DML even mid-apply. The rule:

> If `HeadSchemaVersion − Schema.SchemaVersion > 1`, at least two committed schema deltas are in this
> node's apply pipeline but not yet materialised. The node **rejects reads and DML** for that database
> with the retryable `SchemaCatchingUp` (`CADB0503`) error until it catches up. A gap of exactly 1
> (the entry being applied, the two-version bound) is tolerated.

Enforced in `TableOpener.Open` — the choke point every query and DML passes through, checked *before*
the descriptor cache, so a node that falls behind after opening a table is fenced on its next
operation, and **re-admitted automatically** once apply catches the head (gap ≤ 1). The fence is
sound for the real threat model: a node lagging *schema-apply* while caught up on *data* has an
advancing `HeadSchemaVersion` (the entry was received) and is fenced; a *fully* partitioned node
receives neither new schema nor new data, so it has nothing newer to mis-decode.

**The fence cannot see an entry that was never delivered.** `HeadSchemaVersion` advances
only when an entry reaches `ApplyAsync`/`RestoreAsync`. Kommander delivers each committed entry
exactly once, to whichever subscribers exist at that instant, and never redelivers it — so a delta
that commits while a database is *unopened* on some node, or inside the open-time gap between the
checkpoint read and the subscription registration (`DatabaseOpener.LoadDatabase`), leaves that
node's head equal to its applied version. The fence passes, no error is raised anywhere, and the
node serves the stale schema indefinitely (observed in production as one node answering a third of
a cluster's traffic with `TableDoesntExist` for a full run). The freshness reconciler in §6.4 is
the repair for exactly this blind spot.

Because the fence fires in `TableOpener.Open` *before* any write or schema-version pin, the in-flight
transaction is untouched and the same operation is safe to re-run. `ExecuteNonSQLQuery` uses this:
it auto-retries a `SchemaCatchingUp` DML a few times with a short exponential backoff, so a brief lag
clears transparently and the caller only ever sees `CADB0503` if the node stays behind across all
attempts. (The commit-routing `TransactionMustRetry`/`CADB0504` is different — it is thrown after the
transaction is already spent, so the caller must restart the whole operation from a new transaction
rather than have the executor retry it in place.)

**Net contract (the revised two-version invariant).** DDL proceeds once a **majority** has applied
the delta (bounded latency); a node more than one version behind the committed head **fences itself**
(rejects DML, `SchemaCatchingUp`) until it converges — so a lagging minority node never serves
results against a stale schema.

> **Operational note.** A `QuorumBackstop` outcome and a fenced node both mean a follower is lagging,
> and both are surfaced: the post-commit gate logs a warning **naming the lagging endpoints** (and the
> timeout error names the nodes that never acked), and always-on `SchemaMetrics` counters track
> `QuorumBackstopActivations` and `SchemaCatchingUp` `FenceRejections` (global + per-database) so a
> lagging follower is observable as a number as well as a log line. (Wiring those counters to an
> external metrics exporter is left for when the codebase grows one.)

### 6.4 Schema freshness reconciliation — repairing undelivered deltas

The delivery model has a structural hole the fence cannot cover (§6.3): a committed delta reaches
only the subscribers registered at commit time. A database subscribes per node, only while open,
and `DatabaseOpener.LoadDatabase` registers the subscription *after* it reads the checkpoint — so a
delta that commits while the database is unopened on a node, or inside that load-to-register gap,
is consumed with no subscriber and is gone. The node's in-memory catalog silently diverges from the
cluster with `head == applied`, and nothing in the ack gate blocks it: a node with no ack record is
deliberately skipped (it "hasn't opened the database").

`SchemaFreshnessReconciler` closes the hole using the durable checkpoint as a staleness detector
and repair source. The proposer persists `{db}/meta/*` after every committed delta (§6.1), so the
persisted `{db}/meta/version` is a cluster-visible floor on the committed head. The reconciler:

1. probes that one key (a single KV read, single-flight per descriptor, cooldown-limited);
2. when it is ahead of memory, loads a full snapshot (version, tables, views, system blob) in one
   transaction **without** the schema lock — holding the lock across KV reads would stall the apply
   pipeline, which yields on that lock;
3. installs the snapshot under `Schema.Semaphore` only if it is *still* ahead — a concurrent live
   apply that raced past the snapshot wins and the snapshot is discarded (monotonic install);
4. clears the descriptor cache, invalidates cached results/statistics for every relation the swap
   touched, advances the fence head, and acks the reached version to the leader's gate.

Three triggers, all funnelled through the same reconciler:

- **Open-time** — `DatabaseOpener.LoadDatabase` re-probes right after registering the subscription,
  closing the load-to-register gap for any delta whose checkpoint already landed;
- **Miss-triggered** — `TableOpener.Open` probes before letting `TableDoesntExist` surface: a miss
  may be a user typo, but it is also the only signal a node that missed a `CREATE TABLE` will ever
  produce. The cooldown bounds the cost of typo storms to one KV read per second per database;
- **Periodic sweep** — `SchemaFreshnessSweeper` (cluster mode only, `SchemaFreshnessCheckIntervalMs`,
  default 10s) probes every open database each tick, catching the silent variants — a missed
  `DROP TABLE`/`ADD COLUMN` produces no miss on this node, and a missed `CREATE` whose checkpoint
  landed after the open-time probe stays invisible until something queries it.

A delayed live delivery that arrives *after* a reconcile jumped past it is absorbed by
`ApplyAsync`'s idempotency: the structural `WasSchemaDeltaApplied` check recognizes the entry's
effect in the reloaded schema and re-acks. The reconciler does **not** repair a checkpoint that
is itself behind the committed log: it reads the checkpoint, so it can install nothing newer than
the checkpoint holds. Three writers repair such a checkpoint (§10). A degraded node rewrites its own lost
checkpoint. The schema leader writes the checkpoint of an entry whose proposer stopped after the
commit. A restart writes the version its log replay reached. A node that missed an entry repairs
only after one of them wrote it. Until then its freshness checks compare equal versions and find
nothing, and no later entry can close the gap: the leader proposes only after every live node
acknowledged the previous version, and that node never does.

### 6.5 Replica placement — nodes outside a control partition's replica set

With `kahuna.replication_factor` below the node count, Kommander hosts each partition on a replica
set of that size only. Two consequences reach the control plane:

- **Per-partition Raft calls answer only on a replica.** `IRaft.AmILeader`, `WaitForLeader` and
  `ReplicateLogs` throw `PartitionNotHostedException` on a node outside the set. Kommander documents
  this as a routing condition, not a fault: gate on `HostsPartition`, route through
  `GetPartitionLeaderHint` or `GetPartitionReplicas`, and treat the typed exception as the
  authoritative answer when the guard and the call race.
- **Committed entries are delivered to replicas only.** A node outside the schema partition's
  replica set never receives the database's schema deltas through `OnReplicationReceived`; the same
  holds for the cluster-settings log.

`EmbeddedKahuna` honors the first point everywhere: every leadership question
(`AmISchemaLeaderAsync`, `AmILeaderForKeyAsync`, `AmIClusterSettingsLeaderAsync`) answers *false*
on a node that does not host the partition, so a keyed singleton (snapshot-hold renewer, orphan
reclaimer, TTL and auto-analyze schedulers) still runs on exactly one node, one of the replicas.
Every leader resolution (`WaitForSchemaLeaderAsync`, `WaitForClusterSettingsLeaderAsync`) answers
from Raft on a replica and from the placement view elsewhere: the gossiped hint, else the first
voter of the committed replica set. That answer is a hint the target may refute with not-leader, so
`DdlForwardingCoordinator` and `ClusterSettingsService` walk the replica set across their retries
instead of repeating one refuted guess. `HostsSchemaLog` and `SchemaLogReplicaEndpoints` expose the
placement facts to the command layer.

For the second point the durable checkpoint is the delivery path, not a repair. The proposer
persists `{db}/meta/*` after every committed delta and before it answers a forwarded DDL (§6.1,
§5.3), so the checkpoint is where a change becomes visible to a node outside the set:

- `SchemaFreshnessSweeper` runs a second, short cadence
  (`unhosted_control_log_probe_interval_ms`, default 250 ms) that probes only the databases whose
  schema partition this node does not host, through the same reconciler as §6.4. Each install
  acknowledges the reached version to the schema leader, so the ack gate (§6.2) keeps waiting for
  such a node and a staged change (§8) does not advance past it. The open path acknowledges the
  loaded version for the same reason. The leader does not depend on those acks alone: such a node
  is usually absent from the leader's Raft activity view (it follows none of the partitions the
  leader leads), so the gate asks it directly before it first evaluates and while it waits (§6.2,
  pull probes). A DDL therefore returns only after every node that holds the database open has
  applied it, on a replica through the log and on an outsider through the checkpoint.
- `DdlForwardingCoordinator.WaitForForwardedSchemaApplyAsync` reloads the checkpoint instead of
  polling for a Raft delivery that cannot come, so the forwarding node still reads its own write.
- **The ack walks the replica set too.** The node's acknowledgement goes to the leader it can
  name, which is the first voter until a gossiped hint forms and a stale hint after a leader
  transfer. The `schema-ack` endpoint records the ack and answers 503 not-leader when the
  receiving node does not lead the schema partition (keyed by the database id the request
  carries); `ISchemaAckSender` reports that as `SchemaAckDelivery.NotLeader`, and
  `PublishSchemaAckWithRetryAsync` moves to the next replica that has not refused, starting the
  walk over once every replica has (an election in progress). A transport failure is
  `SchemaAckDelivery.Failed` and is retried after the leader is resolved again. Before this, an
  ack recorded in silence on the wrong replica never reached the leader, whose gate (§6.2) then
  skipped the node, so the two-version invariant did not cover nodes outside the replica set.
- `ClusterSettingsService` probes the settings generation stamp on the same cadence and re-scans
  the per-key checkpoint when it moved; a forwarded change re-scans on return.

The staleness bound of such a node, for a change it did not wait for as a DDL client, is the
probe interval plus one key-value round trip, where a replica's bound is the replication latency;
for the client that issued the DDL there is no staleness on any node that held the database open,
because the DDL did not return before those nodes applied it. A node that hosts every partition pays nothing beyond
the hosted check. A node opened against a database logs which replicas carry its schema partition
(`LogSchemaLogNotHosted`), so an operator can see where that database's DDL is routed.

Known dependency: Kahuna's sequence forwarding. A table id is allocated from the store-wide
sequence `_system/tableseq`. When the allocating node does not host the sequence's partition,
Kahuna forwards to the gossiped leader hint, else to the first voter of the replica set, and a voter
that is not the leader answers `MustRetry` without forwarding again. Until a hint has formed on
that node (one gossip round that picks it, 5 s apart by default), a `CREATE TABLE` can spend its
whole sequence retry budget on that answer. The key-value path does not have this gap: a hosting
follower forwards a key-value operation to its leader within the hop budget. The fix belongs in
Kahuna's sequence locator.

---

## 7. In-memory model, persistence layout, and positional rows

### 7.1 In-memory shapes

- `Schema` — per database. Holds `SchemaVersion` (the monotonic counter), `Semaphore`
  (serializes apply/validate), and `Tables : Dictionary<name, TableSchema>`.
- `TableSchema` — `Id` (immutable), `Version`, `Name` (mutable), `Columns`, `Indexes`,
  `SchemaHistory` (past column layouts), and an optional async `SchemaHistoryLoader`.
- `TableColumnSchema` / `TableIndexSchema` — carry `State : SchemaElementState`
  (legacy elements default to `Public`).
- `TableDescriptor` — the opened, ready-to-use handle a query/DML uses. Its `.Schema`
  **points at the same `TableSchema` instance** stored in `Schema.Tables`. This identity is
  load-bearing (see §7.4).

### 7.2 Per-object metadata keys

To scale to databases with many tables, metadata is stored per object, not as one blob:

```
{db}/meta/version                       → the database SchemaVersion counter
{db}/meta/table:{tableId}               → one TableSchema, incl. its Indexes (current version)
{db}/meta/history:{tableId}:{version}   → one past column layout (TableSchemaHistory)
{db}/meta/coordinator:{tableId}~{elementName}
                                        → PersistedCoordinatorJob(s) for in-flight staged
                                          changes, so a new leader can resume them (§8.2)
{db}/meta/extension:{name}              → ExtensionDefinition — one installed C# extension
{db}/meta/changeset:{id}                → the framed PendingChangeSet entry of a transaction's
                                          change set that is not published or aborted yet (§9.2)
{db}/meta/ddlcommit:{id}                → the decision key of a change set: "committed" or
                                          "aborted" (§9.2)
{db}/meta/edition:{number}              → EditionRecord — one schema edition and, for the live
                                          migration, its EditionMigration; the number has 19
                                          digits, so the keys sort by number (§9.3)
{db}/meta/usingoutcome:{tableId}~{columnId}
                                        → the outcome of the USING expression of a column that
                                          an edition block added: "failed:{message}" from a
                                          write of another transaction, or "sealed" from the
                                          commit of the block (§9.2)
{db}/meta/cacheevict:{cacheName}        → the marker of an EVICT CACHE in a cluster. The name is
                                          percent-encoded, and "*" stands for ALL. The nodes watch
                                          this prefix and evict their cached results. A marker
                                          expires after five minutes, and nothing reads its value.
                                          The copy of a branch database leaves it out
                                          (query-result-cache.md §7.1)
{db}/meta/purge:{changeSetId}~{n}       → DeferredPurgeRecord — data a published change set made
                                          unreachable, removed after the publish (§9.2)
{db}/meta/purge:index~{storageId}~{indexId}
                                        → DeferredPurgeRecord — the entries of an index that a
                                          DROP INDEX outside a transaction removed (§7.3)
{db}/meta/purge:table~{storageId}~{tableId}
                                        → DeferredPurgeRecord — the data of a table that a
                                          DROP TABLE without retention outside a transaction
                                          removed (§9.2)
{db}/meta/purge:sequence~{sequenceId}   → DeferredPurgeRecord — the Kahuna counter of a
                                          sequence that a drop outside a transaction
                                          removed (§9.2)
{db}/meta/orphan:{tableId}              → OrphanTableRecord — a table that a deferred DROP
                                          TABLE kept for RELINK until the orphan collector
                                          reclaims it, or the contents that a REFRESH of a
                                          materialized view replaced, under their storage id
{db}/meta/orphan:{storageId}~retired    → OrphanTableRecord — the contents that a TRUNCATE
                                          retired, or that a REFRESH replaced in the storage
                                          whose id is the view's own id (a view created WITH
                                          NO DATA, or one that a RELINK brought back). There
                                          the storage id is the live relation's id, so the
                                          suffix keeps the record apart from the relation
                                          and from the record of a later deferred drop
{db}/meta/system                        → SystemSchema — LEGACY index storage, read-only;
                                          only migrated from on load (see §7.3)
```

- **Triggers have no key of their own.** A row trigger (`CREATE TRIGGER`) is a `TriggerDefinition`
  in `TableSchema.Triggers`, so it is persisted inside the table's own blob and replicated by the
  `CreateTrigger` / `DropTrigger` deltas. The record holds metadata only (type name and the name of
  its installed extension); each node binds it to its own loaded build of that extension at the first
  DML that fires it. See [csharp-extensions.md](csharp-extensions.md).
- **Installed extensions** (`CREATE EXTENSION`) have one key each, `{db}/meta/extension:{name}`, in
  the meta bucket. The `ExtensionDefinition` holds the name, the installed version, the SHA-256 of the
  build, the requirements and the member list, and is replicated by the `CreateExtension` /
  `UpdateExtension` / `DropExtension` deltas. The apply never looks at the node's loaded files, so it
  cannot fail on a node without them; resolution against the loaded builds happens per node, when a
  statement resolves a member. An update replaces the one record, which moves every trigger of the
  extension to the new build at the same schema version.
- Keyed by **immutable `tableId`**, so renaming a table never moves its key.
- `LoadMetaAsync` range-scans `{db}/meta/table:` to rebuild `Schema.Tables`, and lazily
  loads history on demand via `SchemaHistoryLoader` (a row written under an old version
  triggers a history fetch the first time it's decoded).
- Serialization uses UTF-8 + a source-generated `JsonSerializerContext`
  (`MetaJsonContext` / `MetaJsonSerializer`), with a UTF-16 fallback (`DeserializeCompat`)
  for old data.

### 7.3 Indexes: owned by `TableSchema`, replicated through the log, built via the staged coordinator

Indexes are **owned by the replicated `TableSchema`**, like columns:
`TableSchema.Indexes : List<TableIndexSchema>`, persisted inside the same
`{db}/meta/table:{tableId}` blob. `TableIndexSchema` serves two forms (one type, disambiguated
for JSON by a `[JsonConstructor]`):

- **Persisted** (inside `TableSchema.Indexes`): immutable `Id`, `ColumnIds` (immutable column
  ids — rename-safe), `Type`, `State`, `StartOffset` (online-backfill checkpoint). `Columns`
  is empty.
- **In-memory (query/DML)** (inside `TableDescriptor.Indexes`): resolved column `Names`, `Type`,
  `State`. `TableOpener` builds this from `TableSchema.Indexes`, resolving names from `ColumnIds`.
  `Id`/`ColumnIds`/`StartOffset` are intentionally dropped here — code that needs them reads
  `table.Schema.Indexes`.

**Legacy `SystemSchema` (`{db}/meta/system`, `DatabaseIndexObject`)** is read-only: it is
no longer written by index DDL. On open, `MigrateIndexesFromSystemSchema` copies any
not-yet-migrated index objects into `TableSchema.Indexes` in memory; the next index DDL
persists them. `TableOpener` falls back to `SystemSchema` only for descriptors opened before
`LoadMetaAsync` runs.

**Index DDL is replicated and staged.** On a cluster node and on a standalone node,
`CommandExecutor.AlterIndex` and the SQL dispatcher route an **add** through
`ExecuteStagedAddIndexAsync`, which enters the DDL gate for the table
(§4.1) and hands a `SchemaChangeJob{ kind: Index, target: Public }` to the `SchemaChangeCoordinator`
with an `IndexBackfillAsync` delegate wired. The coordinator drives the staged online sequence
(§8.2), releasing the gate's semaphore while the backfill runs:

```
AddIndex(DeleteOnly)  → ack gate → SetElementState(WriteOnly) → ack gate
   → [backfill existing rows into the index, committed]        → SetElementState(Public) → ack gate
```

- `ReplicateAddIndexInStateAsync` emits the initial `AddIndex` delta with `State = DeleteOnly`
  (not a single jump to `Public`). Subsequent steps are `ReplicateElementStateAsync(…, Index)`
  → `ApplyIndexElementState`, which publishes a new `TableSchema.Indexes` list with the entry's
  new state and **does not** bump `TableSchema.Version` (indexes aren't part of row layout). `SchemaReplicator` evicts
  each node's cached `TableDescriptor` on `SetElementState(Index)` so DML rebuilds with the new
  state.
- **Backfill** (`CommandExecutor.BackfillIndexEntriesAsync`, which runs `IndexBackfiller`) fires
  exactly on the `WriteOnly → Public` transition, on
  both the initial run and a resume that starts from `WriteOnly`. Each batch scans
  a run of row ids without a lock, takes an exclusive lock on each row, reads the rows under the
  lock (`KvTableStore.LockAndReadRowsForMutationAsync`), decodes them with *writable* visibility,
  writes the index entries of the whole batch with one lock call and one set call
  (`KvTableStore.PutIndexEntriesBatch(backfillMode: true)`) and commits. The lock is half of
  what makes every entry match a committed row: an unlocked read would let an UPDATE commit
  between the read and the entry write, so the UPDATE removes an entry that does not exist yet,
  writes the entry for its new value, and the backfill then writes the old value's entry, which
  stays as a stale entry. The batch transaction is pessimistic whatever the engine default is;
  under an optimistic default it would take no lock, and a writer that touched any of its rows
  first would abort it at commit. The other half is the **order of the writer's own writes**
  (`KvBatchWriter`): a pessimistic UPDATE or DELETE locks its row before it does anything, but an
  optimistic one takes no lock, and the only thing the batch's lock refuses is its *row write*. An
  optimistic UPDATE that deleted its old index entries first deleted nothing (the entry did not
  exist yet, and Kahuna stages no intent for a delete of a missing key), then waited at its row
  write for the batch to commit, then committed after the batch had written exactly that entry.
  So a root-database UPDATE now writes the row blob (with its new entries) first and deletes the
  old entries second, and an optimistic DELETE deletes the row key in a round trip of its own
  before the entries: the row write is where a conflicting batch is waited out, so the entry it
  wrote is there to be removed, and a batch that arrives after the row write is refused by the
  write intent and reads the row again later. Backfilled entries replicate to followers through
  Kahuna's Raft KV (each node sees the index via `FORCE_INDEX` without rebuilding); the metadata
  converges via the schema delta. Because the backfill commits **before** the `Public` delta is
  proposed, the ack gate on the `Public` version implies backfill-done cluster-wide.
- **Index reads check the row against its entry.** Every read that fetches a primary row through
  an index entry (`IndexEntryCheck`: unique lookups, range and equality scans, IN-list seeks,
  forced index scans and the join leaf scans) compares the entry's key columns with the fetched
  row and skips a row that disagrees, counting it in `camus.index_read.stale_entries` and logging
  it once a minute per index. The planner drops the predicate an index answered from the residual
  filter, so without the check a stale entry surfaced as a row that did not match its `WHERE`.
  This is defence in depth. The ordering above is still required: a covering (index-only) read
  never fetches the row and answers from the entry alone.
- **A lost batch is always retried.** A batch loses only at its locks, before any work,
  when a writer holds one of its rows. `BackfillBatchRunner` retries it after a jittered backoff,
  halving the batch on each loss and doubling it on each win, so the free rows are written while
  the busy ones wait. There is no attempt cap: a writer holds a row for one transaction at most and
  Kahuna expires an abandoned lock with its lease, so every row is free again within a bounded
  time. A table under sustained writes is still indexed; the build is slower and still completes. Only a
  non-retryable error (a duplicate key, a cancellation) ends the build and triggers compensation.
  The fill of an added column uses the same runner (`TableColumnAdder`). The read-only scan that
  lists each batch's row ids is retried under the same policy: Kahuna can refuse a page of it under
  concurrent writes (reported as `CADB0504`), and the scan keeps nothing, so it is run
  again instead of failing the schema change on the busiest tables.
- **Idempotent backfill (no duplicates on resume, none after a concurrent UPDATE).**
  `PutIndexEntriesBatch(backfillMode: true)` makes a re-run safe. On a unique index, the entries that
  answer `NotSet` are read back together — same `rowId` ⇒ this is an idempotent re-write of a row a
  previous partial run already indexed, or of a row an UPDATE already indexed while the index was
  `WriteOnly`, so it is left as it is and the rest of the batch is set without it; a different
  `rowId` ⇒ a genuine duplicate-key violation, so throw `DuplicateUniqueKeyValue`. Only the row id is
  compared, because a covering index stores its INCLUDE values after it.
- **The size of one call is bounded.** A batch goes out in calls of at most 512 entries and 1 MiB
  (`KvStoreConstants.IndexEntryBatchMaxEntries`, `IndexEntryBatchMaxBytes`). A batch of 500 rows with
  one entry each is one call; a GIN index, or an INCLUDE payload of many kilobytes, takes more.
- **A failed build is taken back** (`SchemaChangeCoordinator.TakeBackIndexAsync`). If the staged add
  throws before reaching `Public`, the job is first written again with the target `Absent`, then a
  `DropIndex` delta removes the partial `DeleteOnly`/`WriteOnly` index on every node, the job is
  deleted, and the entries of the committed batches are purged. There is never a *phantom* index
  (schema says it exists, no data) or a partially-public one. A drop that fails, or a crash in the
  middle, leaves the removal job, and the next resume finishes the removal. The removal finds the
  index by id, so it never takes down a later index of the same name, and a resume never takes down
  an index that is already `Public`.

A **drop** outside a transaction is staged too, in the other direction
(`SchemaChangeCoordinator.RunIndexDropAsync`): `Public → WriteOnly → DeleteOnly → Absent`, one
`SetElementState` delta per step, then a background purge of the key space. The rules:

- **The drop job comes first.** `PersistedCoordinatorJob.IndexDrop` is written before the first delta,
  with the index id and the storage id. The steps find the index by id, so a rename before the first
  step does not hide it and a later index of the same name is never touched.
- **No local edit of the schema.** The index leaves each node's schema only when that node applies the
  deltas. A statement that fails part-way leaves the schema of the leader as it is persisted. The drop
  had a two-phase shape before this: phase 1 purged the entries and removed the index from the leader's
  live `TableSchema` before its commit, and phase 2 replicated a `DropIndex` delta. A failed phase-1
  commit left the leader without the index while the checkpoint still had it, and a follower that had
  not applied phase 2 read an index with no entries.
- **The purge starts only when no write can add an entry.** The `DeleteOnly` step fences the writers
  planned before it (§9.1), and the pre-proposal gate of the `Absent` step waits until every live node
  acknowledged `DeleteOnly` (§6). So when the index is `Absent` on the leader, the key space is closed.
- **The job becomes a purge record.** One KV transaction writes the purge record
  `{db}/meta/purge:index~{storageId}~{indexId}` and deletes the job
  (`CoordinatorJobStore.CompleteIndexDropAsync`), so a crash leaves one of the two, never neither. The
  statement then schedules the purge on `DeferredPurgeRunner` and returns. The record is due on a node
  whose schema version is at least the record's `DueVersion` (§9.2, data removal).
- **A failure is finished by the resume.** A failed step leaves the job, and the next resume drives the index the
  rest of the way down (`ResumeIndexDropAsync`). The attempt limit of other jobs does not apply: an index
  left between states keeps its name taken, and only the drop ends that. The one exception is the first
  step: a foreign key can claim the index while it is still `Public`, before a resumed drop takes that step.
  The drop checks the foreign-key rule again before the step, and the `SetElementState` applier refuses a
  `Public → WriteOnly` step of an index that a constraint uses, in log order, on every node. The drop is
  then given up (`StartIndexDropAsync`), and the index and the constraint stay.
- **Every live node, not a quorum, before the purge record.** Each step's pre-proposal gate settles the
  step before it on every live node, but the last step's own gate accepts a quorum. So after `Absent` the
  drop waits for full convergence (`RequireEveryLiveNodeAppliedAsync`) before it writes the purge record
  and the statement returns. A timeout leaves the job for the resume.
- **The handover is followed by index id.** A driver that lost the leadership waits until the job key no
  longer holds the drop of its index, and then checks that the index with that id is gone
  (`AnswerFromHandedOverIndexDropAsync`). A `CREATE INDEX` of the same name right after the successor
  finished cannot make it report a failure.
- **The table is held for the whole drop.** The drop holds the table for all its steps (§4.1) and takes the
  DDL gate for each proposal only, so DDL on other tables runs between the steps.
- **A same-name job settles the drop first.** `RunJobAsync` reads the job key before it writes a new job.
  A drop job of an earlier index that is already gone is finished (its purge record replaces it); a drop
  job whose index is still in the schema refuses the new statement with `ConcurrentSchemaChange` until the
  resume finishes it. A run that fails before it wrote its own job (`SchemaChangeCoordinator.JobRecorded`)
  takes nothing back, so it never writes over the earlier drop's job.
- **A table drop keeps the purge of an unfinished drop.** `DeleteCoordinatorJobsForTableAsync` replaces the
  job of a drop whose index is gone or not `Public` with its purge record, in the drop's own transaction.
  A `RELINK` restores only `Public` indexes (`SchemaChangeEntryFactory`), so no index comes back between
  states with no job to finish it.
- **The statement checks the table it resolved.** The table is opened again under the gate, and a table id
  that changed (a drop and a create of the same name in between) refuses the drop with
  `ConcurrentSchemaChange`.

The index of a foreign key that failed validation is dropped the same way, from inside the job of the
constraint, which already holds the table (`SchemaDdlService.DropIndexWithinGateAsync`).

**The backfill is checkpointed and resumable.** `BackfillIndexEntriesAsync` processes rows in
bounded batches (`IndexBackfiller.BatchRows`, currently 500 rows scanned per batch; a batch that
loses its locks is halved, and its parts commit one by one in row order). After each full batch
*commits* in full, it invokes a checkpoint callback supplied by the coordinator, which persists
the last processed rowId into `PersistedCoordinatorJob.StartOffset`. A leader-change resume reads
that offset and restarts the scan via `ScanRows(afterRowId:)`, skipping the rows already indexed
rather than rebuilding from row zero. Two ordering/accounting details make this safe:

- **Commit before checkpoint.** Each batch's index entries are committed *before* `StartOffset`
  advances, so a crash in that window re-runs at most the last batch — and the idempotent
  `backfillMode` re-write (above) makes that harmless (no duplicates, no skips).
- **Attempts preserved.** The checkpoint write rebuilds the persisted job with the *current*
  resume-attempt count, so persisting progress mid-resume does not reset the attempt budget that
  bounds poison-job retries (§8.2).

> **Note on the final batch.** Only full batches checkpoint; the trailing partial batch does not
> (completion is signalled by the element reaching `Public`, not by a stored offset). A table
> whose row count is an exact multiple of the batch size performs one extra empty scan/commit at
> the end — harmless.

### 7.4 Positional row encoding & why renames are free (`RowEncoder`)

Rows are stored as `byte[]` values keyed `{dbId}:{tableId}|r/{rowId}`. The wire format is
**positional**: a 4-byte schema-version header, then the values of the columns **in schema order**
(`CompiledRowCodec`) — no column names in the bytes. The row id is not in the value: it is in the
KV key. Index entries are keyed
`{dbId}:{tableId}|i:{indexId}/...`.

Therefore:
- **Renaming a column/table/index** changes only metadata. No row or index bytes move.
- **Decoding must use the row's own schema version for byte *layout*** (which columns, in
  what order, of what type) but the **current** schema for *visibility* (which columns the
  caller may see).

`RowEncoder` implements exactly this split:

- `Encode(schema, row, rowId)` writes the version header and writes a value only for
  **writable** columns (`WriteOnly`/`Public`); `DeleteOnly`/`Absent` columns get a Null
  slot.
- `Decode* (...)` reads the version header, fetches the **history layout** for that version
  (`GetSchemaHistory[Async]`), and for each column maps it to the **current** column via
  `FindCurrentColumn` (by immutable `Id`; name-fallback **only** for legacy Id-less rows).
  Visibility is then:
  - `DecodeAsync` → `PublicOnly` (user-facing reads see only `Public`).
  - `DecodeWritableAsync` → `Writable` (update/delete internals also see `WriteOnly`,
    so those values are preserved on rewrite and writable indexes stay maintained).

**The names of a decoded row.** A decoded row holds each value under the name that the column has in the
layout the statement **bound**, and never under the name in the layout the row is stored in. A rename gives
the past layouts the new name at once, while a running statement still looks for the name of its own text.
Three rules keep the two apart:

- `TableSchemaHistory.PublishedColumns` keeps the names that a layout was published with. The decoder takes
  its names from there, by the version that the statement passes.
- `TableSchema.Layout` is one immutable object (`TableLayout`: version, columns, version of the last column
  rename). A SELECT takes it at the bind (`BoundTableSource.Layout`), and every name lookup of a running plan
  reads it: the key types of an index, the `INCLUDE` columns, the large values to fetch.
- The planner reads the open table, whose index names are resolved once at the load. It compares the rename
  version of the bound layout, of the open table and of the schema, and refuses the plan when they differ
  (`QueryPlan.RequireBoundNames`). A SELECT then binds and plans again before its first row; another statement
  gets the retryable `CADB0502`.

**A row ahead of the node.** A node writes rows with a new layout as soon as it applied the schema change, so
another node can read such a row some milliseconds before it applies the same change. The history key of the
layout is written after the change, so storage may not have it either. The decoder then asks again until the
layout arrives, for up to 2 s, and after that fails with the retryable `CADB0504`. A version that is not above
the version of the node and has no record stays `CADB0014`: the catalog is damaged.

The `Id`-first / legacy-only-name-fallback rule prevents a dropped-then-re-added same-name
column from resurrecting stale bytes (the re-added column has a different `Id`, so old rows
correctly read it as absent).

---

## 8. Online schema changes (element states)

`SchemaElementState { Absent, DeleteOnly, WriteOnly, Public }` models the CockroachDB/
Yugabyte staged rollout of an add/drop so concurrent DML on other nodes never loses writes
or sees half-built structures.

**The state diagram.** An element (a column or an index) moves through these four states. Each
**edge is one `SetElementState` delta** (the very first edge of an add is the `AddColumn`/
`AddIndex` delta that creates the element directly in `DeleteOnly`). The rule that lets you
*take* an edge is always the same: the delta must be **committed in Raft and acked by every
live node** — i.e. the cluster must converge on that step — before the next edge is taken. That
convergence gate (driven by the coordinator, §8.2) is what keeps the cluster within the
two-version window the whole time.

```
                     ADD  ───────────────────────────────────────────────►
                 (1)              (2)                  (3) backfill + (4)
        ┌────────┐      ┌────────────┐         ┌────────────┐         ┌────────┐
        │ Absent │─────►│ DeleteOnly │────────►│ WriteOnly  │────────►│ Public │
        │ r✗ w✗  │◄─────│  r✗ w✗(*)  │◄────────│  r✗ w✓     │◄────────│ r✓ w✓  │
        └────────┘      └────────────┘         └────────────┘         └────────┘
                     ◄───────────────────────────────────────────────  DROP
        r = readable by user queries   w = writable by DML   (*) DeleteOnly: delete-time only

  Edge        Delta emitted                 Extra work / why the step exists
  ─────────────────────────────────────────────────────────────────────────────────────────
  (1) →DelOnly  AddColumn / AddIndex         Element exists in the catalog but is invisible and
                (State=DeleteOnly)           inert; no node reads or writes it. Establishes the
                                             element on every node before anyone depends on it.
  (2) →WriteOnly SetElementState(WriteOnly)  DML now *maintains* the element (writes the column,
                                             updates the index) but no query *reads* it yet — so
                                             new writes are captured before backfill runs.
  (3) backfill   (no delta; a committed      With the element WriteOnly everywhere, existing rows
                 data write before edge 4)   are filled in: column defaults are materialized /
                                             index entries are built. Runs once, on the leader.
  (4) →Public    SetElementState(Public)     Backfill is done and every new write is already
                                             maintained, so the element is safe to read. It
                                             becomes visible to queries.
  DROP (reverse) SetElementState(…) per step Mirror image: Public→WriteOnly (stop reading)
                                             →DeleteOnly (stop writing, delete-time only)
                                             →Absent (DropColumn / DropIndex removes it).
```

So the canonical sequences are:

```
AddColumn:  Absent → DeleteOnly → WriteOnly → (backfill defaults) → Public
AddIndex:   Absent → DeleteOnly → WriteOnly → (backfill entries)  → Public
DropColumn: Public → WriteOnly → DeleteOnly → Absent
DropIndex:  Public → WriteOnly → DeleteOnly → Absent → (background purge of the entries)
```

**Why each intermediate state is necessary.** The danger in a distributed add is the two-version
window: while the change rolls out, one node may be a version ahead of another. `WriteOnly` exists
so that a node already running the change *captures* writes the lagging node's clients still send,
**before** backfill scans existing rows — otherwise a row inserted mid-backfill could be missed.
`DeleteOnly` exists for the symmetric drop case (and the start of an add): the element must be
*maintained-on-delete* before it can be fully writable, and fully gone only after no node still
reads it. Skipping a state would reintroduce exactly the lost-write / half-built-read races the
ladder is designed to prevent.

State semantics (`SchemaElementStateRules`):

| State | Readable (user) | Writable (DML) |
|---|---|---|
| `Public` | ✅ | ✅ |
| `WriteOnly` | ❌ | ✅ |
| `DeleteOnly` | ❌ | ❌ (delete-time only) |
| `Absent` | ❌ | ❌ |

`SetElementState` is the `SchemaOp` that advances one element across **adjacent** states
(validated transitions; same-state is a no-op that does not bump version/history). It carries
a `SchemaElementKind` so the same delta drives a column or an index (§3). Transitions are only
ever adjacent — there is no "Absent → Public" shortcut, which is what forces every add/drop
through the full convergence-gated ladder above.

### 8.1 DML honors states

All read/write paths respect the visibility/writability table above:

- `RowEncoder` encodes only writable columns; decodes with current-state visibility (§7.4).
- Insert/update target validation rejects non-writable columns; update/delete reload a
  **writable** row view so `WriteOnly` data survives a rewrite.
- Query binding/planning and `SHOW COLUMNS/INDEXES/CREATE TABLE` expose only `Public`
  elements (`SchemaElementStateRules.IsReadableIndex/IsWritableIndex` centralize the composite
  "index + all its columns" check).
- DML/read transactions **pin** each touched table's `(version, identity)` and the commit path
  rejects the transaction if the schema moved underneath it (see §9). A write statement also pins
  the table's **write shape**, so a transaction that staged writes before an index or a constraint
  existed cannot commit after it (see §9.1).

This is what makes the staged rollout safe: while a column is `WriteOnly` on the node running
the change and `Public`/`DeleteOnly` on another (the two-version window), concurrent DML on
either node neither loses a write nor reads a half-built element.

### 8.2 The online-schema coordinator

`SchemaChangeCoordinator` is the component that **drives** the staged sequence — it turns a
high-level intent ("add column X", "build index Y") into the successive `SetElementState`
deltas, waiting for the cluster ack gate between each one. It runs **on the schema leader**
(followers forward DDL via §5.3), in cluster mode and on a standalone node: a standalone node has a
one-node schema log, and its job record lets a restart finish or remove a column whose fill did not end.

**Job model & drive loop.** `RunJobAsync(database, SchemaChangeJob{ table, element, kind,
targetState }, columnDefinition?, indexBuildInfo?)`:

1. Compute `current = GetCurrentElementState(...)` (reads `Columns` or `Indexes` per kind) and
   the adjacent-transition `path` from `current` to `targetState` (forward for adds, reverse
   for drops). Empty path ⇒ already at target ⇒ no-op.
2. Persist the job durably (`PersistCoordinatorJobAsync`, attempt 0) **before** driving, so a
   leader change can resume it.
3. `DriveToTargetAsync`: for each `nextState` in `path`, emit one delta and let
   `ReplicateAndWaitLocalApplyAsync` enforce the `FromVersion` ack gate (§6.2) — so every live
   node has applied step *k* before step *k+1* is proposed (the two-version invariant for
   multi-step sequences). The first step of an add (`Absent → DeleteOnly`) calls
   `ReplicateAddColumnInStateAsync` / `ReplicateAddIndexInStateAsync`; subsequent steps call
   `ReplicateElementStateAsync(…, kind)`.
4. On success the durable job is deleted; on failure it is left for resume (the `finally` only
   deletes it once `current == targetState`).

**Backfill hook.** Just before the `WriteOnly → Public` transition (while `current` is still
`WriteOnly`, before reassignment), the coordinator invokes the matching delegate:

- **Column:** `BackfillAsync(db, table, columnInfo)` →
  `CommandExecutor.BackfillColumnDefaultsAsync` re-encodes existing rows so the new column's
  default is physically materialized (not just read-time injected) before it becomes readable.
- **Index:** `IndexBackfillAsync(db, table, indexBuildInfo, startOffset)` →
  `CommandExecutor.BackfillIndexEntriesAsync` (see §7.3).

**Earlier writers settle first.** Before any of these delegates reads the table, the coordinator
waits for a **full-convergence** ack of the current schema version (`RequireEarlierWritersSettledAsync`).
The `WriteOnly` step makes *new* statements maintain the element, but a transaction that wrote the
table before that step did not, and the backfill reads committed rows only. An ack now means "applied,
and no commit planned before the change is still in flight on this node" (§9.1), so after the wait
every such write is either committed, and visible to the backfill, or can never commit. The quorum
backstop is not enough here: a node outside the majority can still hold such a commit. The `Public`
proposal requires the same full convergence anyway, so the wait adds no new way to stall.

Firing the backfill at exactly this point means it runs **after** `WriteOnly` is committed (so
`RowEncoder.Encode` already includes the column / the index accepts writes) and **before**
`Public` is committed (so existing rows carry the value before the element is visible). It fires
on both the initial run and a `WriteOnly`-start resume, closing the crash window between the
`WriteOnly` ack and the backfill commit.

**The gate during the drive.** The coordinator takes the database's DDL gate (§4.1) for the state
read, the job record and each delta, and holds the table for the whole job. The settle wait and
the backfill, the validation pass of a foreign key or a row constraint, run with the gate's
semaphore **released**, so DDL on the other tables of the database proceeds while they run; a
compensation inside that phase (a column taken back, a foreign key removed) takes the semaphore
again before it proposes. A statement that hands the job over passes `gateHeldByCaller: true` and
finds the semaphore held again on return, so its own compensation and its `finally` release are
balanced; the resume passes nothing and gets it back released.

**Persistence & leader-change resume.** The durable job is `PersistedCoordinatorJob`
(`{db}/meta/coordinator:{tableId}~{elementName}`): table, element, `targetState`, `ElementKind`, the column fields
(`ColumnType/NotNull/Default`) or index fields (`IndexId/IndexColumnIds/IndexType/StartOffset`),
and an `Attempts` counter. Three triggers run `ResumeJobsAsync` on the schema leader
(`CoordinatorResumeTrigger`), and any one of them is enough to reach a job:

- **The leader election.** `SchemaReplicator` registers a leader-change callback
  (`RegisterSchemaLeaderCallback` → `EmbeddedKahuna.OnLeaderChanged`) when the database opens; when
  this node wins the schema leadership it resumes. This trigger alone re-reads an empty job list for
  a short while: `OnLeaderChanged` can fire before the new leader's KV state machine has applied
  every committed entry, so the job written by the previous leader may not be visible on the first
  read.
- **The open.** `DatabaseOpener` resumes, in the background, the jobs of a database that opens on a
  node that already leads its schema partition, in both modes. A standalone node leads once, when it
  starts, before any database is open. A cluster node that restarts can win the partition seconds
  before the first request opens the database, which is what a rolling kill produces: the callback
  is then registered *after* the election it needed, and without the open-time resume the job sat
  until the next leadership change, which may never come (an index left `WriteOnly` for good,
  "already exists" to `CREATE` and missing to every query).
- **The sweep.** `CoordinatorJobSweeper` runs every `coordinator_job_sweep_interval_ms` (10 s) on
  every open database this node leads: one local leadership check per database, one small KV scan of
  the job records on the databases it leads, and a resume of whatever it finds. It backs up the two
  triggers above and is the only retry of a resume that failed on a transient (a peer down during
  the ack wait, a forward cut by the kill of its target). A statement waiting for a job it handed
  over (`AnswerFromHandedOverJobAsync`) is a fourth caller, for the node that leads again. Before the
  leadership check, the same tick repairs the lost checkpoint of a degraded database on any node (§10).
  After it, on a database this node leads, the tick writes the full checkpoint when the stored version
  is below the version this node applied, the checkpoint of an entry whose proposer stopped after the
  commit (§10).

One resume runs at a time per database on a node. The triggers overlap by design, and two resumes
running together would each pick the same job up, bump its attempts twice and run two backfills over
the same rows; so a request that finds a resume running marks it pending and returns, and the
running resume reads the jobs again before it ends. A caller turned away cannot assume the work is
done when its call returns.

Each resume:

- Loads all persisted jobs and skips a job whose table a staged change holds on this node (a
  statement is driving it right now) and a job whose last attempt failed here and is still inside
  its backoff.
- For each job: reconstructs `ColumnInfo`/`IndexBuildInfo` (index column **names** are resolved
  from the persisted immutable `ColumnIds` against the current schema), recomputes the remaining
  path from the *current* element state, bumps and persists `Attempts` **before** driving (so a
  crash mid-resume still counts against the budget), and re-drives to target.
- A failed attempt is retried after a node-local backoff that doubles per attempt
  (`ResumeRetryBackoff` 5 s up to `ResumeRetryBackoffMax` 2 min), so the sweep cannot burn the
  budget in a few ticks. A job that keeps failing is abandoned after `MaxResumeAttempts` (8), some
  six minutes of retries with the defaults: it is deleted and logged loudly, so a poison job
  can't loop forever. A column or a foreign key stays in its current state and must be
  dropped by hand before it can be created again. An index build is taken back (§7.3), and at once
  when the failure is a duplicate key, which no later attempt can change. A CHECK or NOT NULL job
  removes its constraint when it is abandoned. Those constraints have no element state, so a
  constraint kept after the job is gone would look valid over rows nobody proved.
- A resume that finds no job logs that for an election or an open, so a resume that saw nothing
  shows in the log next to the event that caused it; the sweep is silent when there is nothing.

**The record is fenced by the schema-leader term.** The schema log refuses a proposal from a node that
no longer leads, but the job record, a checkpoint and a take-back intent are ordinary KV writes, and
the fill's batches are ordinary KV transactions. A driver that lost the leadership without noticing
(a paused process that wakes) used to keep filling beside its successor and could record a take-back
over the job the successor was driving to `Public`. Now:

- Every record write carries `PersistedCoordinatorJob.LeaderTerm`, the term the writer read
  (`EmbeddedKahuna.SchemaLeaderTerm`) when it took the job on: the statement's run at its first
  persist, the resume at its attempt bump. `CoordinatorJobStore` reads the stored record under the
  key's lock and refuses a write or a delete whose term is older than the stored one
  (`CoordinatorJobTakenOverException`). A writer that states no term (zero: a record from before the
  field, a cleanup that acts on no leadership) is not fenced.
- The coordinator registers `EmbeddedKahuna.RegisterSchemaLeadershipLostCallback` for the long
  phase and cancels the fill or the backfill when its node stops leading, so the former driver stops
  at its next batch. Row correctness never depended on this: every batch locks and re-reads its rows,
  and the successor's batches do the same, so no row is filled twice. The cancellation keeps the
  former driver from fighting the successor for row locks, and stops it promptly.
- A driver whose job failed after the term moved, or whose record write was refused, does not take
  the element back and does not report the failure as its own. `RunJobAsync` releases the gate and
  waits for the job's outcome (`AnswerFromHandedOverJobAsync`): it returns normally when the
  successor brought the element to the target, and throws `SchemaChangeHandedOverException`, with the
  failure the successor recorded in the take-back intent (`FailureCode`/`FailureMessage`), when the
  successor took it back, or when the job is still in progress after `HandoverOutcomeWait`. The
  statement's compensation does not run on that exception: the change is not its to undo. A node that
  leads again in a newer term, with nobody holding the table, drives the record itself through the
  resume. Before this, a step refused as not-leader reached the client as `CADB0504` "nothing was
  committed, retry the statement", and a retrying client met `Duplicate column` for a change its own
  statement had made.

**Adds start in `DeleteOnly`.** Because the coordinator exists, `AddColumn`/`AddIndex` never
land directly in `Public`. The entry points
(`AddColumnAsync` / `ExecuteStagedAddIndexAsync`) hand the coordinator a job with
`targetState = Public`, and the staged path carries the element through
`Absent → DeleteOnly → WriteOnly → [backfill] → Public`. An interrupted add therefore leaves the
element in a valid intermediate state that resume completes — never a stuck half-add.

### 8.3 Foreign keys: a shorter ladder

A foreign key is an element too (`SchemaElementKind.ForeignKey`), with a shorter ladder. It is
a rule that the DML enforces and a validation pass proves, with no data for a backfill to fill in:

```
ADD:   Absent ──AddForeignKey──► WriteOnly ──(ack gate, validation pass)──► Public
DROP:  Public ──SetElementState(Absent)──► Absent        (then the owned index is dropped)
```

| State | Child side enforced | Parent side enforced | Trusted (SHOW CREATE TABLE) |
| --- | --- | --- | --- |
| `Absent` | No | No | No |
| `WriteOnly` | Yes | Yes | No |
| `Public` | Yes | Yes | Yes |

- **No `DeleteOnly`.** A constraint has no data of its own to keep on delete.
- **`WriteOnly` comes before the validation.** In the two-version window a node on the old
  version enforces nothing, and can delete a parent while another node inserts its child. The
  validation pass (`ForeignKeyValidationPass`) runs only after every live node acked `WriteOnly`,
  so it sees any orphan from the window, and none can form after it. The ack also covers
  transactions: a write of the child or the parent that was staged before `WriteOnly` cannot commit
  after the pass (§9.1).
- **DROP is one step**, because an early stop of enforcement is always safe.
- **`WriteOnly` is a safe resting state.** After a leader change the constraint stays enforced
  but untrusted, and the resumed coordinator job finishes the validation.
- **A state change does not bump `TableSchema.Version`**: a constraint is not part of the row
  encoding.
- **Apply-time checks** run in `ForeignKeyDeltaApplier` and `ForeignKeyDependencyRules`, in log
  order: the definition resolves, the name is free across CHECK, NOT NULL and FOREIGN KEY, no cycle
  is closed, and DDL that a constraint depends on (DROP TABLE, TRUNCATE, DROP COLUMN, TTL) is
  refused. A check before the proposal is not enough: only the log orders an ADD against a
  concurrent DROP TABLE of its parent on another node.
- **The published graph.** `Schema.ForeignKeys` is an immutable `ForeignKeyGraph`, rebuilt with
  the relation-name index on every apply, load and freshness repair, before the version advances.
  DML reads the plans from it, so a parent finds its children without the child table being open.

The user-facing description is [foreign-keys.md](foreign-keys.md).

---

## 9. Schema-version pinning (transaction-level safety)

A DML/read statement opens the table, captures `table.Schema.Version`, and **pins** it on
its `KvTransaction`:

```csharp
// SelectStatementExecutor.PinSchemaVersion
string resource = $"{database.Id}/{table.Id}";
tx.PinSchemaVersion(
    resource,
    table.Schema.Version,
    currentVersion: () => CatalogSchemaOf(database, table).Version,
    isStillValid:   () => database.Schema.Tables.TryGetValue(table.Name, out var cur)
                          && cur.Id == table.Id);
```

`CatalogSchemaOf` returns the `TableSchema` that the catalog holds now for the relation, found by the
table's name and id.

At commit, `KvTransactionsManager.CommitAsync` calls `tx.TryValidateSchemaPins()`, which:

1. runs `isStillValid` first → catches **drop / drop+recreate / rename** (the table is gone
   or now has a different `Id`), then
2. compares `currentVersion()` against the pinned version → catches **add/drop column,
   element-state** changes.

If either check fails the commit is refused with the retryable `CADB0502` (`TransactionConflict`),
and the manager rolls the transaction back first, exactly as the write-shape fence does (§9.1): the
check runs before any commit request leaves the node, so nothing the transaction staged can have
landed, and a client that follows the retry contract replays from `BEGIN` against the new version.
A later statement of the same transaction that finds the table at another version than the pinned
one is refused at the statement with the same code (`KvTransaction.PinSchemaVersion`). (Transparent
retry inside the server is a future-work item — see §13; today the client does the replay.)

The pin reads the current version from the catalog, and never from the `TableSchema` object that
the statement was planned with. The two are the same object after a single schema statement:
`ApplyAlterColumn` and `ApplyElementState` change the object in place (`Version++`). They are
different objects after the publish of a change set (§9.2), which installs a new `TableSchema` for
each table it changes and leaves the old object at the version it had. A pin that read the old
object would let a transaction commit, or open its private schema, on a layout that another
transaction changed after it read the table.

The first schema statement of a transaction runs the same check right after it got the DDL lock
(§9.2), so a change that committed while the statement waited for the lock refuses it.

**Views.** A view expands into a derived table before the statement binds, so the table pins cover
the tables under the view and none of them covers the view. With `transactional_ddl_enabled` on, a
statement also pins each view it expands, the views named inside view bodies included, and each
view a write goes through (`SelectStatementExecutor.PinViewDefinition`). The pin holds the view's id
and `ViewSchema.Generation`, which every change of the view advances: `CREATE OR REPLACE VIEW`,
`ALTER VIEW ... RENAME TO`, a change of owner and `COMMENT ON VIEW`. A dropped view, and a view
dropped and created again under its name, fail the pin by id. The refusal is the same `CADB0502`,
at the commit, at the first schema statement of the transaction, or at a later statement of the
transaction that reads the view again.

Take a transaction that reads a list from a view and replaces the view with the list plus one entry.
Two such transactions that read the same list cannot both commit: the second one's first schema
statement is refused, and its retry from `BEGIN` reads the list the first one committed.

Two cases take no view pin:

- A transaction that has already changed the schema. It holds the DDL lock, and its statements and
  its commit are refused when the shared schema moved from the base of its private copy (§9.2).
- A schema statement that reads a view in its own source (`CREATE VIEW`, `CREATE TABLE ... AS
  SELECT`, `REFRESH MATERIALIZED VIEW`). It holds the DDL lock while it runs.

A sequence or a function that a statement resolves is not pinned. A transaction that reads one and
then changes it must send a schema statement first, which takes the DDL lock, and read after it.

Read queries capture the visibility version at **plan time** (`QueryPlan.TableSchemaVersion`,
and per-alias `TableSchemaVersionByAlias` for joins) and decode against it, so a long scan
sees a consistent schema snapshot even if an `ALTER` lands mid-stream. Read-only autocommit
SELECTs don't run the commit-time validation step (they have a consistent snapshot already).

### 9.1 The write-shape fence (transactions that span a schema change)

The version pin above watches the **row layout**. An index and a constraint are not part of it:
`CREATE INDEX`, `ADD CONSTRAINT ... FOREIGN KEY`, `ADD CONSTRAINT ... CHECK` and `SET NOT NULL` leave
`TableSchema.Version` alone. The staged rollout (§8) waits for every *node* to apply each step, but a
*transaction* can stay open across any number of steps. Without a second guard this happens:

```
T:    BEGIN; INSERT INTO weather ... ('atlantis')      -- planned without the index; row staged
DDL:  CREATE INDEX weather_city ON weather (city)       -- WriteOnly, backfill, Public; returns
T:    COMMIT                                            -- succeeds: a row with no index entry
```

The backfill reads committed rows only, so it cannot see the staged row, and the insert wrote no
entry because the index did not exist when it was planned. The index is incomplete for good. The
same shape lets an orphan child, or the delete of a referenced parent, commit after a foreign-key
validation pass.

The **write shape** of a table is everything a write must maintain or obey beyond the row itself:
the indexes that take entries, the foreign keys enforced on either side, the CHECK and NOT NULL
constraints. The fence makes one rule hold: *the writes a transaction staged for a table commit only
if the table gained no write duty since they were planned.* It has three parts.

**1. The pin.** Each database has a node-local `WriteShapeClock`. A write statement (INSERT, UPDATE,
DELETE, INSERT ... SELECT, through SQL or the row API) reads the clock's epoch **before it opens the
table**, and pins the table with it (`SelectStatementExecutor.PinForWrite` →
`KvTransaction.PinWriteShape`). The first pin of a table wins: a later statement may plan against a
newer shape, but the first statement's writes are still staged. Reads take no pin.

**2. The stamp.** When a node applies a delta that adds a write duty, it stamps the affected
`TableSchema` with a new epoch (`SchemaReplicator.ApplyAsync` → `WriteShapeDeltaRules.Resolve` →
`WriteShapeClock.Advance`). A foreign key stamps the child **and** the parent; a `CREATE TABLE` that
declares foreign keys stamps each parent. At commit,
`KvTransaction.TryEnterCommit` compares each pin with the stamp; a stamp later than the pin refuses
the commit with the retryable `CADB0502`, and the manager rolls the transaction back. Two orders make
this sound, and both are deliberate:

- The stamp comes **after** the schema mutation, the foreign-key graph rebuild and the descriptor
  eviction. A statement that reads the new epoch is then certain to plan with the new shape.
- `Advance` writes the stamp **before** it publishes the epoch. A statement that read the old epoch
  is then certain to find the stamp at commit.

**3. The drain.** A stamp cannot refuse a commit that passed its gate *before* the stamp and has not
landed yet. `TryEnterCommit` therefore checks the pins and moves the transaction to `Finalizing` in
**one critical section**, and the apply looks for such commits under the same lock, after the stamp
(`KvTransactionsManager.WaitForCommitsPlannedBeforeAsync`). Every commit falls on one side: the apply
sees it and waits for its outcome, or it sees the stamp and is refused. The apply itself never
blocks — it runs inside the schema partition's commit pipeline, which a commit may need — so the wait
is attached to the node's **ack** instead: `DatabaseDescriptor.PublishSchemaApplied` sends the ack for
a version only when the drain of that version, and of every earlier version, has completed. The
coordinator's full-convergence wait before a backfill or a validation pass (§8.2) is what turns
those acks into "the whole cluster is past the earlier writers".

Which deltas stamp is decided in one place, `WriteShapeDeltaRules`. Only **additions** stamp: a new
index (unless the proposer already maintains it in memory, as the build of an index inside a
transaction does in its private schema), an index
or foreign key that moves to `DeleteOnly`/`WriteOnly`, a new CHECK, a `SET NOT NULL`. Drops of an
element, renames, comments, the step to `Public` and column changes (already covered by the version
pin) do not. A `SchemaOp` the rules do not list **does** stamp, so a new operation is safe until
somebody decides it adds nothing.

The drop of a table stamps it too. The version pin refuses a commit that reaches its gate after the
apply, but a commit that passed the gate before the apply can still land in the dropped table's key
spaces, and a drop without retention purges those key spaces. The stamp makes the node report a fence
on the table until such commits ended, and the purge waits until every live node reports the drop
applied with no fence on the table (§9.2, data removal), so no commit lands after the purge verified
the key spaces empty. A refused drop removes nothing and stamps nothing.

**A validation scan must come after the enforcement.** The fence only refuses
writes that were planned before the stamp. A write planned and committed between a scan and a later
install of the constraint has no pin older than any stamp, and nothing checks it. So every operation
that proves existing rows (an index backfill, a foreign-key validation, a CHECK or NOT NULL scan)
first makes new statements maintain or obey the element, then waits for the earlier writers, then
reads.

The fence waits for **commits in flight** only. It does not wait for open transactions: the commit of
a transaction that wrote the table before the change is refused instead. An index backfill and a
column fill also lock each row, so they wait for an open transaction that holds one. Only DDL on the
same table waits with them (§4.1).

Limits of the fence:

- **It is node-local and in memory, so a node that the leader skips must not write.** The schema
  lease (§6.2) enforces this: the leader skips a node it cannot reach only after that node's lease
  ran out, and a node without a valid lease runs no statement and commits no write. A node that was
  cut off while an index was built takes its lease again, reloads the schema, and only then writes.
  What the lease does not cover: a commit attempt that began under a valid lease and is still inside
  Kahuna when the lease runs out (the margin is 5 s by default), and clocks that differ by more than
  the margin. The strict lease (`schema_ack_live_node_lease_ms: -1`) has neither limit, at the price
  of DDL that stalls while a node is down.
- **A commit with an unknown outcome blocks the schema changes that read its table until it has an
  outcome.** A commit that returned the non-terminal `CADB0509` stays in flight until the client
  resumes it or the node that ran it gets its outcome (§6.2). This is the usual state of a commit whose
  coordinator node died or was cut off during the commit. It lasts as long as the coordinator's node
  cannot be reached, and a few seconds more.
  The node reports the schema version as applied and reports the commit as a fence on the tables it
  wrote (§6.2). A change that must read one of those tables is refused rather than read too early: an
  index build, a column fill, a constraint validation, the purge of dropped data, and the `COMMIT` of a
  transaction whose schema changes touch the table, which is refused with a retryable code and whose
  change set is aborted. The refusal comes at once when the client of the commit has left it for a
  second or more (the fence is stalled, §6.2), and at the gate timeout while an attempt of the commit
  still runs. Every other schema change of the database runs, and so does every statement on the table.
  An index build, a column fill or a CHECK or NOT NULL validation that is refused this way answers the
  retryable `CADB0504` and names the nodes that hold such a commit. The statement takes its element back,
  and the rollback of a transaction removes the element it staged, so the statement can run again; it
  passes once the commit has its outcome. `ADD FOREIGN KEY` outside a transaction is the exception: its
  constraint stays enforced in `WriteOnly`, and the resume of its job validates and publishes it once
  the commit has an outcome. That refusal answers the non-retryable `CADB0099` and says so
  (`SchemaChangeCoordinator.RequireEarlierWritersSettledAsync`).
  The node drops the fence when the commit has an outcome, or when the transaction is older than the
  session ceiling plus the coordinator's reclaim grace (`KahunaSessionLifetime`): past that age nothing
  the session started can still arrive. The ceiling is the larger of `kahuna.max_transaction_timeout_ms`
  (300 s) and `max_serializable_transaction_lifetime_ms` (1 hour by default), and the grace is 30 s, so
  the bound is 3,630 s with the default settings and 330 s when the serializable lifetime is 300 s or
  less. A positive `abandoned_transaction_release_after_ms` replaces the derived age. That age is the
  bound for a commit that no attempt can end: Kahuna aborts a transaction whose session no node holds
  at the transaction's record, and the node's own attempts end a commit whose session lives on a node
  it can reach again.
- **A freshness reload (§6.4) retires every `TableSchema` instance**, so each transaction that wrote
  a table before the reload is refused at commit. The node missed deltas, and nothing says what the
  transaction lacks.

Tests: `TestSchemaChangeSpanningTransactions` (single node and shared node),
`CamusDB.Cluster.Tests/TestClusterSchemaChangeSpanningTransactions` (the transaction on a follower,
the change on the leader), `CamusDB.Cluster.Tests/TestClusterSchemaChangeBesideUnsettledCommit` (a
commit with no outcome on one node, the schema changes that run and do not run beside it, and the
refusal at once when its client left it) and `TestSchemaAckScopes` (the report, its merge, each scope
of the gate, and the stalled mark). The schema lease: `CamusDB.Cluster.Tests/TestClusterSchemaLease`,
and `TestClusterIndexBuildUnderOptimisticWrites` for an index created while a node is cut off.

### 9.2 Schema changes inside an explicit transaction

With `transactional_ddl_enabled` on, a schema statement inside an explicit transaction becomes part of
that transaction, with the PostgreSQL rule: the statements after it in the same transaction see the
change, other transactions see nothing of it until `COMMIT`, `COMMIT` makes the change visible
together with the rows, and `ROLLBACK` undoes both. The setting is on by default. When it is off, a
schema statement commits at once in a transaction of its own.

The same protocol runs on a single node and in a cluster, because both keep the schema in a schema
log (a single node has a one-node Raft schema log).

#### Statement classes

`DdlStatementClasses` maps each schema statement to one class:

| Class | Inside an explicit transaction, setting on |
|---|---|
| Metadata-only (CREATE/DROP/RENAME TABLE, CREATE TABLE … AS, DROP/RENAME COLUMN, DROP/RENAME INDEX, DROP CONSTRAINT, DROP NOT NULL, SET STORAGE, ALTER TABLE SET/RESET, COMMENT ON, views, materialized-view rename and drop, sequences, triggers, functions, extensions) | Part of the transaction. |
| Staged (ADD COLUMN, CREATE INDEX, ADD UNIQUE, ADD PRIMARY KEY, ADD CHECK, SET NOT NULL, ADD FOREIGN KEY) | Part of the transaction; see "Staged changes" below. |
| Irrevocable (TRUNCATE, REWRITE STORAGE, CREATE MATERIALIZED VIEW, REFRESH, RELINK) | Refused with `CADB0538`. TRUNCATE, REWRITE STORAGE and ALTER SEQUENCE … RESTART are refused with the setting off too. |

`DROP TABLE` inside a transaction uses the deferred drop, which keeps the rows and index entries, so
a rollback has nothing to restore. Its orphan record is built from the relation as it was right before
the drop in the change set, so a table the same transaction created or altered stays relinkable with
the layout its rows were written with. `DROP TABLE … FORCE`, `DROP TABLE` in a branch database and
`DROP INDEX` keep their data until the change set is published, and a durable record removes it after
that ("Data removal after the publish" below). The owned sequence of a dropped identity column leaves
the catalog with the change set; only its Kahuna counter is removed after the publish, from a durable
record of kind `SequenceCounter`.

A statement that changes nothing (for example `CREATE TABLE IF NOT EXISTS` on a table that exists)
leaves no private schema behind: the transaction's next statements read the shared schema.

Statements about the server or a database as a whole (`CREATE DATABASE`, users, grants, cluster
settings) are dispatched before a database is opened and keep their behavior: they do not join the
transaction.

#### The private schema

The first schema statement of the transaction takes the DDL lock (below), checks that the
transaction's earlier statements still hold their schema pins, and copies the shared schema into a
`TransactionSchemaOverlay`. The copy shares every table with the shared schema, and a table is copied
right before the first delta that changes it, so the cost does not grow with the other tables of the
catalog. Because the tables are shared, a schema statement is refused with `CADB0502` once the shared
schema moved under the transaction. While a statement of that transaction runs, `TransactionSchemaScope` makes
`DatabaseDescriptor.Schema`, `TableDescriptors`, `SystemSchema` and `BoundQueries` answer from the
overlay, and turns the result cache off. A query cursor re-enters the scope for each row
(`TransactionSchemaScopedCursor`).

Each DDL statement runs its normal code. It validates against the private schema and builds its delta
with `SchemaChangeEntryFactory`. When it calls the publisher, the delta applies to the private schema
and joins the transaction's change set instead of the schema log. The statement's own writes go into
the transaction. Its catalog writes are skipped (`MetaKeyWriter`): the publish checkpoint writes the
catalog, and a version key written by the transaction would move the persisted version ahead of the
schema log. Statement-level forwarding to the schema leader is skipped too.

The transaction writes its rows with the private layouts. A table layout version is counted per
table, so the publish produces the same version numbers with the same layouts.

#### Functions, triggers, extensions and sequences

A function and an extension are records of the schema, so the private schema has catalogs of its own for
them (`InlineFunctionCatalog`, `InstalledExtensionCatalog`). The function scope of a statement
(`ExtensionScopeFrame`) is shared by all statements of a database and always holds the shared catalogs. A
lookup in the flow of the transaction answers from the private schema instead, decided at the lookup. A
publish installs the two catalogs before the tables, because a column default or a view of the change set
can call a function that the change set created.

Compiled code is held through bindings, and the private schema keeps its own: the bindings of its function
catalog, and one per trigger that the transaction fired (`TransactionSchemaOverlay.TriggerBindingOf`). An
unchanged table of the private schema has the same trigger records as the shared one, so a binding kept on
the record would replace the one that every other transaction fires. The end of the transaction gives the
references on the compiled units back. A unit is found by its source, so the transaction shares the code
that is loaded already.

Function, trigger and extension statements have no statement forward, and outside a transaction they run
on the schema leader only. Inside one they run on any node: the delta joins the change set, and the pending
entry refuses the commit when the base schema moved.

The counter of a sequence is a Kahuna sequencer record and cannot join a transaction:

| Statement | Counter |
|---|---|
| `CREATE SEQUENCE`, an identity column | created at the statement, because the transaction draws from it; a rollback removes it |
| `DROP SEQUENCE`, a dropped identity column | removed after the publish, from a durable record of kind `SequenceCounter` (below); a rollback keeps it |
| `ALTER SEQUENCE` | changed after the publish, from a durable record of kind `SequenceCounter` (below) |

Until the publish of an `ALTER SEQUENCE`, the private record and the counter differ for the transaction
itself. A drawn value comes from the counter's answer. Code that computes a counter value (`setval`, the
creation of a missing counter) uses the definition the counter has (`CounterDefinitionOf`).

A drop of a constraint that the transaction itself staged on a shared table keeps the job record of the
constraint until the outcome: the commit deletes the record and publishes the drop, and a rollback finds
the record and removes the constraint.

#### Staged changes

A staged statement reads every row of its table. Inside a transaction it takes one of two forms.

**A table the transaction created.** No other transaction can see the table before the commit, so every
row is one the transaction wrote. The statement runs inside the transaction: an index build reads the
transaction's rows through it and writes their entries in it (`IndexBackfiller.BuildInTransactionAsync`),
an `ADD COLUMN` fill rewrites them (`TableColumnAdder.FillOwnRowsAsync`), and `ADD CHECK` and `SET NOT
NULL` check them (`RowConstraintValidationPass` with the owner transaction). `ADD FOREIGN KEY` builds its
backing index this way, adds the constraint in `WriteOnly`, checks every child row with the checker an
`INSERT` uses (`ForeignKeyStatementChecker`), and moves the constraint to `Public` in the change set.
The checker takes the shared rendezvous lock on each parent key, so a concurrent `DELETE` of a parent
cannot remove it before the transaction ends. No fence, batch or coordinator job is needed. A row that
breaks the new index or constraint fails the statement.

**A table other transactions write.** `CREATE INDEX` (all index kinds) and `ADD COLUMN` with a fill run
the online build of a statement outside a transaction (`SchemaChangeCoordinator`) on the shared schema,
with the private schema out of the flow. The coordinator job carries the change set id as its owner
(`PersistedCoordinatorJob.OwnerChangeSetId`):

1. The job proposes `DeleteOnly` and `WriteOnly`, waits for the earlier writers, and runs the backfill
   or the fill. Then it stops, with the element `WriteOnly` and the job record kept. Other transactions
   write the element from then on but cannot read it.
2. The private schema takes the shared table over (`TransactionSchemaOverlay.RebaseOntoSharedTableAsync`):
   its copy of the table is replaced by a copy of the shared one, the sequences the table owns come with
   it (an identity column creates its sequence with the column), and its base moves to the shared
   version. The shared schema must have moved by the job's own steps only; otherwise the statement fails
   with `CADB0502`. The shared copy holds the elements of earlier staged statements of the transaction on
   the table at `WriteOnly`, so their steps to `Public` are applied to the new copy again.
3. The step to `Public` joins the change set, so the transaction reads the element at once and the
   publish makes it readable to everyone.
4. The transaction's own KV commit deletes the job records it owns, next to the decision key
   (`TransactionSchemaOverlay.OwnedJobs`). An owned record that exists therefore means that its
   transaction did not commit.
5. A rollback or an abort removes every element the transaction owns, while the transaction still holds
   the DDL lock (`SchemaChangeCoordinator.RemoveOwnedElementsOfAsync`): foreign keys first, then CHECK
   and NOT NULL constraints, indexes and columns. An index goes before the column it reads, so no node
   has an index over a column that no longer exists. A column goes down its states and releases its owned
   sequence, and an index leaves the schema before its key space is purged. An index that a live foreign
   key still uses stays for a later run. A transaction that lost the lock follows the rule below.

`ADD CHECK`, `SET NOT NULL` and `ADD FOREIGN KEY` on a shared table take the same form, with two
differences. Each statement checks the rows of the table outside the transaction, with no row lock, and
the constraint holds for every transaction from the statement on.

- **CHECK and NOT NULL** have no element state, so no step of theirs joins the change set
  (`TableConstraintAlterer.StageRowConstraintAsync`). The job adds the constraint to the shared schema,
  waits for the earlier writers and checks the rows. Then it keeps its record.
- **A foreign key** builds its backing index `~fk_{name}` on the shared child table and makes it `Public`
  at once, because the foreign-key rules need a readable index. The job adds the constraint in
  `WriteOnly` and checks the child rows. The step to `Public` of the constraint joins the change set.

A transaction whose only schema change is a staged CHECK or NOT NULL has no delta. Its KV commit writes
the decision key and deletes the records, proposes no pending entry, and the decision key is deleted
after the commit (`PendingChangeSetResolver.DeleteDecisionAsync`).

A failure in step 1 fails the statement, which aborts the transaction, and the rollback removes what
the job left. A unique violation in the backfill drops the index from the schema at once, so other
transactions stop maintaining it, and keeps the job record. The rollback reads the record and purges the
entries the backfill wrote before the violation. A row that breaks a CHECK or a NOT NULL takes the
constraint back at once.

A change of the schema leader stops a backfill or a fill that runs on the old leader, at its next batch.
For an owned job the statement then fails with the retryable `CADB0504`: no successor drives the job, and
the client rolls back and runs the transaction again. The rollback removes the element. A backfill that
runs on a follower does not depend on the leadership, so it continues, and the commit publishes the
element through the new leader.

The coordinator's resume never drives an owned job (`SchemaChangeCoordinator.ResumeOwnedJobAsync`). It
waits while the owner's change set is pending. Otherwise it tries the DDL lock once. Every open owner
holds the DDL lock, so a resume that gets it knows the owner ended or lost it. The job it works on was read
by a scan that can be older than the owner's commit, and the work after a commit deletes the decision key,
so neither the job nor an absent key proves that the owner did not commit. The resume takes the decision
key's lock, and reads the job record again under it (`PendingChangeSetResolver.AbortOwnerAndReadJobAsync`):

- A record that is gone, or that names another owner, leaves nothing to do.
- A record that is still there means that the owner never committed. The resume writes `aborted`, which
  refuses a late commit of the owner, and removes the element and purges its entries.

A removal deletes the record only while it names the same owner, so it never takes the record of a later
statement on an element of the same name. After the last record of an owner, the resume deletes the
decision key it wrote. A late commit of that owner is still refused: its commit needs every record it owns.

**How a holder learns that it lost the DDL lock.** It asks Kahuna to extend the lease
(`TransactionalDdlLock.ConfirmHeldAsync`), which it does before every step that only the holder may do.
The lock is lost when Kahuna names another owner, no lock, or a busy lock. Any other answer says nothing
about the holder: the extension is a replicated write, and it can wait for replication or find no
confirmed leader for a moment. The holder asks again for up to 15 seconds, half of the lease. When no
answer comes in that time, the step is refused as for a lost lock, the lock is not marked lost, and a
warning names the last answer.

**A transaction that lost the DDL lock.** The lease of the lock lapses when the node of its holder stops
for longer than the lease, and the transaction can still be open when the node runs again. Its staged
elements are in the shared schema, and a staged CHECK, NOT NULL or foreign key is in force. Nothing in the
schema tells them from committed ones. Three rules keep another statement from building on them:

- **The next holder removes them before it reads the schema.** The first schema statement of a DDL
  transaction, and every schema statement outside one, reads the job records that name an owner right
  after it took the DDL lock (`SchemaChangeCoordinator.SettleAbandonedOwnedJobsAsync`). Every open owner
  holds the lock, so the owner of each record it finds ended or lost it. The holder decides each record
  as the resume does: it writes `aborted` under the owner's decision key and removes the element. A
  transaction reads the records after it copied the schema and copies again when a removal moved it; the
  record of a staged element is written before the element reaches the schema, so the last copy holds no
  element of an owner without a commit. A statement that cannot remove such an element yet (the owner's
  change set is pending, or a removal failed) is refused with the retryable `CADB0504`. The read is one
  bounded scan of the job keys (`CatalogsManager.LoadOwnedCoordinatorJobsAsync`). A statement outside a
  transaction shares the lock with the statements of its node and can join them shortly after a DDL
  transaction took it. When it finds a record, it first asks Kahuna whether the statements hold the lock,
  and leaves the record alone when they do not: the transaction that holds the lock is open.
- **The transaction removes its own elements only under the lock.** A removal names its element by table
  and name, so a removal that runs beside the next holder could take away an element of the same name
  that the holder staged or committed. At its rollback the transaction asks Kahuna whether the lock is
  still its own (`TransactionalDdlLock.ConfirmHeldAsync`; the renewer notices a loss only at its next
  interval). Without the lock it takes the lock again when it is free and removes its elements. When
  another holder has the lock, it removes nothing: that holder removed the elements when it took the lock.
- **The transaction stages only under the lock.** The next holder looks for leftovers once, when it takes
  the lock. A transaction whose node stopped in the middle of a staging statement would otherwise go on
  after the stop and put its element into the shared schema under that holder, where it stays in force
  until the next holder or the resume removes it. So the statement asks Kahuna for the lock before it
  writes the job record, and the schema log asks again before each delta that the staging flow proposes
  (`TransactionSchemaOverlay.RequireDdlLockForStagedStepAsync`; the flow names its transaction through
  `TransactionSchemaScope.EnterStagedSteps`). A transaction that lost the lock is refused with `CADB0502`
  and stages nothing more. Each confirmation extends the lease, so the lock is the transaction's for one
  lease after it. A node that stops between a confirmation and the delta it guards, for longer than the
  lease, can still stage that one delta; the next holder or the resume then removes the element.

Example: transaction A stages `SET NOT NULL` on column `w`, and its node stops for 40 s. Transaction B
then runs `SET NOT NULL` on `w` on another node. B takes the lock, finds A's record, aborts A and makes `w`
nullable again, and then stages its own NOT NULL and commits. A's COMMIT is refused with `CADB0502`, and
its rollback finds no record of its own. Before these rules B found `w` already NOT NULL, committed
nothing of its own, and the late removal of A's element took the constraint away.

A commit of the transaction that lost the lock is refused once the next holder decided one of its
records. A transaction that lost the lock and whose records nobody touched can still commit; its
base-version check and its own records decide.

The online build is refused with `CADB0538` when the transaction wrote rows to the table or holds locks
on its rows (the build locks each row, and would wait for the transaction), and when the change set
already changed the table (the build runs on the shared table, which does not have that change). A change
that is the step to `Public` of an element that the transaction staged does not count, because the shared
table has that element (`TransactionSchemaOverlay.ChangedOnlyByStagedElements`): two staged statements on
one table run one after another. A CHECK,
NOT NULL or foreign key check takes no lock, so the transaction's locks do not refuse it; its writes to
the table do, because the check cannot see them. A foreign key that must build its backing index locks
each child row, so the transaction's locks on them refuse it before anything is staged. A foreign key is also refused when the transaction
created, changed or wrote the parent table (`TransactionalDdlRules.RequireStageableParent`).

**Definition checks.** A statement with a staged form on a shared table checks its definition twice. The
first check reads the private schema, before the rules of the paragraph above, so a name, a column, a type
or a cycle that the transaction's own view refuses fails with the code it has outside a transaction. The
second check is the one of the steps themselves, under the DDL gate, on the shared schema. An object that
only the private schema has cannot be used by the steps, because other transactions are held to their
result before the commit. The statement is refused with `CADB0538` when:

- the default of a new column draws from a sequence that the transaction created or renamed
  (`TransactionalDdlRules.RequireSharedSequence`). The sequence of a new identity column is created in the
  shared schema, with a name that is free in the private schema too;
- a CHECK, or the default of a new column, calls a function that the transaction created or replaced, or a
  member of an extension that it installed or moved to another version
  (`TransactionalDdlRules.RequireSharedFunctions`). The rows are checked or filled with the function of the
  shared schema, so the commit would put another function under a constraint whose rows were never checked
  with it;
- a new foreign key closes a cycle only with a foreign key that the transaction removed, which other
  transactions still enforce (`TransactionalDdlRules.CycleOfSharedSchema`).

The parent table of a foreign key is opened without the privilege check of the statement: the statement
needs `ALTER` on the child and `SELECT` on the parent, and the `SELECT` was checked before.

#### Commit

`KvTransactionsManager.CommitAsync` calls the `ITransactionSchemaChanges` hooks (`ChangeSetCommitter`):

1. Check the schema pins against the private schema.
2. In the transaction: take the exclusive lock on the decision key `{db}/meta/ddlcommit:{id}`, read
   it (it must be absent), and write `committed`. Read each job record the transaction owns under its lock
   (it must be there), and delete it. Write the history key of every new table layout. The locks of this
   step have a **lease** (`ChangeSetCommitter.StagedKeyLeaseMs`: the wait for the acknowledgements of step 4
   plus 15 seconds). When a lease ran out, Kahuna refuses the commit for certain, and the KV commit takes the
   locks over, so they cannot run out while it is in flight.
3. Under the DDL gate semaphore, propose a `PendingChangeSet` entry. Its apply refuses the change set
   when the schema is not at the change set's base version or when a delta does not apply to the live
   schema, and otherwise records it as pending, with the set of **affected tables**: every live table a
   delta changes, and every table that a foreign key of a created table references. While a change set
   is pending, the apply refuses every other schema change of the database with the retryable `CADB0504`.
4. The pending apply fences the affected tables on every node. It stamps their write shape, so a writer
   that planned against the old shape is refused at its commit, and the node reports the commits in
   flight that wrote one of them as a fence on those tables until they ended (§6.2). A new statement that
   opens an affected table waits in `TableOpener` until the change set is published or aborted, then
   resolves the name again. A DDL statement waits at the DDL gate instead, before it takes the
   semaphore that the publish needs (§4.1). The commit goes on only when **every live node** reported the pending entry
   applied and no fence on an affected table, with no quorum backstop (§6.3). A change set with no
   affected table (views, sequences, functions, tables the transaction created) needs the entry applied
   only: a commit with no outcome on some table of the database does not concern it. A node that does not
   answer within the gate timeout, or whose fence still waits then, refuses the commit with the retryable
   `CADB0504`, and so does a schema log with no leader. A fence that is stalled refuses it at once
   (§6.2), so the refused transaction frees the DDL lock without waiting out the timeout. The KV commit never starts after that, so a replay
   is safe also when the pending entry still lands in the log: the resolver aborts it. The abort and the
   publish are proposed once every live node applied the pending entry, whatever fence waits, so a commit
   with no outcome on an affected table refuses the transaction and cannot keep the change set pending.
5. Drop the transaction's write-shape pins (the check before step 3 and the base-version check cover
   them) and commit the transaction in KV. The rows, the decision key and the layouts land together.
6. After a commit, propose `PublishChangeSet` and wait for every live node to acknowledge it, also with no
   quorum backstop. After a definite abort, propose `AbortChangeSet`. After an unknown outcome, do nothing:
   a resumed commit or the resolver decides.

**The USING expressions of an edition block.** `ADD COLUMN … USING` and `ALTER COLUMN … TYPE` in an
edition block put the new column on the shared table at `WriteOnly`, with an `UP` expression, before the
block commits. From that step every write of the table computes the expression. While the block is open, a
write of another transaction that cannot compute it (a division by zero, a failed cast, a NULL for a NOT
NULL column) does not fail. It stores NULL in the column, and it writes the message of the failure to the
outcome key `{db}/meta/usingoutcome:{tableId}~{columnId}` under the exclusive lock of that key, in its own
KV commit. A key that holds a failure already stays as it is. In step 2, the commit of the block takes the
same lock, with the lease of the step, for each column of this kind. When the key holds a failure, the
commit is refused with `CADB0857` and the block rolls back. Otherwise the commit writes `sealed` to the
key. A write that finds `sealed` fails with `CADB0857`, as a write after the publish does. The schema
checks of the commit of such a write refuse it on every live node in any case (step 4); the seal is a
second check in KV that gives the write the error of its expression. The removal of the column after a
rollback deletes its key. `COMPLETE EDITION` and `ROLLBACK EDITION` wait until every live node applied the
current schema version, with no fence on those tables, and then delete the keys. A branch does not copy
them. `PendingUsingOutcome` holds the protocol.

**The deadline of an edition.** The deadline is an HLC time in the edition record. Each node runs
`EditionDeadlineWatcher` over the databases it has open, every `edition_deadline_check_interval_ms`. Only the
schema leader of a database acts: when its own clock passes the deadline of the active edition, it proposes
`RefusePreviousEdition` under the DDL lock. The delta sets `PreviousRefusedAt` on every node, and from then a
request that names the previous edition, or names no edition, is refused with `CADB0858`. No node refuses a
request from its own clock. The delta applies only while the edition is active with the same deadline, so a
proposal that a new deadline or a lifecycle step overtook changes nothing. A new deadline
(`ALTER EDITION … SET (DEADLINE = …)`, or `'none'`) clears the flag, and a completion or a rollback ends it. The
watcher never completes or rolls back an edition. A database that a restore or a branch brings with a deadline
in the past is closed at the first pass after its open on the leader. A leader clock that jumps forward closes
the previous edition early: clients get `CADB0858`, no data is wrong, and a new deadline opens it again. The
leader must have the database open, so a database that no request opened on the leader is not checked. The
leader checks its leadership again after its waits for the locks, and it proposes to its own schema log only:
a node that lost leadership during a wait does not forward its decision to the new leader, whose clock can
disagree. A cancel of the pass, as at shutdown, stops it before the send. A pass checks the builds of the peers
once for all databases, and a peer that does not answer does not stop the deadline: the start of the edition
already required an answer from each peer. A pass gives one database at most 30 seconds for its locks, and
logs a warning for a deadline that it could not apply.

**The use of each edition.** During a live migration each node counts, in memory, the statements that name
each edition and the statements that name none, with the time of the last one
(`EditionUseRegistry`). Nothing is counted while no migration is live, and a count takes no allocation
after the first statement of an edition. The first statement of an edition also removes the counts of the
editions that `ForgetEditions` took out of the listing, so a node keeps counts only for the listed editions.
A restart sets the counts of a node to zero. `SHOW EDITIONS`, newest edition first,
collects the counts of every node through the cluster activity channel (`requests`, `last_request_at`,
`unnamed_requests`, `last_unnamed_request_at`), and `unanswered_nodes` gives the number of nodes whose counts
are missing. `COMPLETE EDITION` without `FORCE` is refused with `CADB0859` while the previous edition, or a
statement with no edition, had use inside `edition_recent_use_ms` on any node, or while a node does not
answer: those clients use the new edition after the completion. The completion checks the use two times:
before the step to `Completing`, and again after every live node applied that step, which closes the previous
edition to new requests. A request that the previous edition took between the first check and the step counts
in the second check; a refusal there moves the edition back to `Active`, and the previous edition takes
requests again. A statement is counted only when its edition selection is final, so a statement that the
deadline refused, at the start or after a lifecycle step overtook its selection, is not counted. The watcher logs a warning when the deadline closes a previous edition that had use inside the
same window. A write of the previous edition carries the deadline in its warning field; a query result has
no warning field. `SHOW EDITION 'name'` lists the changes of the live migration and what a rollback does to
each. After a completion or a rollback, `ForgetEditions` takes the oldest finished editions past
`edition_history_limit` out of `SHOW EDITIONS`. Their records stay with `Forgotten` set, so their names stay
reserved and a request that names one is still refused.

**The dependents of a type change.** `ALTER COLUMN … TYPE` and `SET NOT NULL … USING` in an edition block add
a new column, rename the old column to a hidden name and give its name to the new column. The completion drops
the old column. `EditionColumnDependents` lists each object that reads the old column, and gives it one of
these rules:

- An ordered index, unique or not, that reads the column as a key, an `INCLUDE` column or in an expression gets
  a copy over the new column. The copy is built on the shared table after the fill of the new column, owned by
  the change set of the block, as `CREATE INDEX` in a transaction is built. An expression key is typed again for
  the new type, and a key that the new type cannot hold refuses the statement before any work. A duplicate key
  of a unique copy fails the statement, and the rollback of the block removes the copy. The block then renames
  the index to a hidden name and the copy to the name of the index. `EditionMigration.RenamedIndexes` records
  both renames, so the previous edition reads the original under its name and the new edition reads the copy.
  An index with a hidden name is not readable. Writes of both editions keep both indexes. The completion drops
  the original. The rollback drops the copy and gives the original its name back.
- A CHECK reads the column by name, so each edition checks the column that it sees. A value that a write computes
  for the hidden column of the pair must also meet each CHECK that reads the name, because the other edition
  reads it under that name: a value that breaks it fails with `CADB0857`. An update that changes another input
  of such a CHECK and not the pair checks the stored value of the hidden column too, with the new values of the
  row. The condition must type for the new
  type, or the statement is refused. A rename of a column to a hidden name stores the id token of the column in
  the text of a CHECK that reads it, because no SQL text can hold a hidden name. A rename of a column of the
  pair keeps the text, so the condition follows the name. A rename of the new column in the same block keeps
  the CHECK in both editions, and the rollback gives the condition back its first name: when the rollback hides
  the new column, the text takes the id token of the column that it replaces.
- A view whose body names the column by id reads the new column in a request of the new edition: the resolver of
  the stored body takes the new column in place of a retired column that it replaces. When the type changes, a
  view can read the column only as an output column with no change, and a view that reads that output column
  can read it only in the same way: an expression, a predicate, a join, a grouping or an order over the value
  refuses the statement with `CADB0530`, because the binder checks some expressions against the column types
  only when it reads a row. A materialized view that reads such an output column, through any number of views,
  is refused too: its stored rows keep the old type. After the renames, the statement binds each view that
  reads the column, directly or through other views, in the new edition, and a view that does not bind refuses
  it. The completion binds each body again as a tree, so a string literal that looks like an id token stays,
  moves the list of the columns that the view reads to the new column, and gives each declared column of an
  affected view the type of its bound body. A view that a later statement changed so that it does not bind stops
  the completion with `CADB0530`; drop or replace it and run the completion again. A view keeps its declared
  column types during the migration, so `SHOW COLUMNS` of the view shows the old type until the completion.
- The copies of the indexes count against `max_indexes_per_table`, as `CREATE INDEX` does, because the table
  holds each old index and its copy until the completion.
- A type change runs on the shared table, so it cannot follow a change of the same table in the block that only
  the change set holds, such as a rename. The statement is refused with a message that says to run it before the
  other changes. Another staged element of the block, such as a second type change, does not refuse it.
- The statement is refused for a primary key column, a GIN index, an index of a constraint, a foreign key, a
  materialized view, a trigger, the row-level TTL column, the `USING` expression of another column, a view
  whose body names the column in its text, and an index or a CHECK that also reads another column that the
  block added or changed.

**Index renames.** `ALTER TABLE t RENAME INDEX a TO b` in an edition block records the previous name in
`EditionMigration.RenamedIndexes`, by index id, as the index swap of a type change does. The view of the previous
edition gives the index its previous name, so a `FORCE_INDEX` hint, `SHOW INDEXES`, `SHOW RANGES` and the split
call of the cluster API find the index under the name of the edition of the request. Both names reach one index and
one key space, so writes of both editions keep one set of entries. The implicit view of a request with no edition
gives the previous name only, as for a column of a table that kept its name. The completion keeps the new name, and
the rollback gives the previous name back through a moving name, so two indexes that swapped names can take each
other's names. A rename and a rename back in one block leave no record. The block refuses the rename of an index
with no id, whose entries are stored under its name, and of an index with a hidden name. A rename does not change
`TableSchema.Version`. The publish of the block evicts the descriptor of the table on each node, each rename of the
rollback does the same, and the edition view is built again for each schema version, so no cached plan keeps an
index under the name of the other edition. A statement resolves its hint when it plans, before the result cache
answers it, so a cached result never answers a hint on a name that the edition of the request does not have.

**Every exit frees the DDL lock.** A commit or a rollback that is cut off (a cancelled request, a transport
fault, a failed close of the working set) leaves the transaction without an outcome, and the client may
never come back. The transactions manager frees the lock on each of those exits, and the resolver decides
what was left pending. The reaper of abandoned transactions frees it too for a transaction that a client
left in the middle of its finalize, which it cannot roll back. A COMMIT that follows a cut-off ROLLBACK is
refused: the change set was never announced, so the commit would keep the rows without their schema.

The fence closes the window between the KV commit and the publish, in which the rows exist and the
shared schema does not describe them yet. Without it, a delete of a parent row could pass while the
new foreign key is not in the shared foreign-key graph, and a read could use an index the change set
drops. A row of the transaction that a statement which started before the fence meets decodes through
its history key, which committed with the row. `TableOpener` gives every table a history loader, also a
table created in this process.

**A read sees the transaction as a whole or not at all.** The KV commit has a timestamp `C`, and a
SELECT reads rows at its snapshot `T`. It must bind the schema from before the transaction when
`T < C`, and the published schema when `T ≥ C`. Waiting at the fence is not enough for that: a SELECT
that took `T` before the KV commit, waited and went on read the published schema over the old rows (a
renamed table with its old row, a recreated table with no rows), and one that took `T` after the KV
commit read the new rows through a view body from before it. Three things keep a SELECT on one side:

- The publish entry carries `C`. Before a node installs the published schema it raises the snapshot
  floor of the database to `C` and moves its clock past it
  (`DatabaseDescriptor.RaiseSchemaSnapshotFloor`), so every snapshot the node takes afterwards shows the
  transaction's rows. A publish that the resolver proposes does not know `C`; a node then uses the
  reading of its own clock. The transactions manager of the database holds the floor and applies it to
  every snapshot it mints (`KvTransactionsManager.MintSnapshot`). A `C` above the clock offset limit
  (`kahuna.raft_max_clock_offset_ms`) comes from a node with a fast clock. Each node still applies the
  publish, because it is an entry of the log, but its clock does not move. A statement that needs a
  snapshot then gets the retryable `CADB0504` until real time is within the limit of `C`, and idle
  eviction keeps the database open, because the floor is in memory only.
- A pending change set names the views it changes (`PendingSchemaChangeSet.AffectedViewNames`), since
  no table open meets a view. A SELECT that expanded one of them waits for the change set to end.
- A SELECT runs as attempts (`ConsistentSelectCursor`). An attempt reads a counter that moves when the
  node applies a pending entry, a publish or an abort, takes its snapshot at or above the floor, expands
  its views, binds and plans. It reads the counter again after the plan and after the first row. When
  the counter moved for a change set of a relation the statement reads, or the attempt waited for a
  view, the attempt is dropped and made again with a new snapshot. The node keeps the relation names of
  its last 1,024 such entries (`ChangeSetActivityLog`; a pending change set lists them in
  `PendingSchemaChangeSet.AffectedRelationNames`), and the statement compares them with the names in
  its tree after view expansion. A change set of other relations leaves the attempt alone, so a long
  scan finishes while transactions change the schema of other tables. A dropped attempt leaves nothing
  in the transaction: its statement snapshot ends and the schema versions it pinned are removed
  (`KvTransaction.RemoveSchemaPinsSince`). With no change set in sight this
  costs two reads of the counter. A statement that is made again 8 times ends with the retryable
  `CADB0504`.

This covers a SELECT whose snapshot the server picks: an autocommit SELECT and a statement of a Read
Committed transaction. Limits: a transaction pinned to one snapshot and `AS OF SYSTEM TIME` keep their
snapshot and behave as before; a statement is not checked after its first row; a function that a change
set replaces is not covered; a statement is made again for each change set of a relation it reads that
lands before its first row, so a long scan of a table whose schema transactions change every few
hundred milliseconds can end with `CADB0504`; and the argument needs that the clock of the reading node is not ahead of
the clock that stamps the commit by more than the time between the announcement and the KV commit.
Tests: `CamusDB.Cluster.Tests/TestClusterReadsBesideCommittingSchemaChange`.

**The publish is one step.** The deltas apply to a copy of the schema in which only the affected tables
are copied; the copy's table, view and sequence maps are then installed into the live schema
(`Schema.InstallPublishedCatalog`), and the pending change set is cleared last. A reader therefore never
sees a state between two deltas, such as the middle name of `RENAME a TO b` followed by
`RENAME b TO c`. The affected tables get new `TableSchema` objects: the apply evicts their descriptors,
drops their cached results on every node, and fences the writers that pinned the old objects. An
unchanged table keeps its object.

**A publish that cannot be confirmed fails the COMMIT, not silently.** When the KV commit landed and
the publish, or its acknowledgement by every live node, cannot be confirmed, `COMMIT` fails with the
retryable `CADB0509`. The rows are committed. A `COMMIT` retried on the same transaction completes the
publish, or confirms that the resolver completed it; the HTTP and gRPC transports keep such a
transaction registered for that retry.

**A COMMIT whose session node died has an outcome.** Kahuna answers a commit for a session that is gone
from the record at the transaction's record anchor, the first persistent key the transaction wrote, and
aborts the transaction there when no record exists. The commit of a schema transaction writes the
decision key first, and every single-key write keeps the anchor that Kahuna answers
(`KvTransaction.NoteWriteAnswer`), so the transaction has an anchor before its KV commit even when it
wrote no row. Its `COMMIT` then ends as committed or as the retryable `CADB0502`, and the node that ran it
publishes or aborts the change set at once. Without an anchor the answer is `CADB0501` with an
unavailable outcome, and the change set stays pending, with every statement on its tables waiting, until
the resolver ends it.

**The DDL lock is freed before the work after the publish** (the removal of a dropped owned sequence's
counter, the start of the purge of dropped data), so that work does not hold other DDL back.

**A branch waits for a pending change set.** Between the KV commit and the publish, the rows of the
transaction are visible at a fork timestamp and its schema is not, and nothing would publish the schema in
the branch. `CREATE DATABASE … BRANCH FROM` waits a few seconds for the change set of the source to end and
is then refused with the retryable `CADB0504`. The copy of the metadata reads the source at the fork
timestamp and refuses when the pending record exists there, which also covers a node that has not applied
the pending entry. The records of the source's change sets (decisions, data to remove) are not copied.

#### Data removal after the publish

No schema statement inside a transaction removes data, because a `ROLLBACK` must find every row and
index entry. The data that a change set makes unreachable is removed after its publish instead:

| Statement | What stays until the publish | What removes it |
|---|---|---|
| `DROP INDEX` | the index entries | a `DeferredPurgeRecord` of kind `IndexEntries` |
| `DROP TABLE ... FORCE`, and `DROP TABLE` in a branch database | the rows, out-of-line values and index entries | a `DeferredPurgeRecord` of kind `TableData` |
| `DROP TABLE` and `DROP MATERIALIZED VIEW` (deferred) | everything | the orphan record and the orphan collector, as outside a transaction |
| `DROP COLUMN` | the column's values in the stored rows | nothing: as in PostgreSQL, a value leaves the disk when its row is next updated or deleted |

A `DROP COLUMN` changes only the schema. Each stored row decodes with the layout it was written under,
and its cells match the current columns by column id, so no reader sees the dropped value, and a later
column with the same name reads NULL in the old rows. An `UPDATE` encodes an older-layout row again and
removes the out-of-line values it does not write. A column with no id, from before column ids existed,
matches by name, so its rows are still rewritten inside the transaction.

The transaction writes each purge record, `{db}/meta/purge:{changeSetId}~{n}`, in its own KV commit,
next to the decision key. A record therefore exists exactly when the transaction committed, and a
committed change set always ends in a publish. A record is due on a node once that node's schema has
no pending change set with its id and its version is at least the record's base version plus two (the
pending entry takes the version to the base plus one, and nothing else applies while it is pending).
`DeferredPurgeRunner` removes the data of a due record with the verified, batched key-space purge of
`DatabaseDropper`, then deletes the record:

- The committing node starts the records of its change set right after its publish, behind `COMMIT`: the
  removal takes time in proportion to the data, and the record is durable. Two records are removed at
  once, and one node never removes the same record twice at once. A run stops when its database closes.
- The coordinator-job sweep on the schema leader runs every due record that is left, for example after
  a crash of the committing node or a leader change. A database is scanned for records only after it
  opens, after a publish applies on that node, and after the node wins the schema leadership.

A `DROP INDEX` outside a transaction writes a record of the same kind with no change set (§7.3). Its
purge id is `index~{storageId}~{indexId}`, which a change set id cannot produce, and it is due on a node
whose schema version is at least its `DueVersion`: the version at which the index was gone from the
schema of every live node. The schema leader schedules it at once, and the sweep finishes one that is
left.

A `DROP TABLE` without retention outside a transaction (`FORCE`, or any `DROP TABLE` in a branch
database) writes a `TableData` record with no change set. Its purge id is
`table~{storageId}~{tableId}`. The statement removes no row or index entry. It puts the table's storage
id, the stable id of every index and the ids of the sequences the table owns in its `DropTable` delta
(`SchemaDropTablePayload.PurgeStorageId`, `PurgeIndexIds` and `PurgeSequenceIds`). The rules of the drop
are these:

- **The record commits with the table key's delete.** The checkpoint of the delta writes the record, and
  deletes the table's meta key and the catalog keys of the owned sequences, in one KV transaction, as the
  checkpoint of a deferred drop writes the orphan record. So the table cannot leave the persisted schema
  without a record that removes its data, and every node that writes the checkpoint writes the same record.
- **The owned sequences leave the schema in the same delta.** The apply removes them on every node, in
  log order, and the record names their counters, which the purge deletes. No crash leaves a sequence in
  the schema after its owner, or a counter that nothing names.
- **Every node can write the checkpoint.** The delta commits in the schema log before the proposer writes
  its checkpoint. Every node records the drop when it applies the delta, live or in a WAL replay
  (`DroppedTableIntent`), and every checkpoint the node writes stages the drops whose table key is still
  on disk before it moves the persisted version past them: the checkpoint of a later entry, and the full
  checkpoint after a restore. So a proposer that crashes, or whose checkpoint fails every attempt, does not
  leave the dropped table on disk to come back at the next open. The publish of a transaction's change set
  records one intent for each `DropTable` delta, read from a copy of the schema that the deltas before it
  changed. That intent writes no purge record, because the transaction's KV commit wrote the record of a
  drop without retention. A deferred drop builds its orphan record from the table as the change set left
  it, because the persisted key holds an older layout when the same transaction altered the table. A
  table that the change set created and dropped gets no orphan record when the publish checkpoint is lost:
  its key was never on disk, so the intent is skipped.
- **The drop names the table that its name names under the DDL gate.** A DDL statement opens its table
  by name before it enters the gate, and a statement inside the gate can drop, rename or replace that
  table meanwhile. So under the gate the drop requires the name to name the relation it opened: a name
  that is gone is reported as `TableDoesntExist` (or answered false for `IF EXISTS`), and a name another
  relation took is reported as `ConcurrentSchemaChange`. The storage id and the index ids of the record
  come from the live schema under the gate, plus the descriptor's index ids. Without this, a drop that
  waited while the table was renamed proposed a delta that changed nothing, and its purge removed the
  rows of the renamed table. `TRUNCATE` makes the same check, because it applies by relation id.
- **The purge starts only from a durable record.** The statement schedules the record only when this
  node's checkpoint of the drop committed, and a scheduled run reads the record from disk before it
  removes anything: a record that is not stored starts nothing. A checkpoint that writes a purge record
  also marks the database's purges due, so the coordinator-job sweep finds the record when the statement
  failed after the checkpoint, for example in the wait for the other nodes' acknowledgements. A failure
  after the delta applied is logged, and the drop is reported, because the table is gone from the schema.
  A refusal of the delta is reported as the refusal.
- **No commit lands behind the purge.** The apply of a `DropTable` delta stamps the write shape of the
  dropped table (§9.1), so a node reports a fence on the table until its commits that passed their gate
  before the apply ended, and a commit planned before it is refused. A node that has not applied the drop
  still commits into the table. So a run removes the data of a record only after every live node reported
  its version applied with no fence on the record's table, and leaves the record for a later sweep
  otherwise.
- **The purge removes one storage generation.** It deletes the key spaces, the key-space catalog and the
  rewrite cursor of the record's storage id, and the statistics and the meta key of the relation. A
  key-space catalog filed under the relation id is left when the storage id differs: after a first
  `TRUNCATE` it belongs to the retired generation, or, after a `RELINK` of that generation, to another
  relation. The orphan record of the retired generation has its own id (`{storageId}~retired`), and the
  orphan collector reclaims that generation as usual. A record of retired contents that an older version
  wrote at the relation id is also left.
- **`DROP DATABASE` reads the pending records.** In a branch database a dropped inherited table has no
  key-space catalog of its own, so the purge record is the only thing that names its branch-local rows.
  The database purge collects the key spaces and counters that pending records name, and deletes the meta
  family, records included, last.

The delta and its checkpoint commit before the statement's DDL transaction, which now carries metadata
only (the coordinator-job cleanup and the legacy system schema). Before this, the statement deleted every
row and index entry in that DDL transaction, under its 10-second commit timeout, and a failed commit
restored the data of a table that had already left the schema, with nothing on disk that named it.

A record of kind `SequenceCounter` is work of the same form: the counter of an altered sequence must get
its new definition after the publish, and the counter of a dropped sequence must go. It carries the id of
the sequence and no definition. A run gives the counter the definition that the schema holds then, so a
run that a later `ALTER SEQUENCE` overtook changes nothing. A run deletes the counter when the sequence is
gone from the schema: a `DROP SEQUENCE`, a `DROP TABLE` without retention that took its owned sequences,
or a `DROP COLUMN` of an identity column. The committing node runs it before `COMMIT` returns, and the
sweep finishes one that is left.

A `DROP SEQUENCE` outside a transaction, and a `DROP COLUMN` that takes the sequence of an identity
column, write a `SequenceCounter` record with no change set. Its purge id is `sequence~{sequenceId}`, and
it is due from the version of the `DropSequence` delta. Kahuna keeps the counter under its own reserved
prefix, which no purge of the database's key spaces reaches, and only the meta bucket names it. So the
rules of the drop are these:

- **The record commits with the sequence key's delete.** The checkpoint of the delta writes the record
  and deletes `{db}/meta/sequence:{id}` in one KV transaction. The full checkpoint writes the same record
  for each sequence key that it deletes because memory no longer holds the sequence, so a lost checkpoint
  of the drop does not leave the counter either. It skips a counter that a record already names: a purge
  record on disk, such as the record of a change set, or the `TableData` record of a dropped table that
  the node holds.
- **The statement runs the record before it returns.** The run deletes the counter, then the record. A
  run that fails leaves the record for the sweep, and the statement still succeeds, because the drop took
  effect.

A plain `DROP TABLE` does not write this record: its `DropTable` delta removes the owned sequences, and
its `TableData` record names their counters.

The removal is idempotent and the record is deleted last, so runs on two nodes at once, or an interrupted
run, are safe. In a branch database the purge reaches only the branch's own entries.

The pending checkpoint writes `{db}/meta/changeset:{id}`, so a reopen restores the pending change set
from the checkpoint. The publish checkpoint writes every object the change set touched, deletes the
pending record and the decision key, and writes the version, in one KV transaction. The abort checkpoint
deletes the pending record, and deletes the decision key only when a resolver wrote `aborted` to it. A
transaction that aborts itself leaves the key absent and can still hold its lock, because its rollback may
not reach the lock before the lease ends. A checkpoint that waited for that lock would run out of attempts
and mark the schema leader degraded.

#### Resolver

`PendingChangeSetResolver` ends a change set that has been pending on the schema leader for longer than
`transactional_ddl_resolve_after_ms` (30 seconds by default). A watcher runs it on every node while a
change set is pending: `SchemaReplicator` starts the watcher when a pending entry applies or is
replayed, and when a database opens with a pending record. The watcher acts only while its node leads
the schema log, so a leader change needs no event of its own, and it does not depend on the
coordinator-job sweep, which also runs the resolver. The resolver takes the decision key's lock in a
transaction of its own and reads it. `committed` means the transaction committed, so it publishes.
Absent means the transaction did not commit, so it writes `aborted`, commits that, and aborts. The
transaction writes the key under the same lock after it reads it absent, so the two never both write
it. When the transaction still holds the lock, the resolver tries again at the next run. When the
transaction publishes while the resolver waits for the lock, the resolver finds the key absent, because the
publish checkpoint deleted it. The change set is then no longer pending, so the resolver proposes nothing and
deletes the `aborted` that it wrote.

The node of the transaction can die between the announcement and the KV commit. A Kahuna lock without a
lease lives as long as the session of its transaction, up to
`max_serializable_transaction_lifetime_ms`, because nobody is left to end that session. The lease of the
decision key ends the wait: the change set is resolved after the longer of the lease (45 seconds by
default) and `transactional_ddl_resolve_after_ms`. The other keys that the commit staged have the same
lease, because the next schema change of the table writes the same history keys, and the removal of a
staged element deletes the same job record. The locks on rows have no lease, as in every transaction.

#### DDL lock

The DDL lock is a Kahuna distributed lock, `{db}/meta/ddllock`, one per database, with a 30-second
lease that a renewer extends. A DDL transaction holds it alone, from its first schema statement until it
ends. The schema statements outside a DDL transaction hold it together while any of them runs, when the
setting is on (`StatementDdlLock`). A waiter gives up after 30 seconds with `CADB0504`.

The statements share the lock because they do not need it between them: the DDL gate serializes their
proposals, and a statement waits only for a staged change of its own table, as with the setting off. All of
them use one owner value, on every node. Kahuna frees a lock for its whole owner value, so an unlock by
one node would free it under the statements of another node, and a transaction that waits would take it
while they still run. Each node therefore holds a statement mark while its statements run, a Kahuna lock
`{db}/meta/ddllock-statements:{node endpoint}`, which it takes before it asks for the DDL lock. The last
statement of a node frees its mark, and unlocks the DDL lock only when no other node shows a mark;
otherwise the other node keeps the lock and frees it.

The mark is best effort. When a mark could not be taken or read, the lock can be freed under running
statements. The renewer of their node takes it again
within two seconds. A transaction that took the lock in between runs beside the statements, which costs
serialization only: when a statement moves the schema, the transaction's next statement or its commit is
refused with `CADB0502`. A node that dies with its mark keeps the other nodes from unlocking for one
lease of the mark (30 seconds); the DDL lock they leave behind lapses with its own lease.

**Order of the waiters.** Kahuna gives a freed lock to whoever asks first, and it keeps no list of
waiters. A waiter that asks at intervals would lose the lock to every transaction that begins in the
moment after a release, which is what a client does that commits one migration and begins the next. So
the order is kept by the waiters (`TransactionalDdlLock.TakeAsync`), and they get the lock in the order
in which they arrived, on whichever node:

- **A line on each node.** The acquisitions of one node for one database stand in a line in memory
  (`DdlLockQueue`) and are served in the order in which they arrived.
- **A waiter slot for each node.** The first of each line takes a second Kahuna lock,
  `{db}/meta/ddllock-waiter:{node endpoint}`, with a 3-second lease that it extends. Its owner value
  holds the time at which the waiter arrived, read from the hybrid logical clock. The waiter leaves the
  slot when it has the DDL lock or gives up.
- **The earliest arrival asks.** A waiter reads the slots of the other nodes every 20 ms. While no slot
  holds an earlier arrival, it asks for the DDL lock every 10 ms.

An acquisition asks for the DDL lock without waiting only when no acquisition of its node waits and every
slot is free, which costs one read of each slot. Otherwise it stands in line. So a transaction that
begins while another one waits goes behind it, on any node.

The slots order the waiters and exclude nobody. A waiter whose node stops loses its slot after the lease.
A node reads only the slots of the nodes it knows. Two waiters can read each other's slots a moment
apart. In each of these cases two waiters ask for the DDL lock at once, and they lose the order between
them and nothing else. A waiter whose process dies keeps the later arrivals of the other nodes waiting
for at most 3 seconds.

The lock passes to the next waiter within about 10 ms of its release, which can be before the waiter's
node applied the change set that the holder published. The new holder waits for its node to apply every
schema-log entry it received, for up to 2 seconds, before it copies the schema
(`TransactionSchemaOverlay.WaitForReceivedSchemaAsync`). Without the wait its first statement would be
refused because the change set is still pending on its node, or its commit because the base moved.

The statements outside a transaction keep sharing the lock. A statement joins the statements of another
node that hold it, whoever waits, also when it stood in line before they got the lock. The first
statement of a node stands in line like a transaction while a transaction holds the lock. The background attempts that do not wait (`TryAcquireAsync`: the resume of a
staged job, and the rollback of a transaction that lost the lock) ask at once and do not stand in line.

Lock order: the DDL lock, then the DDL gate semaphore, then the schema lock. No flow waits for a
pending change set while it holds the DDL gate semaphore, because the publish and the abort take it
(§4.1). A lost lock costs
serialization only: the base-version check of the pending entry still refuses a change set whose base
moved, with `CADB0502`, and the next holder of the lock removes the elements that the transaction staged
on shared tables (see "A transaction that lost the DDL lock" under the staged changes).

Tests: `TestTransactionalDdl` (single node: commit, rollback, reopen, the resolver, the class table,
the cache isolation, the data removal after the publish, staged changes and constraints on created and
on shared tables, a unique violation in a staged backfill, a migration whose last statement fails, and the
removal of an owned element whose transaction vanished), `TestTransactionalDdlRaces` (single node: a sweep
that works on a job it read before the owner's commit, a branch during a commit, a finalize that is cut
off, a removal slower than the commit, and the sharing of unchanged tables),
`TestStagedElementsAfterALostDdlLock` (single node: an element staged by a transaction that lost the DDL
lock, the same element added by another transaction or by a statement outside one, and a staging
statement or step of a transaction without the lock), `TestSchemaStatementBesideCommittingChangeSet`
(single node: a staged `CREATE INDEX` or `DROP INDEX` with no DDL lock beside a transaction that commits
a change of the same table, before the statement enters the gate and after the last step of a drop),
`TestTransactionalDdlObjects`
(single node: each kind of object with commit and rollback, the isolation of functions and compiled code,
the counters of sequences, the recovery of pending objects, what a dump reads, and the refusals of
autocommit inside a transaction) and
`CamusDB.Cluster.Tests/TestClusterTransactionalDdl` (three nodes: the transaction on a follower and on
the leader, the lock order, lost drivers, a leader move while a change set is pending, a purge that
the new schema leader finishes, a staged index on a shared table from a follower, a leader move
during a staged backfill on the leader and on a follower, staged constraints on shared tables, the other
objects from a follower, a slow follower that holds back the commit and the publish, the shared DDL lock,
and a staged change that runs with no DDL lock). `CamusDB.Cluster.Tests/TestClusterTransactionalDdlFaults`
stops the commit at each of its steps (`ChangeSetStep`): the node of the transaction dies, the schema leader
moves or dies, the client goes away, or the node is slower than its lease. Each case must end with the whole
change set or none of it, as the KV commit decided. `TestTransactionalDdlConcurrency` (one node) and
`CamusDB.Cluster.Tests/TestClusterTransactionalDdlConcurrency` (three nodes) run random DDL transactions
beside each other, beside schema statements outside a transaction, and beside transactions that write the
same table, and compare the result with a model. `TestSchemaPinsAcrossChangeSets` (one node) and two
cases of `TestClusterTransactionalDdl` (the reader and the changer on different nodes) cover the pin of
a read against a change set: a first schema statement that waited for the DDL lock while the holder
changed a table it read, and a commit after such a change. `TestViewDefinitionPins` and two more cases
of `TestClusterTransactionalDdl` cover the pin of a view: a read and a write through a view against
each kind of change of it, a view under the view that was read, and the transaction's own changes. `TestDdlLockWaitOrder`, `TestDdlLockQueue` and four cases of
`TestClusterTransactionalDdl` cover the order of the waiters for the DDL lock: the line of one node, waiters
on three nodes, a transaction that begins on the same node or on another one while a waiter waits, a
waiter that gives up, the statements that share the lock, and the statements of one node that end while
those of another node run.

### 9.3 Schema editions

A schema edition is a named version of the catalog that a request selects with `database@edition`. The user
guide is [schema-editions.md](schema-editions.md). This section describes the model. The paragraphs of §9.2
on the `USING` expressions of an edition block, the deadline, the use of each edition, the dependents of a
type change and index renames give the details of each part.

**Records and deltas.** `SchemaEditions` on `Schema` holds one `EditionRecord` for each edition: number,
name, state, parent, the HLC times of its creation and of its last state change, the deadline, the time at
which the deadline closed the previous edition, the last error, and the `Forgotten` flag. Each record is
stored at `{db}/meta/edition:{number}` (19 digits, so the keys sort by number). The record of the live
migration holds an `EditionMigration`: the ids of the relations and columns that the block created, and the
previous names of the relations, columns and indexes that it renamed. Six schema ops change editions:
`BeginEdition`, `SetEditionState`, `SetEditionDeadline`, `SetColumnUsing`, `RefusePreviousEdition` and
`ForgetEditions`. `EditionDeltaApplier` applies them. The applier never reads a clock: each time in a record
comes from the proposer in the payload, so a replay and a second delivery give the same state. A state step
names the state that it expects, so a second statement that runs against a changed state is refused.

**The block.** `BEGIN EDITION` opens the private schema of the transaction (§9.2) and records the
`BeginEdition` delta. `EditionLifecycleService.RequireAllowedInBlock` limits the statements of the block. A
`DROP` in the block is a rename to a hidden name (`#retired_…`), so the relation keeps its storage and the
previous edition reads it under its previous name. While the migration records, `EditionDeltaApplier`
records each rename, create and drop in the `EditionMigration`. At the `COMMIT`, the change set gets a last
delta that moves the edition from `Starting` to `Active`. The publish of the change set therefore makes the
edition `Active` on every node in one step, and no node ever sees a `Starting` edition.

**The edition view.** The previous edition is a derived `Schema`, built by `EditionView.Build` from the
shared schema and the `EditionMigration`. Renamed relations and columns are copies that carry their previous
names. The copies keep the id, the storage id, the layout version and the indexes of the original, so both
editions read and write the same rows. There are two views: the strict view of the previous edition, and the
implicit view of a request with no edition, which also holds the names that only the new edition has. A view
is built once for each schema version under the schema lock, and it has its own map of table descriptors
and its own bound-query cache. The new edition reads the shared schema directly. With no live migration, no
view exists and name resolution does no new work.

**Selection.** The SQL entry points take the edition off the database name and enter an `EditionSelection`
in an async-local frame (`EditionScope.EnterFrame`). They open nothing. `DatabaseOpener.Open` resolves the
selection after its visibility check (`EditionScope.AttachAsync`): it refuses an unknown or closed edition
(`CADB0853`) and the previous edition after the deadline (`CADB0858`), and it counts the use. While a view is
in scope, `DatabaseDescriptor.Schema`, `TableDescriptors` and `BoundQueries` return the view, so each lookup
by name finds the names of the edition with no change at the lookup sites. `DatabaseDescriptor.Cache` is
null then, so a statement of a view does not use the result cache. The first statement of a transaction
binds its edition number on the `KvTransaction` (`EditionScope.BindAtFirstStatement`). A schema statement
suppresses the scope and binds to the shared schema.

**The pin by identity.** A rename changes no stored format: row keys and index keys use the storage id, an
index names its columns by id, and a view body holds column-id and relation-id tokens. The schema pin
(§9) therefore finds a relation by id when its name misses (`SelectStatementExecutor.FindCatalogSchema`,
`SharedViewOf`), so a transaction that read through an old name commits after the publish. The layout
version check and the write-shape fence stay. The publish of a change set fences the writers of each table
that it changes, so a transaction that wrote such a table before the publish of a block gets the retryable
`CADB0502` at its commit.

**Column expressions in the write path.** A column can hold a `ColumnUsingExpression`: SQL text with
column-id tokens, the result type, the ids of the columns that it reads, the direction (`Up` or `Down`) and
the edition whose writes compute it. A type change is two expressions: `Up` on the new column and `Down` on
the old column. `ComputedColumns` computes them in `RowInserter`, `RowUpdater` and `RowUpserter`, after the
`BEFORE` triggers and before the checks. A write computes each column that has an expression, is writable,
and is not readable in the edition of the write. An update computes a column only when it changed a column
that the expression reads. `RowEncoder.MissingColumnValue` gives a row from before the column NULL for a
column with an `Up` expression, not the default, so the fill computes that row.

**Completion and rollback.** `COMPLETE EDITION` and `ROLLBACK EDITION` run their steps in the statement on
the node that runs it, each step one schema change through `CatalogsManager.ProposeChangeSetEntryAsync`.
There is no job record. A failed step records its error in the edition record, and the same statement
continues from the recorded state. The completion: `Active → Completing` (the parent goes to `Retired`), a
second use check, the move of the views to the new columns, the drops through the ordinary drop paths (a
column drop changes the schema only, `AlterTableTicket.KeepsStoredRows`), then `Completing → Current`.
The rollback: `Active → RollingBack`, the drops of what the block created, then two rename passes (first to
`#moving_{id}`, then to the previous name, so swapped names resolve), then `RollingBack → RolledBack`. While
a step runs, other schema statements of the database are refused with `CADB0855`.

---

## 10. Failure handling & compensation

- **Checkpoint persist-failure (degrade + step-down policy):** the schema delta is already
  committed in Raft and applied in-memory cluster-wide, so a failed checkpoint never causes
  divergence. It leaves a stale load-time cache that the committed log reconciles. The proposer's
  `PersistSchemaCheckpointWithRetryAsync` retries the KV write with bounded backoff (a transient failure, such as a partition
  without a leader, for up to 10 s, so an election does not count as exhaustion); on
  **exhaustion** it applies a defined policy rather than failing the (already-live) DDL:
  - It marks the node **degraded** (`DatabaseDescriptor.MarkSchemaSubsystemDegraded`). The
    degraded flag gates *all* further DDL on this node — both the proposer path
    (`ReplicateAndWaitLocalApplyAsync` throws up front) and the forwarder
    (`TryForwardDdlAsync` throws *before* the leader check, so post-step-down DDL returns a
    typed "degraded" error rather than a confusing "not leader").
  - It requests a **deferred schema-partition step-down** (`RequestDeferredSchemaStepDown`),
    fired from a `finally` *after* the in-flight KV transaction commits/rolls back — the defer
    is essential because, in single-partition clusters, schema and KV share one Raft partition,
    so stepping down before the commit would invalidate the in-flight transaction. Every DDL
    exit path fires it: the four `CommandExecutor` entry points, the leader-change resume
    callback, a schema change that a follower forwarded (`CatalogsManager.PublishForwardedSchemaDeltaAsync`)
    and the decision of a change set (`ChangeSetCommitter.DecideAsync`). A healthy peer then wins the next
    election and takes over.
  - The committed DDL still returns success to the client. The degraded node does not ack any
    *new* version it cannot persist, because it refuses to propose while degraded.
  - **The degraded node repairs its checkpoint without a restart.** The descriptor keeps the highest
    version whose checkpoint was lost (`DatabaseDescriptor.LostCheckpointVersion`). On each tick of
    `CoordinatorJobSweeper`, leader or not, the node takes the version key's lock, reads the persisted
    version, and writes the whole in-memory schema at the version memory holds
    (`SchemaCheckpointWriter.RepairLostCheckpointAsync`). After the commit it clears the degraded state,
    unless a later loss was marked in the meantime (`TryClearSchemaSubsystemDegraded`). The write runs
    even when the persisted version is already at or above the lost version, because an entry checkpoint
    writes the version that memory holds when it runs, so a persisted version does not prove that every
    version below it is on disk. A persisted version above the one in memory means the node has not
    applied the latest entries yet; the pass writes nothing and the next tick tries again. A repair that
    fails (the lock is still held, a partition has no leader) is logged and tried again on the next
    tick. A stall of another node that holds the version key's lock for longer than the checkpoint's
    attempts last therefore ends the degraded state one tick after the lock is free.
  - **A restart also ends it**: a fresh `DatabaseDescriptor` opens non-degraded, replays the committed
    log from the checkpoint version to the head, and writes the full checkpoint
    (`SchemaReplicator.OnSchemaRestoreFinishedAsync`).
  - **The write after a log replay never moves the stored version back.** The checkpoint is shared by
    the cluster, and a node replays only its own log. A node that was down while entries committed ends
    its replay below the stored checkpoint that another node wrote. The write locks the version key,
    reads it, and writes nothing when the stored version is above the replayed one
    (`SchemaCheckpointWriter.PersistFullSchemaCheckpointAsync` returns false). The node then installs
    the stored checkpoint through `SchemaFreshnessReconciler`, since those entries are not delivered to
    it again. A write at the replayed version would have replaced the newer schema with the older one,
    and the node's freshness checks would then compare its version with itself and find nothing.
- **Proposer stopped between the commit and the checkpoint:** the entry is committed and the other
  nodes applied it, but its checkpoint is not on disk, and the proposer is the only writer of an entry
  checkpoint. A node that missed the entry (its database was closed or not yet subscribed when the entry
  was delivered) loads the older checkpoint and cannot repair. The next schema change of the database
  waits for that node's acknowledgement before it is proposed (§6.2), so the next entry's checkpoint
  never comes. The schema leader closes the gap: when it wins the leadership, and on each tick of
  `CoordinatorJobSweeper`, it compares the stored version with the version it applied and writes the
  whole in-memory schema at its version when the stored one is below it
  (`SchemaCheckpointWriter.CatchUpCheckpointAsync`). The write locks the version key and writes only
  forward. It skips while a proposal of this node is between its send and the end of its checkpoint
  (`DatabaseDescriptor.SchemaProposalsInFlight`) or a schema change holds the DDL gate, because that
  gap is a checkpoint still being written. The node that missed the entry then repairs on its next
  freshness check: a miss, the periodic sweep, or the schema lease. A leader that has not applied the
  inherited entries when it wins writes them on a later sweep tick. The catch-up also repairs a stored
  version that a late entry checkpoint of a former leader moved back.
  - **The next checkpoint closes the gap.** An entry checkpoint locks the version key and reads
    it before it writes anything (`SchemaCheckpointWriter.PersistedVersionIsBehindAsync`). A
    persisted version below the entry's base version means that the checkpoint of an earlier
    entry is not on disk. A checkpoint of this entry alone would move the version past that entry,
    and a node that loads the checkpoint skips the log up to the version, so it would never see
    the lost change. The checkpoint then writes the whole in-memory schema in the same transaction
    (`StageFullSchemaAsync`). In a cluster, the first checkpoint of the next leader repairs the KV
    checkpoint with no restart.
  - **The full checkpoint holds every family.** The same write runs after a log replay. It
    writes every live table with all of its layouts in memory and its keyspace catalog, every
    view, sequence, extension and inline function, and the pending change set. It deletes the
    view, sequence, extension, function and change-set keys that memory does not hold, and it
    stages the pending drops and contents retirements. A family left out is lost: an object
    that the log created comes back absent, and a key that the log dropped comes back. The full
    checkpoint deletes no table key: a dropped table's key goes only with its orphan or purge
    record, through the pending drops.
- **Out-of-order / gap on apply:** thrown (apply) or logged+skipped (restore). A gap means a
  node is missing a delta; restore replays in order.
- **DDL transaction abort (`ExecuteDdlInTransaction`):** rolls back the KV transaction, then
  runs an optional `onAbort` compensation. Compensation errors are swallowed+logged so they
  never mask the original exception. Hard crashes need no compensation — the node reloads from
  persisted (rolled-back) metadata.
- **`ADD INDEX` failure:** if the staged add throws before reaching
  `Public`, `TakeBackIndexAsync` records the removal in the job, emits a `DropIndex` delta (removing
  the partial `DeleteOnly`/`WriteOnly` index on every node), deletes the job and purges the entries.
  Since the element is published incrementally but only becomes *usable* at `Public`, an abort never
  leaves a usable phantom index. A removal that cannot finish stays recorded, and the next resume
  finishes it (§7.3, §8.2). A step of a staged change, and this drop, that the log refuses because a
  change set is pending waits for that change set to end.
- **Coordinator interruption (leader loss mid-sequence):** the durable job survives; the new
  schema leader's `ResumeJobsAsync` re-drives the element to `Public` (re-running backfill
  idempotently), or abandons the job after `MaxResumeAttempts` and logs loudly — never a column
  or index left stuck in an intermediate state (§8.2). The former driver, if it is still running,
  is fenced from the record by the successor's newer term, has its fill cancelled, and answers its
  statement from the successor's outcome rather than with "nothing was committed" (§8.2).
- **Two-version gate timeout:** if a live node never acks `FromVersion`/`ToVersion` within
  `SchemaAckWaitTimeout`, the DDL throws. Under the strict infinite live-node lease (opt-in) this is
  also how a dead-but-un-evicted member surfaces; the default finite lease (30 s) instead ages a dead
  node out of the gate so DDL recovers on its own.

---

## 11. End-to-end example: `ALTER TABLE robots ADD COLUMN age INT DEFAULT 0` on a 3-node cluster

This is the full staged path: a follower forwards to the leader, and the coordinator drives
three adjacent deltas (`DeleteOnly → WriteOnly → [backfill] → Public`), gating on the cluster
ack between each.

```
Client → Node B (a follower)
  CommandExecutor.AlterTable
    TryForwardAlterTableAsync: B is not the schema leader for `mydb`
      → operationId = G; HttpSchemaDdlForwarder POSTs the ticket to leader A's /internal/schema-ddl
      → SchemaDdlForwardController on A: leader-check ✔, DdlOperationIdCache.TryGetOrReserve(G) ✔
      → A executes the DDL as leader (below); B awaits the result and returns it to the client

Node A (schema leader): AddColumnAsync (entered the DDL gate for robots; a standalone node runs the same path)
  coordinator = new SchemaChangeCoordinator; coordinator.BackfillAsync = BackfillColumnDefaultsAsync
  RunJobAsync(job{ robots, age, kind=Column, target=Public }, columnDefinition=age INT DEFAULT 0)
    current = Absent;  path = [DeleteOnly, WriteOnly, Public]
    PersistCoordinatorJob(attempt 0)                         // durable, for leader-change resume

    ── step 1: Absent → DeleteOnly ──
      ReplicateAddColumnInStateAsync(age, DeleteOnly)
        entry {From: 7, To: 8, AddColumn age(id=X), DeleteOnly}; ValidateSchemaDelta(clone) ✔
        ReplicateAndWaitLocalApplyAsync: ack-gate v7 → Raft propose+commit (partition=hash("mydb/meta"))
          → InvokeLocalSchemaApply on A; B,C via OnReplicationReceived → ApplyAsync (in-memory, ack v8)
          → spin until A.SchemaVersion ≥ 8 → persist checkpoint (proposer ctx) → WaitForSchemaAcks(8) ✔

    ── step 2: DeleteOnly → WriteOnly ──
      ReplicateElementStateAsync(age, WriteOnly, Column)     // SetElementState; v8 → v9, ack-gated

    ── backfill (current==WriteOnly, next==Public; the gate's semaphore released, robots held) ──
      BackfillColumnDefaultsAsync: fill each row that needs `age` (no column in its layout, a
        DeleteOnly placeholder, or a NULL under a NOT NULL / function / sequence default), in
        256-row batches that lock, re-read, write and commit, before age becomes readable. A
        function or sequence default is evaluated once per row. On a failure, for example a NOT
        NULL column that a row would hold NULL in, the job is re-persisted with target Absent,
        `age` goes back WriteOnly → DeleteOnly → Absent, and the job is deleted.

    ── step 3: WriteOnly → Public ──
      ReplicateElementStateAsync(age, Public, Column)        // v9 → v10, ack-gated

    DeleteCoordinatorJob                                     // reached target → durable job removed
  return success → forwarded back to B → back to client
```

After this returns, every node has `age` at `Public`, the column's immutable id `X` baked
identically everywhere, and the database schema version advanced by three (one per delta). The
two-version gate guarantees no node was ever more than one version behind during the sequence.
Rows that existed before the change were physically backfilled to `age = 0` during the
`WriteOnly` window (so the value is materialized, not only injected at read time); rows still
on an older layout decode with their own version and read `age` with current visibility.

> If A had crashed after, say, the `WriteOnly` ack but before `Public`, the durable job survives:
> whichever node wins schema leadership runs `ResumeJobsAsync`, recomputes the remaining path
> (`[Public]`), re-runs the (idempotent) backfill, and drives `age` to `Public` — the client's
> forwarded call either gets the completed result or a typed error that re-forwards to the new
> leader (dedup by `operationId`).

---

## 12. Invariants checklist (don't break these)

1. **Schema log is single-partition per database** (`GetPrefixPartitionKey($"{db}/meta")`,
   never partition 0). Ordering depends on it.
2. **Deltas are adjacent `FromVersion → FromVersion+1`** and IDs are assigned once by the
   proposer and reused verbatim on apply.
3. **Apply mutates the existing `TableSchema` instance in place** (`Version++`). Pinning and
   query visibility depend on this identity.
4. **Acks are recorded only after a delta is actually applied in-memory.** Checkpoint
   persistence happens separately, in the proposer context — never from the apply callback
   (it would re-enter the schema partition and deadlock).
5. **The two-version gate is checked *before proposing*** the next change.
6. **Row bytes are positional and ID-keyed.** Names are metadata; renames never rewrite data.
7. **Decode layout = row's version; decode visibility = current/pinned version.**
8. **An add must reach `Public` via the coordinator, or be compensated/resumed** — it begins in
   `DeleteOnly` and is driven through `WriteOnly → [backfill] → Public` with the ack gate
   between steps. A failed add is compensated (`DropIndex` / rollback); an interrupted one is
   resumed by the next leader. Still treat any pre-existing non-`Public` element as `Public` on
   load as a safety net for legacy data.
9. **Index state changes do NOT bump `TableSchema.Version`** (indexes aren't in the row layout),
   but they DO advance the database `SchemaVersion` chain. After a `SetElementState(Index)`,
   evict the cached `TableDescriptor` so DML rebuilds with the new index state.
10. **Index backfill writes must be idempotent** (`PutIndexEntriesBatch(backfillMode: true)`): a resume
    re-runs the backfill, and re-indexing the same `(key → rowId)` must be a no-op, not a
    duplicate-key error.
11. **A forwarded DDL is applied at most once**: forward with a stable `operationId` and dedup
    on the leader (`DdlOperationIdCache`) so a lost-response retry never double-bumps the
    schema version.
12. **Every delta is proposed under the DDL gate's semaphore, and no backfill or validation pass
    runs under it** (§4.1). A staged change holds its table instead; a DDL that names a table enters
    the gate for that table. A new long-running phase inside a DDL statement must release the
    semaphore and hold the table, never hold the semaphore across rows.
13. **No flow waits for a pending change set while it holds the DDL gate's semaphore** (§4.1). The
    publish, the abort and the resolver of the change set need that semaphore. A table open under the
    gate passes `waitForPendingChangeSet: false`, and an open after a change that took effect is best
    effort.
14. **A full-schema checkpoint write never moves the stored version back** (§10). It locks the version
    key and reads it first, and writes nothing when the stored version is above the one in memory. The
    checkpoint is shared by the cluster, and a node's memory can be behind it.
15. **A committed entry whose proposer never wrote its checkpoint gets one from the schema leader**
    (§10). A node that missed the entry repairs only from the checkpoint, and no later entry is proposed
    until it does.

---

## 13. Where to look next

### Tests that double as executable documentation

- `CamusDB.Tests/Storage/TestRowEncoder.cs` — positional encode/decode, visibility,
  history layout, drop+re-add identity.
- `CamusDB.Tests/Storage/TestKvTableStore.cs` — scan ordering + `afterRowId` resume.
- `CamusDB.Tests/Storage/TestEmbeddedKahuna.cs` — ack gate, Raft-sourced live membership,
  leader/follower apply.
- `CamusDB.Tests/Catalogs/TestSchemaReplicator.cs` — apply ordering, idempotency, descriptor
  eviction.
- `CamusDB.Tests/CommandsExecutor/TestTableAlterer.cs` — online index add + backfill (local).
- `CamusDB.Tests/CommandsExecutor/TestClusterAddColumn.cs` — coordinator-driven staged
  `AddColumn` across nodes, including physical backfill materialization.
- `CamusDB.Tests/CommandsExecutor/TestPersistentIndexSchema.cs` — index persist → reopen →
  deserialize round-trip; the new path stands alone with `SystemSchema` cleared.
- `CamusDB.Tests/Cluster/InProcessSchemaCluster.cs` — N distinct-node fixture with real Raft,
  ack-based convergence await, and fault injection (pause/kill/force-leader);
  `TestInProcessSchemaCluster.cs` — cluster create-table, paused-node catch-up, force-leader-
  change convergence, and staged `ADD/DROP INDEX` + column-backfill convergence.
- `CamusDB.Tests/Cluster/TestMultiPartitionRouting.cs` — partition routing.
- `CamusDB.Cluster.Tests/TestClusterCheckpointOfAMissedSchemaChange.cs` — a node that missed a
  committed change whose checkpoint is missing: the next schema leader writes it, and a full write of a
  node behind the stored version writes nothing.

### Known limitations & future work

- ~~**Renames.**~~ **Implemented.** `RENAME TABLE`, `RENAME COLUMN`, and
  `RENAME INDEX` are metadata-only operations: the immutable `Id` is preserved so no rows
  or index entries move, and the new name goes into `TableSchema.Columns`/`Indexes`. Column
  renames propagate retroactively to all `SchemaHistory` snapshots (the rename is a label
  change; positional/ID-keyed encoding means every row decodes correctly under the new name
  regardless of schema version). A column rename publishes a new column list for the table and
  for each snapshot, and never edits a list that a statement can hold: statements iterate these
  lists without the schema lock. The snapshots in memory take the new name before the new
  version is published, so a decode plan built for the new version from one of them has the new
  name. A statement that runs across the rename keeps the old name until its last row (§7.4). Every change of `TableSchema.Indexes` (add, drop, rename, state step, comment, foreign-key
  ownership) likewise publishes a new list by compare-and-swap and never edits a published one.
  All three syntaxes are exposed exclusively through SQL via
  the `/execute-sql-ddl` route; no typed REST endpoints are added. Forwarding and cluster
  convergence use the existing `ExecuteDdlInTransaction` + replication path.
- ~~**Ack transport / per-instance tracker.**~~ **Implemented.** `SchemaAckTracker` is now
  a per-`EmbeddedKahuna` instance. `RecordAndPublishSchemaApplied` sends follower acks to the
  leader via `ISchemaAckSender` (HTTP in production, in-process relay in tests). See §6.2.
- **Auto-recovery without restart.** Restart-replay durability is implemented: on open,
  the restore path reads the persisted checkpoint version as a *floor*, replays committed schema
  entries to head, re-persists the checkpoint, and clears the degraded flag (`SchemaReplicator.
  OnSchemaRestoreFinishedAsync`, covered by the schema-restore replay tests). Live recovery from a
  *stale in-memory catalog* is also implemented: the freshness reconciler (§6.4) detects a
  checkpoint version ahead of memory and reloads in place, without a restart, via the open-time,
  miss-triggered, and periodic-sweep probes. A checkpoint that is behind the committed log after
  persist exhaustion is repaired in place by the next checkpoint of a later entry, which writes the
  whole schema, and the degraded node writes the whole schema itself from the coordinator job sweep
  and accepts schema changes again (§10).
- **Auto-retry on schema-version conflict.** A DML/read transaction whose pin is invalidated by a
  concurrent `ALTER` is refused with the retryable `CADB0502` (§9); the client replays it. The
  server does not yet replay it transparently against the new version.
- ~~**Staged `DROP INDEX`.**~~ **Implemented.** A drop outside a transaction takes the index
  `Public → WriteOnly → DeleteOnly → Absent`, one acknowledged step at a time, and purges its entries
  in the background (§7.3).
- **Backfill cost under load.** A staged backfill writes the entries of a batch in two round trips
  (§7.3). `BenchIndexBackfill` (`CamusDB.Cluster.Tests`, explicit) measures it in process, on three
  nodes, for 20,000 rows and twelve writers that run two-row transfers. Against two round trips per
  entry, the median build went from 16.1 s to 7.4 s, and the writers kept 38% of their rate during the
  build (43% before), so the dip is a little deeper and less than half as long. With no other load the
  build went from 2.9 s to 1.9 s. Two round trips per entry on the Caraxes `schema-preflight` scenario
  took 40 s, with the load at 52% of its throughput during the build and at 72% once the index was
  maintained (2026-10-21). That scenario has not been run again with the batch.
- **Legacy index cleanup.** `SystemSchema` index storage is read-only legacy (§7.3); remove it
  once all databases are known to be migrated.
- **Broader failure-injection coverage.** The in-process harness supports concurrent DML during
  ALTER, coordinator failover mid-sequence, node rejoin replay, dead-member lease, and persist-
  failure recovery scenarios — worth expanding into a standing suite.
- **Edition lifecycle without a job record.** `COMPLETE EDITION` and `ROLLBACK EDITION` run their steps in
  the statement (§9.3). A stop of the process or a change of leader in the middle leaves the edition in
  `Completing` or `RollingBack` until an operator runs the statement again. The completion does not drain
  the open transactions of the previous edition: their next statement is refused with `CADB0853`.
