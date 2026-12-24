# Benchmarking against CockroachDB

`CamusDB.Workload` can drive a PostgreSQL-compatible database through Npgsql with `--backend postgres`.
The same workload shapes then run against a 3-node CamusDB cluster and a 3-node CockroachDB cluster
on one machine, and `compare` judges each pair of runs. This page covers how to set the two clusters
up alike, how to run the comparison, and what differs between the two runs by design.

- [Setup](#setup)
- [Running the comparison](#running-the-comparison)
- [Load generator inside the Docker network](#load-generator-inside-the-docker-network)
- [Repeated pairs](#repeated-pairs)
- [The workload matrix](#the-workload-matrix)
- [Fairness](#fairness)
- [Differences between the backends](#differences-between-the-backends)
- [Reading the results](#reading-the-results)
- [Limitations](#limitations)

## Setup

Two compose files define the clusters:

| File | Cluster | SQL endpoints from the host |
|------|---------|-----------------------------|
| `docker/local.yml` + `docker/local.bench.yml` | CamusDB, built from the checkout | gRPC `http://localhost:6095`, `6096`, `6097` |
| `docker/cockroach.yml` | CockroachDB, version pinned by `COCKROACH_VERSION` | `localhost:26257`, `26258`, `26259` |

Both give every node the same limit: `NODE_CPUS` CPUs (default 1) and `NODE_MEMORY` of memory
(default `4g`). Export the same values before starting either cluster. `docker/local.bench.yml` also
mounts `docker/config.cluster.bench.yml`, which serves CamusDB's client-facing gRPC port in plaintext,
as CockroachDB's SQL port is with `--insecure`.

`NODE_CPUSET` pins the three nodes of either cluster to a set of CPUs, for example `0-7`. The nodes
share the set. `CAMUS_PARTITIONS` sets CamusDB's number of data partitions (default 3).
`CAMUS_BENCH_CONFIG` mounts another server configuration in place of `config.cluster.bench.yml`.

Run one cluster at a time. The clusters share the machine, and a second running cluster takes CPU from
the one under test.

```sh
export NODE_CPUS=1 NODE_MEMORY=4g

docker compose -f docker/local.yml -f docker/local.bench.yml up -d --build
# ... run the CamusDB side, then:
docker compose -f docker/local.yml -f docker/local.bench.yml stop

docker compose -f docker/cockroach.yml up -d
# ... run the CockroachDB side, then:
docker compose -f docker/cockroach.yml stop
```

`docker/cockroach.yml` initializes the cluster with a one-shot `crdb-init` container, and enables read
committed isolation so the workload's default isolation level runs as read committed.

### Docker Desktop resources

Docker Desktop runs containers in a VM with its own CPU and memory limit, which caps the three nodes
together. `docker info` shows it (`NCPU`, `MemTotal`). On Windows the VM is WSL 2, configured in
`%UserProfile%\.wslconfig`:

```ini
[wsl2]
processors=14
memory=24GB
```

Run `wsl --shutdown` and restart Docker Desktop for the change to apply. Leave CPUs outside the VM for
the load generator, which runs on the host: with 3 nodes of `NODE_CPUS=4` on a 24-thread machine,
`processors=14` gives the nodes 12 CPUs and leaves 10 threads to the host.

## Running the comparison

`scripts/bench-vs-cockroach.sh` runs the matrix against the cluster that is up, then compares:

```sh
scripts/bench-vs-cockroach.sh run camus     results/2026-12-22
scripts/bench-vs-cockroach.sh run cockroach results/2026-12-22
scripts/bench-vs-cockroach.sh compare       results/2026-12-22
```

Each `run` loads the datasets (`init` is idempotent, so a second run reuses them) and writes one run
directory per shape. The CamusDB side runs every shape twice, back to back, so both arms see the same
state of the data:

| Directory | Arm | Client options |
|-----------|-----|----------------|
| `<output>/camus/` | routed, the main comparison | `--routing-mode Learned --routing-nodes "$CAMUS_ROUTING_NODES"` |
| `<output>/camus-unrouted/` | unrouted | `--routing-mode Off` |
| `<output>/cockroach/` | CockroachDB | `--backend postgres` |

A routed transaction runs on the node that leads the table of its first statement. An unrouted one
starts on the next endpoint of the client's pool, as the CockroachDB connections are spread over the
nodes. See [Differences between the backends](#differences-between-the-backends) for why the two arms
differ. Set `CAMUS_ARMS=routed` to run the routed arm only, in half the time.

A third arm, `auto`, is off by default. It passes no routing options, so the client learns from the
servers' replies which endpoint reaches which node. Its runs go to `<output>/camus-auto/`, and
`compare` adds `compare/camus-auto/` (against CockroachDB) and `compare/auto-routing/` (against the
routed arm). It needs a client and a server that both support this; with older ones the arm behaves as
unrouted.

Learned routing engages only for the nodes `CAMUS_ROUTING_NODES` names, and a map that names none
would leave the routed arm unrouted without an error. Before the first measured run, the script reads
each node's Raft address from `SHOW PARTITIONS` and stops if the map leaves one out. The default map
matches `docker/local.yml`; set it when the nodes or the endpoints differ, for example when the load
generator runs inside the Docker network.

`compare` writes one `comparison.md` per shape:

| Directory | Baseline | Candidate |
|-----------|----------|-----------|
| `<output>/compare/camus/` | CockroachDB | routed CamusDB |
| `<output>/compare/camus-unrouted/` | CockroachDB | unrouted CamusDB |
| `<output>/compare/routing/` | unrouted CamusDB | routed CamusDB |

`compare` exits with 1 when a gate fails in any pair, for example because a run failed its correctness
check, and when it finds no pair. Each `comparison.md` lists the gates that failed.

Environment variables set the matrix. Use the same values for both runs.

| Variable | Default | Meaning |
|----------|---------|---------|
| `ROWS`, `TABLES` | `100000`, `6` | Accounts dataset size; `fanout` needs at least 2 tables |
| `WORKERS` | `32` | Closed-loop workers of the accounts, bank and fanout runs |
| `DURATION`, `WARMUP`, `DRAIN` | `60s`, `15s`, `10s` | Phases of every run |
| `BEFORE_RUN` | | A command to run before each measured run, split on spaces; the name of the shape is added as its last argument |
| `ISOLATION` | `read_committed` | Isolation level of the point-reads, accounts and TPC-H shapes; bank, fanout and TPC-C always run at serializable |
| `SWEEP` | `8,32,128` | Worker counts of the concurrency sweep; empty skips it |
| `TPCC_WAREHOUSES`, `TPCC_SCALE`, `TPCC_WORKERS` | `4`, `0.1`, `16` | TPC-C size and concurrency |
| `TPCH_SCALE`, `TPCH_WORKERS`, `TPCH_DURATION` | `0.05`, `4`, `180s` | TPC-H scale factor, query streams and measured window |
| `SEED`, `DATABASE` | `1847`, `bench` | Dataset seed and database name prefix |
| `CAMUS_ENDPOINT`, `CAMUS_NODES`, `COCKROACH_ENDPOINT` | the compose ports | Where each cluster listens |
| `CAMUS_ROUTING_NODES` | `docker/local.yml`'s nodes | Each node's Raft address mapped to its `CAMUS_ENDPOINT` entry |
| `CAMUS_ARMS` | `routed unrouted` | The CamusDB arms to run: `routed`, `unrouted`, `auto` |
| `SHAPES` | all | The shapes to run, by the names in the matrix below |
| `BANK_READ_PERCENT` | `0` | Share of balance reads in the bank shape; the rest are transfers |
| `CONNECTIONS` | the workload's default | Client connections |
| `RUN_ARGS` | | Extra workload options for every measured CamusDB run |
| `COCKROACH_CONNECTION_OPTIONS` | | Extra Npgsql connection options, for a CockroachDB cluster that needs a login |
| `LOADGEN` | `host` | `host` or `network`; see the next section |
| `WORKLOAD_DIR` | | A published `CamusDB.Workload` to use as is, instead of publishing the checkout |

The workload can also be run by hand. Add `--backend postgres` and a CockroachDB `--endpoint` to any
`init`, `run` or `cleanup` command of a supported shape.

## Load generator inside the Docker network

`LOADGEN=network` runs the workload in a container on the cluster's own network. Its requests then do not
pass Docker's port forwarding, which adds latency that differs between the two databases (see
[Limitations](#limitations)). Use it for every latency result.

```sh
LOADGEN=network LOADGEN_CPUSET=8-15 scripts/bench-vs-cockroach.sh run camus results/2026-12-22
```

The default endpoints and the default routing map change to the nodes' names inside the network.
`LOADGEN_CPUSET` pins the container to CPUs that the nodes do not use. `LOADGEN_IMAGE`, `CAMUS_NETWORK`
and `COCKROACH_NETWORK` override the image and the network names.

## Repeated pairs

One run per database cannot show a difference smaller than the variation between two runs of the same
database. `scripts/bench-pairs.py` repeats the comparison and summarizes the ratios:

```sh
scripts/bench-pairs.py run results/w8 --arms cockroach,routed,unrouted --workers 8 --reps 5 \
  --node-cpuset 0-7 --client-cpuset 8-15
scripts/bench-pairs.py report results/w8
```

It **deletes the volumes of both compose projects** (`docker compose down -v`) before and after every
run, so that each run starts on an empty cluster. Do not use it beside clusters whose data you need.

- One repetition at one worker count is a block. A block runs every arm once, and the order of the arms
  rotates from block to block, so a slow drift of the machine does not always affect the same arm.
- A ratio is computed inside a block, between runs a few minutes apart. The report gives the median
  ratio and the number of blocks that the arm won.
- The report lists every run, including invalid and slow ones.
- During the measured window it samples each node's CPU time and the disk's flushes once a second, and
  each CamusDB node's `SHOW ENGINE STATS` every 5 seconds. It reports CPU milliseconds per operation, the
  share of transactions that ran on the leader, the disk's time per flush, and the disk's writes, flushes
  and kilobytes per transfer. The disk figures cover the three nodes together.
- After each run it records the container limits and the placement of the table's replicas and leader.
- An arm whose server configuration is refused stays in the report as a run without a result, and the
  campaign goes on.
- `--move-leader-every <seconds>` hands the table's leader to the next CamusDB node through
  `/v1/cluster/transfer-leadership` while the load runs, and writes each move to `leader-moves.jsonl`.
  The request is sent inside the leader's container, because a server without authentication accepts
  cluster administration only from its own machine.
- `--pin-leaders camus1,camus2` keeps the leader of each table, in table order, on the node named for it.
  It looks every two seconds and moves a leader that is elsewhere, with the moves in the same file. The
  placement was constant when no move falls inside the measured window. Two tables whose rows are on one
  partition have one leader, so give them the same node.
- `--shape tpcc` and `--shape tpch` take `--workers` and `--duration` too. Their sizes come from the
  `TPCC_*` and `TPCH_*` variables of `bench-vs-cockroach.sh`.
- `--kill-leader-at <seconds>` kills the CamusDB node that leads the table, without a shutdown, that many
  seconds after the load generator starts. The node starts again after `--kill-downtime` seconds (20 by
  default). `leader-kill.jsonl` has the times. The CPU figures of such a run are not comparable, because the
  node's counter starts again.
- `--max-flush-ms <ms>` probes the disk before each run with small synced appends and waits until one
  takes at most this long. A consumer SSD can flush several times slower for a while after long writes.
  The report lists the disk's mean time per flush during every run. Compare runs only when it is similar.
- Each run keeps the full log of every node and the `LOG` files of its RocksDB engines.
- A stopped campaign continues where it left off: a run directory that exists is not run again.

An arm is `cockroach`, `routed`, `unrouted` or `auto`. Suffixes change a CamusDB arm: `+pipeline` and
`+begin` add `--pipeline` and `--begin-with-first-statement`, and `@<file>` mounts another server
configuration. `@docker/config.cluster.bench-profile.yml` adds the Prometheus endpoint, which has the
latency distributions that `SHOW ENGINE STATS` does not. `cockroach@<file>` adds a compose file to the
CockroachDB cluster, such as `docker/cockroach.tls.yml`, which encrypts the traffic between its nodes.
On a CamusDB arm, a file with a `services:` key is added to the cluster as a compose file in the same way.
Use one that names other images to compare two builds of CamusDB in one campaign.
Every default is in `scripts/bench-pairs.py run --help`.

## The workload matrix

| Run | Shape | What it exercises |
|-----|-------|-------------------|
| `point-reads` | accounts, 100% reads | The read path and the cost of one round trip |
| `accounts-mixed` | accounts, 60/40 | Point reads plus conflict-free read-modify-write transactions |
| `bank-serializable` | bank | Contended two-row transfers at serializable: conflicts, retries, conservation of the balance total |
| `fanout` | fanout | Transfers at serializable that always span two tables. Whether they cross partitions or ranges depends on where the tables are; see [Placement of small tables](#differences-between-the-backends) |
| `tpcc` | TPC-C mix | An OLTP mix at serializable, with the TPC-C consistency conditions checked after the run |
| `tpch` | TPC-H | The 22 analytical queries, each answer checked against a reference taken before the window |
| `accounts-sweep` | accounts, one run per worker count | Where throughput stops growing with concurrency |

Every run checks its own correctness as well as measuring it: balance conservation and the per-row
check for the transfer shapes, the version total for accounts, the consistency conditions for TPC-C,
and verified answers for TPC-H. A run whose check fails is marked so in its summary, whatever its
throughput.

TPC-C and TPC-H also fail when the window is too short to commit every TPC-C transaction type or to
verify every TPC-H query, because the run then says nothing about the ones it missed. TPC-H runs its
queries in turn, so its window must hold at least 22 executions; raise `TPCH_DURATION` if a slow
cluster misses some.

## Fairness

The comparison holds these equal:

- **Resources.** The same CPU and memory limit on every node of both clusters.
- **Durability.** Both sync their write-ahead log on every commit: CamusDB through Kahuna's default
  `WalSyncWrites = true`, CockroachDB by default. A CamusDB run records its engine settings in
  `cluster-facts.json`.
- **Replication.** Three nodes and three replicas of every partition or range.
- **Transport.** Clients of both connect without TLS.
- **Isolation.** The same level, passed as `--isolation`. Before a CockroachDB run starts, the workload
  checks with `SHOW transaction_isolation` that the server gives the level it asked for, and refuses
  the run if it does not. Read committed differs between the two databases; see the next section.
- **Data and work.** The same seed, dataset, schema fingerprint, mix and worker count. `compare` blocks
  any difference in these.
- **Client concurrency.** Each worker has one operation in flight on both backends.

## Differences between the backends

These differ by design. `manifest.json` records them, and `compare` reports the backend, client
package and protocol as waived.

- **Backend, client package and protocol.** CamusDB.Client over gRPC against Npgsql over the
  PostgreSQL protocol (`pgwire`).
- **Where a transaction runs.** A CamusDB transaction that runs on a node other than the leader of the
  partition it reads pays for it on every statement. Each read of a serializable optimistic
  transaction makes four to five sequential round trips to the leader: one to register the read with
  the transaction's coordinator, the read itself, a re-read of every key the transaction read before
  (its read floor), and one to record what it read. On the leader the same read costs no round trip.
  CockroachDB's node that receives a statement forwards each read and write to the range's
  leaseholder in one round trip. The routed arm uses CamusDB.Client's learned routing to run every
  transaction on its table's leader. A transaction whose tables are led by different nodes, as in
  `fanout` across partitions and in TPC-C, still sends some of its statements to another node. On the
  2,000-row bank shape at 8 workers, 50/50, serializable, one partition, with the load generator inside
  the Docker network, the medians of three paired runs were 2,407 operations per second for the unrouted
  arm, 2,950 for the routed arm and 3,796 for CockroachDB. The machine was a 16-thread Linux laptop with
  one NVMe drive, and the nodes shared 8 of its threads. `manifest.json` records the routing mode and map,
  and `compare` reports them without blocking.
- **Placement of small tables.** CamusDB places each table on a partition by a hash of its key prefix, so
  two tables share a partition or not by chance. CockroachDB keeps small neighboring tables in one
  range, so by default a `fanout` transfer commits in a single range. To give every table its own range,
  set the cluster settings `spanconfig.range_coalescing.system.enabled` and
  `spanconfig.range_coalescing.application.enabled` to `false` before the tables are created. Check the
  placement before you compare: `SHOW RANGES FROM TABLE` works on both databases. With 8 workers, 100%
  transfers, serializable, medians of three runs, CamusDB made 1,532 transfers per second with both tables
  on one partition, 737 on two partitions with one leader and 536 with the leaders on different nodes.
  CockroachDB made 2,028 in one range and 1,989 in two ranges with leaseholders on different nodes.
- **Cache size.** A CamusDB node takes 10% of its memory for the RocksDB block cache, 409 MiB on a 4 GB
  node, and its memtables are charged to the same cache. `docker/cockroach.yml` starts CockroachDB with
  `--cache=.25`, about 1 GB on the same node. On TPC-H at scale 0.05 the difference did not change the
  result: two runs with CamusDB at 409 MiB completed 339 and 340 queries, and two at 800 MiB completed 343
  and 343. Set `kahuna.rocksdb_shared_memory_budget_mb` to compare with equal caches.
- **Where a query runs.** A statement with a join or a subquery gets no routing advice, so it runs on the
  node that receives it. The 22 TPC-H queries at scale 0.05, one stream, took 14.5 seconds on the node that
  led all eight tables and 35 seconds on each of the other two.
- **Table statistics.** `ANALYZE` on CamusDB updates the statistics of the node that runs it. Another
  node keeps the statistics it has in memory until they are evicted or the node restarts. Run `ANALYZE`
  on every node before you compare plans or single queries between nodes.
- **Connections.** CamusDB.Client multiplexes many operations over a few connections (`--connections`,
  default 8). A PostgreSQL connection runs one statement at a time, so the postgres backend keeps one
  pooled connection per worker, divided evenly over the endpoints; an open-loop run keeps up to 512.
- **BEGIN.** By default CamusDB sends `BEGIN` as its own round trip, and Npgsql sends it with the
  first statement. Pass `--begin-with-first-statement` to send CamusDB's `BEGIN` in the same exchange as
  the first statement too, as a one-statement pipeline. A bank transfer then costs five exchanges on both
  databases. The flag applies to accounts, bank, fanout and tpcc over gRPC, and changes nothing on the
  postgres backend. `summary.json` counts the round trips each backend made, and `manifest.json` records
  the flag.
- **Read-only transactions.** TPC-C's Order-Status and Stock-Level run as read-only snapshot
  transactions on CamusDB. On CockroachDB they run as ordinary serializable transactions.
- **Column types.** The shapes' DDL is written for CamusDB. On CockroachDB `INT64` becomes `BIGINT`,
  `STRING` becomes `TEXT`, and the accounts table's `OID` key becomes `TEXT`.
- **TLS between nodes.** CamusDB's Raft traffic between the nodes keeps TLS, because the image
  always passes `--raft-certificate`. CockroachDB's `--insecure` nodes talk to each other in
  plaintext. To compare with both encrypted, add the arm `cockroach@docker/cockroach.tls.yml` to
  `scripts/bench-pairs.py`. On the bank shape, over three paired runs at each worker count, encryption cost
  CockroachDB about 2% more CPU per operation at 8 workers and nothing measurable at 256. CamusDB's median
  ratio to CockroachDB was 0.76 against plaintext and 0.78 against TLS at 8 workers, and 3.07 against both
  at 256. The cipher suites still differ: CamusDB negotiated AES-256-GCM and CockroachDB AES-128-GCM.
- **Read committed.** CamusDB's optimistic read committed checks at commit that no row the transaction
  read has changed since, and aborts the commit if one has. CockroachDB follows PostgreSQL: each
  statement reads a new snapshot, and nothing checks earlier reads. A transfer reads a balance and
  writes back the computed value, so at read committed on CockroachDB a concurrent transfer to the same
  row overwrites it (a lost update) and the run fails its conservation check. The postgres backend
  therefore refuses `bank` and `fanout` at read committed, and the matrix runs both at serializable.
  `accounts` runs at read committed unless `ISOLATION` says otherwise: it checks only its
  `version = version + 1` total, a relative update that read committed keeps correct. TPC-C at read
  committed passes its consistency checks on CockroachDB, but the matrix runs it at serializable, as the
  TPC-C specification requires.
- **Retries.** Both backends retry a conflicted transaction the same way. CockroachDB's retryable
  error is SQLSTATE `40001`, and its "result is ambiguous" (`40003`) after a commit counts as an
  indeterminate transaction, as CamusDB's outcome-unknown codes do.

The postgres backend refuses the options that depend on a CamusDB feature, instead of ignoring them:
`--pipeline`, `--locking pessimistic`, `--routing-mode`, `--routing-nodes`, `--protocol rest`,
`--scan-probe-interval`, `--node-endpoint`, `--client-round-trip-profile`, and the `append`, `rw`,
`predicate` and `tokens` shapes.

## Reading the results

Start with each run's `summary.md` and its correctness verdict, then the comparisons. Read
`compare/camus/` for the comparison itself; `compare/camus-unrouted/` and `compare/routing/` show how
much of the result depends on where CamusDB's transactions run.

- `comparison.md` gives the throughput ratio, CamusDB's completed operations per second divided by
  CockroachDB's, next to both latency distributions. A ratio below 1 is a shape where CamusDB is
  slower.
- Its gates fail when either run is INVALID or failed its correctness check, whatever the ratio. A
  run that broke an invariant did different work from one that kept it, so its throughput is not
  evidence. The failure names the run's first recorded problem.
- It warns that build and durability equality was not verified, because only the CamusDB run has
  `cluster-facts.json`. Compare the durability settings by hand from the Fairness section above.
- `tpcc.json` and `tpch.json` break the TPC-C and TPC-H runs down per transaction type and per query,
  which shows the operations that cost CamusDB the most.
- `accounts-sweep/sweep.md` lists throughput and latency per worker count, which shows where each
  cluster stops scaling. Compare the shape of the two curves before their peaks.

## Limitations

- The clusters and the load generator share one machine. Read results as a comparison between the two
  databases under the same constraints, not as the capacity of either.
- Containers have a CPU quota but are not pinned to cores unless `NODE_CPUSET` is set, so the operating
  system schedules them across all of the machine's or VM's CPUs.
- On Docker Desktop, traffic from a load generator on the host passes through Docker's port forwarding.
  It added a tail of about 40 ms to CamusDB's gRPC requests: at 8 workers, a single-round-trip read had a
  p99 of about 41 ms from the host and about 4 ms from a container on the cluster's network, and
  throughput rose by 45%. CockroachDB's throughput rose by 6–8%. For latency results, use
  `LOADGEN=network`.
- CockroachDB throttles an unlicensed multi-node cluster 7 days after it is initialized. Recreate the
  cluster with `docker compose -f docker/cockroach.yml down -v` before a later benchmark.
- The postgres backend runs the accounts, bank, fanout, tpcc and tpch shapes only.
