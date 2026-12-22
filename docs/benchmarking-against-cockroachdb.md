# Benchmarking against CockroachDB

`CamusDB.Workload` can drive a PostgreSQL-compatible database through Npgsql with `--backend postgres`.
The same workload shapes then run against a 3-node CamusDB cluster and a 3-node CockroachDB cluster
on one machine, and `compare` judges each pair of runs. This page covers how to set the two clusters
up alike, how to run the comparison, and what differs between the two runs by design.

- [Setup](#setup)
- [Running the comparison](#running-the-comparison)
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

Environment variables set the matrix. Use the same values for both runs.

| Variable | Default | Meaning |
|----------|---------|---------|
| `ROWS`, `TABLES` | `100000`, `6` | Accounts dataset size; `fanout` needs at least 2 tables |
| `WORKERS` | `32` | Closed-loop workers of the accounts, bank and fanout runs |
| `DURATION`, `WARMUP`, `DRAIN` | `60s`, `15s`, `10s` | Phases of every run |
| `SWEEP` | `8,32,128` | Worker counts of the concurrency sweep; empty skips it |
| `TPCC_WAREHOUSES`, `TPCC_SCALE`, `TPCC_WORKERS` | `4`, `0.1`, `16` | TPC-C size and concurrency |
| `TPCH_SCALE`, `TPCH_WORKERS`, `TPCH_DURATION` | `0.05`, `4`, `180s` | TPC-H scale factor, query streams and measured window |
| `SEED`, `DATABASE` | `1847`, `bench` | Dataset seed and database name prefix |
| `CAMUS_ENDPOINT`, `CAMUS_NODES`, `COCKROACH_ENDPOINT` | the compose ports | Where each cluster listens |
| `CAMUS_ROUTING_NODES` | `docker/local.yml`'s nodes | Each node's Raft address mapped to its `CAMUS_ENDPOINT` entry |
| `CAMUS_ARMS` | `routed unrouted` | The CamusDB arms to run |

The workload can also be run by hand. Add `--backend postgres` and a CockroachDB `--endpoint` to any
`init`, `run` or `cleanup` command of a supported shape.

## The workload matrix

| Run | Shape | What it exercises |
|-----|-------|-------------------|
| `point-reads` | accounts, 100% reads | The read path and the cost of one round trip |
| `accounts-mixed` | accounts, 60/40 | Point reads plus conflict-free read-modify-write transactions at read committed |
| `bank-serializable` | bank | Contended two-row transfers at serializable: conflicts, retries, conservation of the balance total |
| `fanout` | fanout | Transfers at serializable that always span two tables, so every transaction crosses partitions (CamusDB) or ranges (CockroachDB) |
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
  2,000-row bank shape at 8 workers, 50/50, one partition, with the load generator inside the Docker
  network, the unrouted arm made 812 to 1,019 operations per second, the routed arm 1,467 to 1,735,
  and CockroachDB 1,701. `manifest.json` records the routing mode and map, and `compare` reports them
  without blocking.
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
  plaintext. This costs CamusDB some CPU that CockroachDB does not spend.
- **Read committed.** CamusDB's optimistic read committed checks at commit that no row the transaction
  read has changed since, and aborts the commit if one has. CockroachDB follows PostgreSQL: each
  statement reads a new snapshot, and nothing checks earlier reads. A transfer reads a balance and
  writes back the computed value, so at read committed on CockroachDB a concurrent transfer to the same
  row overwrites it (a lost update) and the run fails its conservation check. The postgres backend
  therefore refuses `bank` and `fanout` at read committed, and the matrix runs both at serializable.
  `accounts` stays at read committed: it checks only its `version = version + 1` total, a relative
  update that read committed keeps correct. TPC-C at read committed passes its consistency checks on
  CockroachDB, but the matrix runs it at serializable, as the TPC-C specification requires.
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
- Containers have a CPU quota but are not pinned to cores, so the operating system schedules them
  across all of the VM's CPUs.
- On Docker Desktop, traffic from a load generator on the host passes through Docker's port forwarding.
  It added a tail of about 40 ms to CamusDB's gRPC requests: at 8 workers, a single-round-trip read had a
  p99 of about 41 ms from the host and about 4 ms from a container on the cluster's network, and
  throughput rose by 45%. CockroachDB's throughput rose by 6–8%. For latency results, run the load
  generator in a container on the cluster's network (`camusdb_custom_net` or `camusdb-cockroach_crdb_net`)
  and address the nodes by their network names or addresses, in `CAMUS_ROUTING_NODES` too.
- CockroachDB throttles an unlicensed multi-node cluster 7 days after it is initialized. Recreate the
  cluster with `docker compose -f docker/cockroach.yml down -v` before a later benchmark.
- The postgres backend runs the accounts, bank, fanout, tpcc and tpch shapes only.
