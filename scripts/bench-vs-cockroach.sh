#!/usr/bin/env bash
#
# Runs the same CamusDB.Workload matrix against a 3-node CamusDB cluster (docker/local.yml) and a
# 3-node CockroachDB cluster (docker/cockroach.yml), then compares each pair of runs.
#
#   scripts/bench-vs-cockroach.sh run camus     <output-dir>
#   scripts/bench-vs-cockroach.sh run cockroach <output-dir>
#   scripts/bench-vs-cockroach.sh compare       <output-dir>
#
# Start only the cluster under test: both share one machine, and a second running cluster takes CPU
# from the first. The matrix and every setting are the same for both targets; set them through the
# environment variables below, with the same values for both runs. See
# docs/benchmarking-against-cockroachdb.md.

set -u

ROWS="${ROWS:-100000}"                    # accounts rows over all tables
TABLES="${TABLES:-6}"                     # accounts tables; fanout needs at least 2
WORKERS="${WORKERS:-32}"                  # closed-loop workers per run
DURATION="${DURATION:-60s}"               # measured window per run
WARMUP="${WARMUP:-15s}"
DRAIN="${DRAIN:-10s}"
SWEEP="${SWEEP:-8,32,128}"                # worker counts of the accounts concurrency sweep; empty skips it
TPCC_WAREHOUSES="${TPCC_WAREHOUSES:-4}"
TPCC_SCALE="${TPCC_SCALE:-0.1}"
TPCC_WORKERS="${TPCC_WORKERS:-16}"
TPCH_SCALE="${TPCH_SCALE:-0.05}"
TPCH_WORKERS="${TPCH_WORKERS:-4}"
# TPC-H runs its 22 queries in turn, and the run fails unless every one completes inside the window.
TPCH_DURATION="${TPCH_DURATION:-180s}"
SEED="${SEED:-1847}"
DATABASE="${DATABASE:-bench}"

CAMUS_ENDPOINT="${CAMUS_ENDPOINT:-http://localhost:6095,http://localhost:6096,http://localhost:6097}"
# The nodes' HTTP API, which the CamusDB runs read for cluster-facts.json (build and WAL settings).
CAMUS_NODES="${CAMUS_NODES:-camus1=http://localhost:5095,camus2=http://localhost:5096,camus3=http://localhost:5097}"
# Each node's Raft address mapped to its entry in CAMUS_ENDPOINT. With it the client runs each
# transaction on the node that leads the table of the transaction's first statement. The default
# matches docker/local.yml and the gRPC ports it publishes on the host.
CAMUS_ROUTING_NODES="${CAMUS_ROUTING_NODES:-172.31.0.2:7070=http://localhost:6095,172.31.0.3:7072=http://localhost:6096,172.31.0.4:7074=http://localhost:6097}"
# The CamusDB arms. routed is the main comparison; unrouted starts every transaction on the next
# endpoint of the pool, as the CockroachDB clients are spread over the nodes.
CAMUS_ARMS="${CAMUS_ARMS:-routed unrouted}"
COCKROACH_ENDPOINT="${COCKROACH_ENDPOINT:-localhost:26257,localhost:26258,localhost:26259}"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORKLOAD_DLL="$ROOT/CamusDB.Workload/bin/Release/net10.0/CamusDB.Workload.dll"

usage() {
  sed -n '3,9p' "$0" | sed 's/^# \{0,1\}//'
  exit 2
}

# The workload is built once in Release, so the client spends the same, small share of CPU on both runs.
build_workload() {
  dotnet build "$ROOT/CamusDB.Workload/CamusDB.Workload.csproj" -c Release -v q -nologo > /dev/null || {
    echo "building CamusDB.Workload failed" >&2
    exit 1
  }
}

workload() {
  dotnet "$WORKLOAD_DLL" "$@"
}

# The directory of each arm under the output directory. The routed CamusDB arm keeps the plain name,
# so the main comparison reads cockroach/ against camus/.
arm_dir() {
  case "$1" in
    routed) echo camus ;;
    unrouted) echo camus-unrouted ;;
    cockroach) echo cockroach ;;
  esac
}

# Sets ARM_ARGS to the run options of one arm. Measured runs only: init takes none of them.
arm_args() {
  case "$1" in
    routed) ARM_ARGS=(--node-endpoint "$CAMUS_NODES" --routing-mode Learned --routing-nodes "$CAMUS_ROUTING_NODES") ;;
    unrouted) ARM_ARGS=(--node-endpoint "$CAMUS_NODES" --routing-mode Off) ;;
    cockroach) ARM_ARGS=() ;;
  esac
}

# Learned routing engages only for the nodes its map names, so a map that names none leaves the routed
# arm unrouted without an error. Each node reports its own Raft address in the node column of SHOW
# PARTITIONS, and every one must be a key of CAMUS_ROUTING_NODES.
check_routing_map() {
  local entry url identity bad=0
  local entries
  IFS=',' read -ra entries <<< "$CAMUS_NODES"
  for entry in "${entries[@]}"; do
    url="${entry#*=}"
    identity="$(curl -s --max-time 10 -X POST "$url/execute-sql-query" -H 'Content-Type: application/json' \
      -d "{\"databaseName\":\"$DATABASE\",\"sql\":\"SHOW PARTITIONS\"}" \
      | grep -oE '"rows":\[\["[^"]+"' | sed 's/.*\["//; s/"$//')"
    if [ -z "$identity" ]; then
      echo "could not read the Raft address of ${entry%%=*} from $url" >&2
      bad=1
    elif [[ ",$CAMUS_ROUTING_NODES" != *",$identity="* ]]; then
      echo "CAMUS_ROUTING_NODES does not name ${entry%%=*}, whose Raft address is $identity" >&2
      bad=1
    fi
  done
  if [ "$bad" = 1 ]; then
    echo "set CAMUS_ROUTING_NODES to map every node's Raft address to its CAMUS_ENDPOINT entry, or CAMUS_ARMS=unrouted" >&2
    exit 2
  fi
}

# One measured run per arm, the arms of a shape back to back so they see the same state of the data.
# A failed or invalid run is reported and the matrix goes on, so one bad shape does not cost the rest.
measure() {
  local name="$1"
  shift
  local arm dir
  for arm in "${ARMS[@]}"; do
    dir="$(arm_dir "$arm")"
    arm_args "$arm"
    echo "=== $dir: $name"
    if ! workload run "${TARGET_ARGS[@]}" ${ARM_ARGS[@]+"${ARM_ARGS[@]}"} --seed "$SEED" --output "$OUT/$dir/$name" "$@"; then
      echo "!!! $dir: $name exited with an error or an invalid verdict; see $OUT/$dir/$name" >&2
    fi
  done
}

run_matrix() {
  local accounts=(--database "$DATABASE" --rows "$ROWS" --tables "$TABLES")
  local closed=(--mode closed --duration "$DURATION" --warmup "$WARMUP" --drain "$DRAIN")

  echo "=== $TARGET: loading the datasets"
  workload init "${TARGET_ARGS[@]}" --seed "$SEED" "${accounts[@]}" || exit 1
  workload init "${TARGET_ARGS[@]}" --seed "$SEED" --database "${DATABASE}_tpcc" --rows 100 \
    --workload tpcc --tpcc-warehouses "$TPCC_WAREHOUSES" --tpcc-scale "$TPCC_SCALE" || exit 1
  workload init "${TARGET_ARGS[@]}" --seed "$SEED" --database "${DATABASE}_tpch" --rows 100 \
    --workload tpch --tpch-scale "$TPCH_SCALE" || exit 1

  if [[ " ${ARMS[*]} " == *" routed "* ]]; then
    check_routing_map
  fi

  # Point reads only: the read path and the cost of one round trip.
  measure point-reads "${accounts[@]}" "${closed[@]}" --workers "$WORKERS" --read-percent 100 --write-percent 0
  # 60/40 reads and conflict-free read-modify-write transactions at read committed.
  measure accounts-mixed "${accounts[@]}" "${closed[@]}" --workers "$WORKERS" --read-percent 60 --write-percent 40
  # Contended two-row transfers at serializable: conflict handling and retries.
  measure bank-serializable "${accounts[@]}" "${closed[@]}" --workers "$WORKERS" --workload bank \
    --read-percent 0 --write-percent 100 --isolation serializable
  # Transfers that always span two tables: transactions across partitions or ranges. Transfers run at
  # serializable: under PostgreSQL-style read committed their read-then-write is a lost update.
  measure fanout "${accounts[@]}" "${closed[@]}" --workers "$WORKERS" --workload fanout \
    --read-percent 0 --write-percent 100 --isolation serializable
  # The TPC-C mix at serializable, with its consistency conditions checked after the run.
  measure tpcc --database "${DATABASE}_tpcc" --rows 100 "${closed[@]}" --workers "$TPCC_WORKERS" --workload tpcc \
    --tpcc-warehouses "$TPCC_WAREHOUSES" --tpcc-scale "$TPCC_SCALE" --read-percent 0 --write-percent 100 \
    --isolation serializable
  # The 22 TPC-H queries, each answer checked against the reference taken before the window.
  measure tpch --database "${DATABASE}_tpch" --rows 100 --mode closed --duration "$TPCH_DURATION" --warmup "$WARMUP" \
    --drain "$DRAIN" --workers "$TPCH_WORKERS" --workload tpch \
    --tpch-scale "$TPCH_SCALE" --read-percent 100 --write-percent 0

  # Throughput as concurrency grows, to find where each cluster stops scaling.
  if [ -n "$SWEEP" ]; then
    measure accounts-sweep "${accounts[@]}" "${closed[@]}" --concurrency-sweep "$SWEEP" \
      --read-percent 60 --write-percent 40
  fi
}

# Compares every run that exists under both <baseline> and <candidate>, writing each comparison under
# <into>. Extra arguments go to every compare call.
compare_pair() {
  local baseline_root="$1" candidate_root="$2" into="$3"
  shift 3
  [ -d "$baseline_root" ] && [ -d "$candidate_root" ] || return 0

  local baseline name candidate point p
  for baseline in "$baseline_root"/*/; do
    name="$(basename "$baseline")"
    candidate="$candidate_root/$name"
    [ -d "$candidate" ] || continue

    if [ -f "$baseline/manifest.json" ]; then
      ANY=1
      echo "=== compare $(basename "$baseline_root") -> $(basename "$candidate_root"): $name"
      workload compare --baseline "$baseline" --candidate "$candidate" --output "$into/$name" "$@"
    else
      # A sweep holds one run per worker count.
      for point in "$baseline"/workers-*/; do
        p="$(basename "$point")"
        [ -f "$candidate/$p/manifest.json" ] || continue
        ANY=1
        echo "=== compare $(basename "$baseline_root") -> $(basename "$candidate_root"): $name/$p"
        workload compare --baseline "$point" --candidate "$candidate/$p" --output "$into/$name-$p" "$@"
      done
    fi
  done
}

# CockroachDB is the baseline of both CamusDB arms. Those runs differ by design in backend, client
# package and wire protocol, so the three fields are waived; every other blocking field (data, mix,
# isolation, locking, scale) must match. The third comparison, unrouted against routed CamusDB, shows
# what routing alone changes, and waives nothing.
compare_runs() {
  ANY=0
  local waive=(--allow "backend,client-package,protocol")
  compare_pair "$OUT/cockroach" "$OUT/camus" "$OUT/compare/camus" "${waive[@]}"
  compare_pair "$OUT/cockroach" "$OUT/camus-unrouted" "$OUT/compare/camus-unrouted" "${waive[@]}"
  compare_pair "$OUT/camus-unrouted" "$OUT/camus" "$OUT/compare/routing"
  [ "$ANY" = 1 ] || echo "no pair of runs to compare under $OUT" >&2
}

[ $# -ge 2 ] || usage
COMMAND="$1"

case "$COMMAND" in
  run)
    [ $# -eq 3 ] || usage
    TARGET="$2"
    OUT="$3"
    case "$TARGET" in
      camus)
        TARGET_ARGS=(--endpoint "$CAMUS_ENDPOINT")
        read -ra ARMS <<< "$CAMUS_ARMS"
        for arm in "${ARMS[@]}"; do
          case "$arm" in
            routed | unrouted) ;;
            *) echo "CAMUS_ARMS takes routed and unrouted, not $arm" >&2; exit 2 ;;
          esac
        done
        [ ${#ARMS[@]} -gt 0 ] || { echo "CAMUS_ARMS names no arm" >&2; exit 2; }
        ;;
      cockroach)
        TARGET_ARGS=(--backend postgres --endpoint "$COCKROACH_ENDPOINT")
        ARMS=(cockroach)
        ;;
      *) usage ;;
    esac
    for arm in "${ARMS[@]}"; do
      if [ -e "$OUT/$(arm_dir "$arm")" ]; then
        echo "$OUT/$(arm_dir "$arm") already exists; pick a new output directory" >&2
        exit 2
      fi
    done
    for arm in "${ARMS[@]}"; do
      mkdir -p "$OUT/$(arm_dir "$arm")"
    done
    build_workload
    run_matrix
    ;;
  compare)
    OUT="$2"
    build_workload
    compare_runs
    ;;
  *) usage ;;
esac
