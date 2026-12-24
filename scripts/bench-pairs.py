#!/usr/bin/env python3
"""Repeated CamusDB and CockroachDB runs in alternating order, each on a fresh cluster.

  scripts/bench-pairs.py run    <output-dir> [--arms cockroach,routed,unrouted] [--workers 8,256] [--reps 5] ...
  scripts/bench-pairs.py report <output-dir>
  scripts/bench-pairs.py stages <run-directory> [--from S --to S]

One repetition at one worker count is a block: every arm once, back to back. The order of the arms
rotates from block to block, so a slow drift of the machine does not always hit the same arm. Each run
starts its cluster on empty volumes, loads the data through scripts/bench-vs-cockroach.sh, measures, and
removes the cluster. Ratios are computed inside a block and then summarized over the blocks.

An arm is a client of one database: cockroach, routed, unrouted or auto. Two suffixes change a CamusDB arm:
  routed+pipeline            adds a client option: pipeline or begin (--begin-with-first-statement)
  routed@docker/other.yml    mounts another server configuration file
  cockroach@docker/cockroach.tls.yml    adds a compose file: this one encrypts the traffic between the nodes
  routed@old-image.yml       adds a compose file to CamusDB, recognized by its services: key, for example to run
                             the images of an older build as the control

While a run is measured, the script samples each node's CPU time and the host's disk once a second, and each
CamusDB node's SHOW ENGINE STATS every --stats-interval seconds. It needs Python 3 and nothing else. The CPU
and disk samples need a Linux host; elsewhere those columns stay empty.

With docker/config.cluster.bench-profile.yml mounted, it also saves each node's Prometheus page at the same
interval. The stages command splits a run's commit time from those pages, for the measured window or for a
part of it given in seconds from the window's start, so that a slow interval can be set beside a normal one.

See docs/benchmarking-against-cockroachdb.md.
"""

import argparse
import csv
import gzip
import json
import os
import pathlib
import re
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

ROOT = pathlib.Path(__file__).resolve().parent.parent
RUNNER = ROOT / "scripts" / "bench-vs-cockroach.sh"
COMPOSE = {
    "camus": ["-f", str(ROOT / "docker/local.yml"), "-f", str(ROOT / "docker/local.bench.yml")],
    "cockroach": ["-f", str(ROOT / "docker/cockroach.yml")],
}
# The user that docker/cockroach.tls.yml creates. Its SQL port takes plaintext, but not from root.
COCKROACH_TLS = ROOT / "docker/cockroach.tls.yml"
COCKROACH_TLS_LOGIN = "Username=bench;Password=bench;SSL Mode=Disable"
NODES = {"camus": ["camus1", "camus2", "camus3"], "cockroach": ["crdb1", "crdb2", "crdb3"]}
HTTP = {"camus1": "http://localhost:5095", "camus2": "http://localhost:5096", "camus3": "http://localhost:5097"}
CLIENT_OPTIONS = {"pipeline": "--pipeline", "begin": "--begin-with-first-statement"}
ARM_DIRECTORY = {"cockroach": "cockroach", "routed": "camus", "unrouted": "camus-unrouted", "auto": "camus-auto"}


# ── Arms and clusters ────────────────────────────────────────────────────────

def parse_arm(text):
    """Splits 'routed+pipeline@file' into its base arm, client options and server configuration."""
    rest, _, config = text.partition("@")
    base, *options = rest.split("+")
    if base not in ARM_DIRECTORY:
        sys.exit(f"unknown arm '{base}': use {', '.join(ARM_DIRECTORY)}")
    unknown = [o for o in options if o not in CLIENT_OPTIONS]
    if unknown or (base == "cockroach" and options):
        sys.exit(f"arm '{text}' takes no {unknown or 'client option'}")
    if config and not pathlib.Path(config).is_file():
        sys.exit(f"arm '{text}': no configuration file at {config}")
    return base, [CLIENT_OPTIONS[o] for o in options], config


def is_compose_file(path):
    """Whether an arm's file adds compose settings, such as another image, instead of a server configuration."""
    return any(line.startswith("services:") for line in pathlib.Path(path).read_text().splitlines())


def compose(target, *args, env=None, quiet=True, override=None):
    command = ["docker", "compose", *COMPOSE[target], *(["-f", str(override)] if override else []), *args]
    return subprocess.run(command, env=env, check=False, capture_output=quiet, text=True)


def remove_clusters(env):
    # Both, because a cluster left running takes CPU from the one under test.
    for target in COMPOSE:
        # With the override too, so the certificates of an encrypted cluster go with it.
        result = compose(target, "down", "-v", "--timeout", "10", env=env,
                         override=COCKROACH_TLS if target == "cockroach" else None)
        if result.returncode != 0:
            sys.exit(f"could not remove the {target} cluster: {result.stderr}")


def camus_query(node, sql, database="bench", timeout=10):
    body = json.dumps({"databaseName": database, "sql": sql}).encode()
    request = urllib.request.Request(f"{HTTP[node]}/execute-sql-query", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        answer = json.load(response)
    names = [column["name"] for column in answer["columns"]]
    return [dict(zip(names, row)) for row in answer["rows"]]


def cockroach_sql(node, *args):
    # An encrypted cluster names its certificates in the node's environment.
    script = './cockroach sql $([ -n "$COCKROACH_CERTS_DIR" ] || echo --insecure) "$@"'
    return subprocess.run(["docker", "exec", node, "bash", "-c", script, "sql", *args], capture_output=True, text=True)


def cockroach_query(sql):
    result = cockroach_sql("crdb1", "--format=csv", "-e", sql)
    return list(csv.DictReader(result.stdout.splitlines())) if result.returncode == 0 else {"error": result.stderr}


def is_ready(target, node):
    if target == "cockroach":
        result = cockroach_sql(node, "-e", "SHOW CLUSTER SETTING sql.txn.read_committed_isolation.enabled")
        # The init container sets this last, so a node that reports it is part of a finished cluster.
        return result.returncode == 0 and ("true" in result.stdout or "\nt" in result.stdout)
    try:
        with urllib.request.urlopen(f"{HTTP[node]}/v1/cluster/health", timeout=2) as response:
            return json.load(response).get("ready") is True
    except (OSError, ValueError):
        return False


def start_cluster(target, env, timeout=120, override=None):
    result = compose(target, "up", "-d", env=env, override=override)
    if result.returncode != 0:
        sys.exit(f"could not start the {target} cluster: {result.stderr}")
    deadline = time.time() + timeout
    waiting = list(NODES[target])
    while waiting:
        waiting = [node for node in waiting if not is_ready(target, node)]
        if waiting and time.time() > deadline:
            sys.exit(f"{target}: {', '.join(waiting)} not ready after {timeout} s")
        if waiting:
            time.sleep(0.5)


def table_names(count):
    """The names the workload gives its accounts tables."""
    return ["workload_accounts"] if count == 1 else [f"workload_accounts_{i:02}" for i in range(count)]


def placement(target, tables):
    """Where each table's ranges are led from, as the database reports it."""
    try:
        if target == "camus":
            return {name: camus_query("camus1", f"SHOW RANGES FROM TABLE {name}") for name in tables}
        return {name: cockroach_query("SELECT range_id, lease_holder, replicas FROM "
                                      f"[SHOW RANGES FROM TABLE bench.{name} WITH DETAILS]") for name in tables}
    except (OSError, ValueError, KeyError) as error:
        return {"error": str(error)}


RAFT = {"172.31.0.2:7070": "camus1", "172.31.0.3:7072": "camus2", "172.31.0.4:7074": "camus3"}


def transfer_leadership(partition, leader, target):
    """Asks a partition's leader for a graceful handover. Both nodes are given by their Raft address."""
    body = json.dumps({"partitionId": partition, "targetEndpoint": target}).encode()
    # Without authentication the server takes cluster administration from its own machine only, so the request is
    # made inside the leader's container.
    head = ("POST /v1/cluster/transfer-leadership HTTP/1.1\r\nHost: localhost:5095\r\nConnection: close\r\n"
            f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n")
    sent = subprocess.run(["docker", "exec", "-i", RAFT[leader], "bash", "-c",
                           "exec 3<>/dev/tcp/127.0.0.1/5095; cat >&3; cat <&3"],
                          input=head.encode() + body, capture_output=True, timeout=20)
    text = sent.stdout.decode()
    answer = json.loads(text[text.index("{"):text.rindex("}") + 1])
    return {"partition": partition, "from": RAFT[leader], "to": RAFT[target], "status": answer.get("status"),
            "reason": answer.get("reason")}


def limits(target):
    """The resource limits and image Docker applied, read back from the running containers."""
    result = subprocess.run(["docker", "inspect", *NODES[target]], capture_output=True, text=True)
    return [{"node": c["Name"].lstrip("/"), "image": c["Config"]["Image"], "image_id": c["Image"],
             "nano_cpus": c["HostConfig"]["NanoCpus"], "cpuset": c["HostConfig"]["CpusetCpus"],
             "memory": c["HostConfig"]["Memory"]} for c in json.loads(result.stdout or "[]")]


# ── Sampling ─────────────────────────────────────────────────────────────────

class Sampler(threading.Thread):
    """Records node CPU, host disk and engine meters for the life of one cluster.

    The samples cover the load and the warm-up too. The report cuts out the measured window by the
    timestamps the workload wrote, so the sampler needs no signal from the run it watches.
    """

    def __init__(self, target, directory, stats_interval):
        super().__init__(daemon=True)
        self.target, self.directory, self.stats_interval = target, directory, stats_interval
        self.stopping = threading.Event()
        self.cgroups = {}
        for node in NODES[target]:
            found = subprocess.run(["docker", "inspect", "-f", "{{.Id}}", node], capture_output=True, text=True)
            path = pathlib.Path(f"/sys/fs/cgroup/system.slice/docker-{found.stdout.strip()}.scope")
            if path.is_dir():
                self.cgroups[node] = path
        self.device = self.data_device()

    @staticmethod
    def data_device():
        """The whole-disk name behind Docker's data directory, as /proc/diskstats spells it."""
        try:
            root = subprocess.run(["docker", "info", "-f", "{{.DockerRootDir}}"], capture_output=True, text=True).stdout.strip()
            source = subprocess.run(["df", "--output=source", root], capture_output=True, text=True).stdout.split()[-1]
            parent = subprocess.run(["lsblk", "-no", "pkname", source], capture_output=True, text=True).stdout.split()
            return parent[0] if parent else source.removeprefix("/dev/")
        except (OSError, IndexError):
            return None

    def run(self):
        with open(self.directory / "resources.csv", "w", newline="") as resources, \
             open(self.directory / "engine-stats.jsonl", "w") as stats, ThreadPoolExecutor(3) as pool:
            writer = csv.writer(resources)
            writer.writerow(["unix", "source", "cpu_usec", "throttled_usec", "memory_bytes",
                             "writes", "write_ms", "flushes", "flush_ms", "busy_ms", "written_sectors"])
            next_stats = 0.0
            while not self.stopping.is_set():
                started = time.time()
                self.sample_resources(writer)
                resources.flush()
                if self.target == "camus" and self.stats_interval > 0 and started >= next_stats:
                    next_stats = started + self.stats_interval
                    for line in pool.map(self.engine_stats, NODES["camus"]):
                        if line:
                            stats.write(line + "\n")
                    list(pool.map(self.save_metrics, NODES["camus"]))
                self.stopping.wait(max(0.05, 1 - (time.time() - started)))

    def sample_resources(self, writer):
        for node, path in self.cgroups.items():
            try:
                cpu = dict(line.split() for line in (path / "cpu.stat").read_text().splitlines())
                memory = (path / "memory.current").read_text().strip()
            except OSError:
                continue
            writer.writerow([f"{time.time():.3f}", node, cpu["usage_usec"], cpu.get("throttled_usec", ""), memory] + [""] * 6)
        try:
            for line in pathlib.Path("/proc/diskstats").read_text().splitlines():
                f = line.split()
                if f[2] == self.device and len(f) >= 20:
                    writer.writerow([f"{time.time():.3f}", "disk", "", "", "", f[7], f[10], f[18], f[19], f[12], f[9]])
        except OSError:
            pass

    def save_metrics(self, node):
        """Keeps the node's Prometheus page, when its configuration serves one."""
        try:
            with urllib.request.urlopen(HTTP[node] + "/metrics", timeout=4) as response:
                page = response.read()
        except OSError:
            return
        folder = self.directory / "metrics"
        folder.mkdir(exist_ok=True)
        (folder / f"{node}-{time.time():.3f}.prom.gz").write_bytes(gzip.compress(page, 3))

    @staticmethod
    def engine_stats(node):
        try:
            rows = camus_query(node, "SHOW ENGINE STATS", timeout=4)
        except (OSError, ValueError, KeyError):
            return None
        meters = {f"{r['metric']}{{{r['tags'] or ''}}}": [r["count"], r["total"], r["last"]] for r in rows}
        return json.dumps({"unix": round(time.time(), 3), "node": node, "meters": meters})


class LeaderMover(threading.Thread):
    """Changes who leads the tables while the load runs, and keeps each move in leader-moves.jsonl.

    With an interval it hands the first table's partition to the next node every few seconds. With pins it keeps each
    table's partition on the node named for it: it looks every two seconds and moves only a leader that is elsewhere.
    A pinned run is valid when its last move is older than the measured window.
    """

    def __init__(self, directory, tables, interval=0, pins=()):
        super().__init__(daemon=True)
        self.directory, self.tables, self.pins = directory, tables, pins
        self.interval = interval or 2
        self.stopping = threading.Event()

    def run(self):
        with open(self.directory / "leader-moves.jsonl", "w") as moves:
            while not self.stopping.wait(self.interval):
                started = time.time()
                try:
                    records = self.pin() if self.pins else [self.move()]
                except (OSError, ValueError, KeyError, IndexError, subprocess.TimeoutExpired) as error:
                    # The table does not exist yet while the workload sets it up.
                    records = [{"error": str(error)}]
                for record in records:
                    moves.write(json.dumps({"unix": round(started, 3)} | record
                                           | {"took_ms": round((time.time() - started) * 1000)}) + "\n")
                moves.flush()

    def move(self):
        found = camus_query("camus1", f"SHOW RANGES FROM TABLE {self.tables[0]}")[0]
        endpoints = list(RAFT)
        target = endpoints[(endpoints.index(found["leader"]) + 1) % len(endpoints)]
        return transfer_leadership(found["partition_id"], found["leader"], target)

    def pin(self):
        records = []
        for table, node in zip(self.tables, self.pins):
            found = camus_query("camus1", f"SHOW RANGES FROM TABLE {table}")[0]
            if RAFT[found["leader"]] != node:
                target = next(address for address, name in RAFT.items() if name == node)
                records.append({"table": table} | transfer_leadership(found["partition_id"], found["leader"], target))
        return records


class LeaderKiller(threading.Thread):
    """Kills the node that leads the table once, without a shutdown, and starts it again later.

    The delay counts from the start of the load generator, so it includes the warm-up. The node's CPU counter
    restarts with it, so the CPU figures of such a run are not comparable.
    """

    def __init__(self, directory, table, delay, downtime):
        super().__init__(daemon=True)
        self.directory, self.table, self.delay, self.downtime = directory, table, delay, downtime
        self.stopping = threading.Event()

    def run(self):
        if self.stopping.wait(self.delay):
            return
        with open(self.directory / "leader-kill.jsonl", "w") as events:
            def note(**event):
                events.write(json.dumps({"unix": round(time.time(), 3)} | event) + "\n")
                events.flush()

            try:
                node = RAFT[camus_query("camus1", f"SHOW RANGES FROM TABLE {self.table}")[0]["leader"]]
            except (OSError, ValueError, KeyError, IndexError) as error:
                note(event="no leader found", error=str(error))
                return
            note(event="kill", node=node)
            killed = subprocess.run(["docker", "kill", "--signal", "KILL", node], capture_output=True, text=True)
            note(event="killed", node=node, error=killed.stderr.strip() or None)
            # A run that ends first still gets its node back, so the logs can be read from it.
            self.stopping.wait(self.downtime)
            started = subprocess.run(["docker", "start", node], capture_output=True, text=True)
            note(event="started", node=node, error=started.stderr.strip() or None)


def probe_flush_ms(directory, seconds=2.0):
    """Mean time of a 4 KiB append with fdatasync, written beside the results."""
    path = directory / "flush-probe.tmp"
    handle = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC)
    count, started = 0, time.perf_counter()
    try:
        while (elapsed := time.perf_counter() - started) < seconds:
            os.write(handle, b"x" * 4096)
            os.fdatasync(handle)
            count += 1
    finally:
        os.close(handle)
        path.unlink()
    return elapsed * 1000 / count


def wait_for_disk(directory, limit, timeout=600):
    """Waits until the disk flushes fast enough, and returns every probe that was made.

    A consumer SSD answers a flush several times slower for a while after a long write, and a run that starts in
    that state measures the disk. After the timeout the run goes on, and its probes say so.
    """
    probes, deadline = [], time.time() + timeout
    while True:
        probes.append(round(probe_flush_ms(directory), 3))
        if not limit or probes[-1] <= limit or time.time() > deadline:
            return probes
        time.sleep(15)


# ── Runs ─────────────────────────────────────────────────────────────────────

def order_of(arms, block):
    """Rotates the arms by one position per block and reverses every second round of the rotation."""
    turn = block % len(arms)
    order = arms[turn:] + arms[:turn]
    return order[::-1] if (block // len(arms)) % 2 else order


def run_one(arm, workers, rep, position, options, directory):
    base, client_options, config = parse_arm(arm)
    target = "cockroach" if base == "cockroach" else "camus"
    tables = table_names(options.tables)
    env = dict(os.environ, LOADGEN="network", SHAPES=options.shape, WORKERS=str(workers), ROWS=str(options.rows),
               TABLES=str(options.tables), BANK_READ_PERCENT=str(options.read_percent), DURATION=options.duration,
               WARMUP=options.warmup, DRAIN=options.drain, SWEEP="", CAMUS_ARMS=base, NODE_CPUS=options.node_cpus,
               NODE_CPUSET=options.node_cpuset, NODE_MEMORY=options.node_memory, LOADGEN_CPUSET=options.client_cpuset,
               CAMUS_PARTITIONS=str(options.partitions), RUN_ARGS=" ".join(client_options))
    # The two TPC shapes have a worker count and a window of their own in the runner. Their sizes come from TPCC_* and
    # TPCH_* variables. The accounts data is loaded for them too, because the check of the routing map needs it.
    if options.shape == "tpcc":
        env["TPCC_WORKERS"] = str(workers)
    if options.shape == "tpch":
        env |= {"TPCH_WORKERS": str(workers), "TPCH_DURATION": options.duration}
    # CamusDB multiplexes its workers over a few connections. Npgsql gives each worker its own.
    env["CONNECTIONS"] = str(max(8, workers // 4))
    override = pathlib.Path(config).resolve() if config and (target == "cockroach" or is_compose_file(config)) else None
    if override and target == "cockroach":
        env["COCKROACH_CONNECTION_OPTIONS"] = COCKROACH_TLS_LOGIN
    elif config and not override:
        env["CAMUS_BENCH_CONFIG"] = str(pathlib.Path(config).resolve())

    directory.mkdir(parents=True)
    remove_clusters(env)
    probes = wait_for_disk(directory, options.max_flush_ms)
    failure = None
    try:
        start_cluster(target, env, override=override)
    except SystemExit as stopped:
        failure = str(stopped)
    (directory / "run.json").write_text(json.dumps({
        "arm": arm, "target": target, "workers": workers, "rep": rep, "position": position, "shape": options.shape,
        "started": datetime.now().astimezone().isoformat(), "limits": limits(target),
        "client_cpuset": options.client_cpuset, "partitions": options.partitions, "flush_probe_ms": probes}, indent=1))
    if failure:
        # An arm whose configuration the server refuses stays in the report as a run without a result.
        (directory / "driver.log").write_text(failure + "\n")
        save_logs(target, directory)
        remove_clusters(env)
        return

    sampler = Sampler(target, directory, options.stats_interval)
    sampler.start()
    disturbers = []
    if target == "camus" and options.move_leader_every:
        disturbers.append(LeaderMover(directory, tables, interval=options.move_leader_every))
    if target == "camus" and options.pin_leaders:
        disturbers.append(LeaderMover(directory, tables, pins=options.pin_leaders.split(",")))
    if target == "camus" and options.kill_leader_at:
        disturbers.append(LeaderKiller(directory, tables[0], options.kill_leader_at, options.kill_downtime))
    for disturber in disturbers:
        disturber.start()
    with open(directory / "driver.log", "w") as log:
        subprocess.run(["bash", str(RUNNER), "run", target, str(directory / "bundle")], env=env, stdout=log, stderr=log)
    for disturber in disturbers:
        disturber.stopping.set()
        disturber.join()
    sampler.stopping.set()
    sampler.join()
    (directory / "placement-after.json").write_text(json.dumps(placement(target, tables), indent=1))
    save_logs(target, directory)
    remove_clusters(env)


def save_logs(target, directory):
    """Keeps each node's whole log and, for CamusDB, the logs of its RocksDB engines, which name every write stall."""
    for node in NODES[target]:
        output = subprocess.run(["docker", "logs", node], stdout=subprocess.PIPE, stderr=subprocess.STDOUT).stdout
        (directory / f"{node}.log.gz").write_bytes(gzip.compress(output, 3))
        if target != "camus":
            continue
        found = subprocess.run(["docker", "exec", node, "find", "/data", "-name", "LOG*", "-type", "f"], capture_output=True, text=True)
        for path in found.stdout.split():
            content = subprocess.run(["docker", "exec", node, "cat", path], stdout=subprocess.PIPE).stdout
            (directory / f"{node}{path.replace('/', '_')}.gz").write_bytes(gzip.compress(content, 3))


def command_run(options):
    arms = options.arms.split(",")
    for arm in arms:
        parse_arm(arm)
    pins = options.pin_leaders.split(",") if options.pin_leaders else []
    if pins and (len(pins) != options.tables or not set(pins) <= set(NODES["camus"])):
        sys.exit(f"--pin-leaders names one of {', '.join(NODES['camus'])} for each of the {options.tables} tables")
    out = pathlib.Path(options.output).resolve()
    out.mkdir(parents=True, exist_ok=True)
    (out / "campaign.json").write_text(json.dumps(vars(options) | {"argv": sys.argv}, indent=1, default=str))

    env = dict(os.environ, NODE_CPUS=options.node_cpus)
    if not options.skip_build:
        result = compose("camus", "build", env=env, quiet=False)
        if result.returncode != 0:
            sys.exit("building the CamusDB image failed")

    block = options.first_block
    for rep in range(1, options.reps + 1):
        for workers in (int(w) for w in options.workers.split(",")):
            for position, arm in enumerate(order_of(arms, block)):
                name = f"w{workers}-r{rep}-{arm.replace('/', '_')}"
                directory = out / name
                if directory.exists():
                    print(f"{name}: exists, skipped", flush=True)
                    continue
                run_one(arm, workers, rep, position, options, directory)
                record = read_run(directory)
                print(f"{datetime.now():%H:%M:%S} {name}: " + (
                    f"{record['ops']:.0f} ops/s, commit p50/p99 {record['commit_p50']:.2f}/{record['commit_p99']:.1f} ms, "
                    f"{record['verdict']}" if record.get("ops") else record["verdict"]), flush=True)
            block += 1
    command_report(options)


# ── Report ───────────────────────────────────────────────────────────────────

def window_of(bundle):
    meta = json.loads((bundle / "run-meta.json").read_text())
    text = meta["measureStartUtc"]
    # The workload writes seven fractional digits; Python reads at most six.
    head, _, fraction = text.rstrip("Z").partition(".")
    start = datetime.fromisoformat(f"{head}.{fraction[:6] or '0'}+00:00").timestamp()
    return start, start + float(meta["measureSeconds"])


def delta(samples, start, end, column):
    """The increase of a cumulative counter over the window, from the samples nearest its two ends."""
    points = [(t, v) for t, v in ((s[0], s[1].get(column)) for s in samples) if v not in ("", None)]
    if len(points) < 2:
        return None
    first = min(points, key=lambda p: abs(p[0] - start))
    last = min(points, key=lambda p: abs(p[0] - end))
    if last[0] <= first[0]:
        return None
    return (float(last[1]) - float(first[1])) * (end - start) / (last[0] - first[0])


def read_resources(directory, start, end):
    path = directory / "resources.csv"
    if not path.exists():
        return {}
    by_source = {}
    with open(path) as handle:
        for row in csv.DictReader(handle):
            by_source.setdefault(row["source"], []).append((float(row["unix"]), row))
    cpu = {n: delta(s, start, end, "cpu_usec") for n, s in by_source.items() if n != "disk"}
    disk = by_source.get("disk", [])
    flushes, flush_ms = delta(disk, start, end, "flushes"), delta(disk, start, end, "flush_ms")
    busy = delta(disk, start, end, "busy_ms")
    sectors = delta(disk, start, end, "written_sectors")
    return {
        "cpu_usec": sum(v for v in cpu.values() if v) or None,
        "cpu_cores": {n: round(v / 1e6 / (end - start), 2) for n, v in cpu.items() if v},
        "throttled_usec": sum(delta(s, start, end, "throttled_usec") or 0 for n, s in by_source.items() if n != "disk"),
        "flush_mean_ms": flush_ms / flushes if flushes else None,
        "disk_busy": busy / 1000 / (end - start) if busy is not None else None,
        "disk_writes": delta(disk, start, end, "writes"), "disk_flushes": flushes,
        # The kernel counts sectors of 512 bytes on every device.
        "disk_kb": sectors / 2 if sectors is not None else None,
    }


def read_meters(directory, start, end):
    """Per node, the increase of every engine meter over the window: {node: {meter: (count, total)}}."""
    path = directory / "engine-stats.jsonl"
    if not path.exists():
        return {}
    series = {}
    for line in path.read_text().splitlines():
        sample = json.loads(line)
        series.setdefault(sample["node"], []).append((sample["unix"], sample["meters"]))
    result = {}
    for node, samples in series.items():
        first = min(samples, key=lambda s: abs(s[0] - start))[1]
        last = min(samples, key=lambda s: abs(s[0] - end))[1]
        result[node] = {}
        for name, (count, total, _) in last.items():
            before = first.get(name, [0, 0, 0])
            if count is not None and total is not None:
                result[node][name] = (count - (before[0] or 0), total - (before[1] or 0))
    return result


def local_registrations(meters):
    """The leader hit rate: the share of transaction operations that ran on the node that registers them.

    A forwarded registration counts twice: as forwarded on the node that sent it and as local on the leader
    that received it. So local is every registration, and forwarded is the part that came from another node.
    """
    local = remote = 0
    for node in meters.values():
        for name, (count, _) in node.items():
            if name.startswith("kahuna.durable_tx.session_registration_forwards{"):
                if "route=local" in name:
                    local += count
                else:
                    remote += count
    return (local - remote) / local if local else None


def read_run(directory):
    run = json.loads((directory / "run.json").read_text())
    base = parse_arm(run["arm"].partition("@")[0])[0]
    bundle = directory / "bundle" / ARM_DIRECTORY[base] / run["shape"]
    record = {"directory": directory.name, "arm": run["arm"], "workers": run["workers"], "rep": run["rep"],
              "position": run["position"]}
    if not (bundle / "summary.json").exists():
        return record | {"verdict": "NO RESULT, see driver.log"}
    summary = json.loads((bundle / "summary.json").read_text())
    check = bundle / "reconciliation.json"
    passed = json.loads(check.read_text()).get("Passed") if check.exists() else None
    problems = []
    if not summary["Valid"]:
        problems.append("INVALID")
    if passed is not True:
        problems.append("correctness " + ("FAIL" if passed is False else "not checked"))
    if summary["Indeterminate"]:
        problems.append(f"{summary['Indeterminate']} indeterminate")
    if summary["Failed"]:
        problems.append(f"{summary['Failed']} failed")
    start, end = window_of(bundle)
    resources = read_resources(directory, start, end)
    # The disk serves all three nodes, so these are the cost of a transfer on the whole cluster.
    transfers = summary["WriteTxnsPerSec"] * (end - start)
    disk = {f"{k}_per_transfer": resources[k] / transfers if resources.get(k) is not None and transfers else None
            for k in ("disk_writes", "disk_flushes", "disk_kb")}
    seconds = [int(r["completed"]) for r in csv.DictReader(open(bundle / "intervals.csv"))]
    client = json.loads((bundle / "client-resources.json").read_text()) if (bundle / "client-resources.json").exists() else {}
    return record | disk | {
        "verdict": ", ".join(problems) or "PASS", "ok": not problems,
        "ops": summary["AchievedOpsPerSec"], "transfers": summary["WriteTxnsPerSec"],
        "worst_second": min(seconds) if seconds else None,
        "retries": summary["RetriesPerWriteTxn"], "exchanges": summary["ExchangesPerWriteTxn"],
        "read_mean": summary["ReadLatency"]["Mean"], "read_p50": summary["ReadLatency"]["P50"],
        "read_p99": summary["ReadLatency"]["P99"], "write_mean": summary["WriteLatency"]["Mean"],
        "write_p50": summary["WriteLatency"]["P50"], "write_p99": summary["WriteLatency"]["P99"],
        "begin_p50": summary["WriteBegin"]["P50"], "reads_in_tx_p50": summary["WriteRead"]["P50"],
        "updates_p50": summary["WriteUpdate"]["P50"], "commit_mean": summary["WriteCommit"]["Mean"],
        "commit_p50": summary["WriteCommit"]["P50"], "commit_p99": summary["WriteCommit"]["P99"],
        "cpu_ms_per_op": resources["cpu_usec"] / 1000 / summary["Completed"]
                         if resources.get("cpu_usec") and summary["Completed"] else None,
        "leader_hits": local_registrations(read_meters(directory, start, end)),
        "client": client, **{k: resources.get(k) for k in ("cpu_cores", "flush_mean_ms", "disk_busy", "throttled_usec")}}


def text(value, digits=2):
    return "" if value is None else f"{value:.{digits}f}"


def median(records, key):
    values = [r[key] for r in records if r.get(key) is not None]
    return statistics.median(values) if values else None


def command_report(options):
    out = pathlib.Path(options.output).resolve()
    records = [read_run(d.parent) for d in sorted(out.glob("*/run.json"))]
    if not records:
        sys.exit(f"no runs under {out}")
    (out / "runs.json").write_text(json.dumps(records, indent=1))
    lines = ["# Paired runs", ""]
    for workers in sorted({r["workers"] for r in records}):
        at = [r for r in records if r["workers"] == workers]
        arms = sorted({r["arm"] for r in at}, key=lambda a: (not a.startswith("cockroach"), a))
        lines += [f"## {workers} workers", "",
                  "Medians over the runs that passed every check.", "",
                  "| Arm | Runs passed | ops/s | Range | Transfers/s | CPU ms/op | Read p50 / p99 | Transfer mean / p50 / p99 "
                  "| Two reads p50 | Two updates p50 | Commit mean / p50 / p99 | Retries/transfer | Leader hits | Disk writes / flushes / KB per transfer |",
                  "|" + "---|" * 14]
        for arm in arms:
            runs = [r for r in at if r["arm"] == arm]
            good = [r for r in runs if r.get("ok")]
            ops = [r["ops"] for r in good]
            hits = median(good, "leader_hits")
            m = {k: median(good, k) for k in ("ops", "transfers", "cpu_ms_per_op", "read_p50", "read_p99", "write_mean", "write_p50",
                 "write_p99", "reads_in_tx_p50", "updates_p50", "commit_mean", "commit_p50", "commit_p99", "retries",
                 "disk_writes_per_transfer", "disk_flushes_per_transfer", "disk_kb_per_transfer")}
            lines.append(f"| {arm} | {len(good)}/{len(runs)} | {text(m['ops'], 0)} | "
                         f"{f'{min(ops):.0f}-{max(ops):.0f}' if ops else ''} | {text(m['transfers'], 0)} | {text(m['cpu_ms_per_op'], 3)} | "
                         f"{text(m['read_p50'])} / {text(m['read_p99'])} | {text(m['write_mean'])} / {text(m['write_p50'])} / {text(m['write_p99'])} | "
                         f"{text(m['reads_in_tx_p50'])} | {text(m['updates_p50'])} | {text(m['commit_mean'])} / {text(m['commit_p50'])} / {text(m['commit_p99'])} | "
                         f"{text(m['retries'], 3)} | {'' if hits is None else f'{hits:.0%}'} | "
                         f"{text(m['disk_writes_per_transfer'])} / {text(m['disk_flushes_per_transfer'])} / {text(m['disk_kb_per_transfer'], 1)} |")
        lines += ["", "Throughput ratios inside a block. A block counts when both of its runs passed.", "",
                  "| Arm | Against | Median | Range | Wins |", "|---|---|---|---|---|"]
        for index, against in enumerate(arms):
            for arm in arms[index + 1:]:
                pairs = []
                for rep in sorted({r["rep"] for r in at}):
                    pair = [next((r for r in at if r["arm"] == a and r["rep"] == rep and r.get("ok")), None) for a in (against, arm)]
                    if all(pair):
                        pairs.append(pair[1]["ops"] / pair[0]["ops"])
                if pairs:
                    lines.append(f"| {arm} | {against} | {statistics.median(pairs):.2f}x | {min(pairs):.2f}-{max(pairs):.2f}x | "
                                 f"{sum(p > 1 for p in pairs)}/{len(pairs)} |")
        lines += ["", "Every run, in the order it was made within its block.", "",
                  "| Run | Place | ops/s | Worst second | Commit p50 / p99 | Disk flush mean ms | Verdict |", "|" + "---|" * 7]
        for r in sorted(at, key=lambda r: (r["rep"], r["position"])):
            lines.append(f"| {r['directory']} | {r['position'] + 1} | {text(r.get('ops'), 0)} | {r.get('worst_second', '')} | "
                         f"{text(r.get('commit_p50'))} / {text(r.get('commit_p99'))} | {text(r.get('flush_mean_ms'))} | {r['verdict']} |")
        lines.append("")
    (out / "report.md").write_text("\n".join(lines))
    print("\n".join(lines))


# ── Stages ───────────────────────────────────────────────────────────────────

SAMPLE = re.compile(r'^([A-Za-z_:][\w:]*)(?:\{(.*)\})? (\S+)')
LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')

# The histograms on a commit's path, in the order a commit meets them.
STAGE_METERS = [
    "kahuna_transactions_commit_call", "kahuna_transactions_commit_stage",
    "kahuna_durable_tx_one_phase", "kahuna_durable_tx_finalize", "kahuna_durable_tx_session_registration",
    "kahuna_kv_write", "kahuna_kv_mutation", "kahuna_kv_intent", "raft_round_stage", "raft_wal", "kommander_wal",
    "dotnet_gc_pause", "dotnet_thread_pool_queue",
]


def read_page(path):
    """One saved Prometheus page as {(metric, labels): value}."""
    page = {}
    for line in gzip.decompress(path.read_bytes()).decode().splitlines():
        found = None if line.startswith("#") else SAMPLE.match(line)
        if found:
            labels = tuple(sorted((k, v) for k, v in LABEL.findall(found[2] or "") if not k.startswith("otel_scope")))
            page[found[1], labels] = float(found[3])
    return page


def quantile(buckets, q):
    """The bucket that holds the q-quantile of a histogram's window, as text.

    Most of these histograms have buckets a few milliseconds wide, and a value interpolated inside one would
    look like a measurement. The mean, from the sum and the count, is exact.
    """
    total = buckets[-1][1]
    lower = 0.0
    for upper, count in buckets:
        if count >= q * total:
            return f"> {lower:g}" if upper == float("inf") else f"{lower:g}-{upper:g}"
        lower = upper
    return ""


def command_stages(options):
    directory = pathlib.Path(options.run).resolve()
    run = json.loads((directory / "run.json").read_text())
    bundle = directory / "bundle" / ARM_DIRECTORY[parse_arm(run["arm"].partition("@")[0])[0]] / run["shape"]
    start, end = window_of(bundle)
    begin, finish = start + options.begin, min(end, start + options.end) if options.end else end
    print(f"{directory.name}: seconds {begin - start:.0f} to {finish - start:.0f} of the measured window\n")
    for node in NODES["camus"]:
        pages = sorted((float(p.name[len(node) + 1:-len(".prom.gz")]), p) for p in (directory / "metrics").glob(f"{node}-*.prom.gz"))
        if len(pages) < 2:
            sys.exit("no saved Prometheus pages: mount docker/config.cluster.bench-profile.yml in the arm")
        first = min(pages, key=lambda p: abs(p[0] - begin))
        last = min(pages, key=lambda p: abs(p[0] - finish))
        before, after = read_page(first[1]), read_page(last[1])
        seconds = last[0] - first[0]
        series, buckets, counters = {}, {}, []
        for (name, labels), value in after.items():
            if not any(name.startswith(prefix) for prefix in options.meters or STAGE_METERS):
                continue
            change = value - before.get((name, labels), 0.0)
            if name.endswith("_bucket"):
                le = dict(labels)["le"]
                rest = tuple(l for l in labels if l[0] != "le")
                buckets.setdefault((name[:-7], rest), []).append((float(le.replace("+Inf", "inf")), change))
            elif name.endswith(("_sum", "_count")):
                base, _, part = name.rpartition("_")
                series.setdefault((base, labels), {})[part] = change
            elif change:
                counters.append((name, labels, change))
        print(f"### {node}, {seconds:.1f} s between pages\n\n| Meter | Per second | Mean | p50 bucket | p99 bucket | Total per second |\n" + "|---" * 6 + "|")
        for (name, labels), parts in sorted(series.items()):
            count, total = parts.get("count", 0), parts.get("sum", 0)
            if count <= 0:
                continue
            histogram = sorted(buckets.get((name, labels), []))
            p50, p99 = (quantile(histogram, q) if histogram else "" for q in (0.5, 0.99))
            tags = ", ".join(f"{k}={v}" for k, v in labels)
            print(f"| {name}{{{tags}}} | {count / seconds:.1f} | {total / count:.3f} | {p50} | {p99} | {total / seconds:.2f} |")
        for name, labels, change in sorted(counters):
            print(f"| {name}{{{', '.join(f'{k}={v}' for k, v in labels)}}} | | | | | {change / seconds:.3f} |")
        print()


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="run the campaign, then report")
    run.add_argument("output")
    run.add_argument("--arms", default="cockroach,routed,unrouted")
    run.add_argument("--workers", default="8,256")
    run.add_argument("--reps", type=int, default=5)
    run.add_argument("--shape", default="bank-serializable", choices=["bank-serializable", "point-reads", "accounts-mixed", "fanout", "tpcc", "tpch"])
    run.add_argument("--rows", type=int, default=2000)
    run.add_argument("--tables", type=int, default=1)
    run.add_argument("--read-percent", type=int, default=50, help="balance reads in the bank shape")
    run.add_argument("--partitions", type=int, default=1, help="CamusDB data partitions")
    run.add_argument("--duration", default="60s")
    run.add_argument("--warmup", default="30s")
    run.add_argument("--drain", default="5s")
    run.add_argument("--node-cpus", default="0", help="CPU limit per node; 0 = no limit beyond the CPU set")
    run.add_argument("--node-cpuset", default="", help="CPUs the three nodes share, e.g. 0-7")
    run.add_argument("--node-memory", default="4g")
    run.add_argument("--client-cpuset", default="", help="CPUs of the load generator, e.g. 8-15")
    run.add_argument("--stats-interval", type=float, default=5, help="seconds between engine meter samples; 0 = none")
    run.add_argument("--move-leader-every", type=float, default=0,
                     help="seconds between graceful moves of the CamusDB table's leader to the next node; 0 = none")
    run.add_argument("--pin-leaders", default="",
                     help="the node that leads each CamusDB table, in table order, such as camus1,camus2; kept there for the run")
    run.add_argument("--kill-leader-at", type=float, default=0,
                     help="kill the CamusDB node that leads the table this many seconds after the load generator starts; 0 = never")
    run.add_argument("--kill-downtime", type=float, default=20, help="seconds until the killed node is started again")
    run.add_argument("--max-flush-ms", type=float, default=0,
                     help="wait before each run until a 4 KiB append with fdatasync takes at most this long; 0 = no wait")
    run.add_argument("--first-block", type=int, default=0, help="where the rotation of the order starts")
    run.add_argument("--skip-build", action="store_true", help="use the CamusDB image that is already built")
    run.set_defaults(action=command_run)
    report = commands.add_parser("report", help="rebuild report.md from the runs in a directory")
    report.add_argument("output")
    report.set_defaults(action=command_report)
    stages = commands.add_parser("stages", help="split one profiled run's commit time by node and stage")
    stages.add_argument("run", help="a run directory of a campaign")
    stages.add_argument("--from", dest="begin", type=float, default=0, help="seconds from the window's start")
    stages.add_argument("--to", dest="end", type=float, default=0, help="seconds from the window's start; 0 = its end")
    stages.add_argument("--meters", nargs="*", help="metric name prefixes to print instead of the commit path's")
    stages.set_defaults(action=command_stages)
    options = parser.parse_args()
    options.action(options)


if __name__ == "__main__":
    main()
