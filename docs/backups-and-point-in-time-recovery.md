# Backups and point-in-time recovery

CamusDB exposes the backup and point-in-time-recovery (PITR) machinery of its embedded Kahuna storage
engine through a small server-admin HTTP API. All CamusDB databases live in **one** shared Kahuna
node. This means that a backup is **node-wide** — it captures all databases at once — and these are
server-level operations that are not scoped to a database.

The Kahuna guide `backups-and-point-in-time-recovery-guide.md` in the Kahuna repository describes the
underlying model, such as base images and WAL replay, and why the design is safe. This document covers
only how to use it from CamusDB.

## Enabling backups

Backups are **off by default**. To turn them on, set a backup directory in the `kahuna:` block of
`config.yml` (or via the equivalent CLI/env override) and restart the server.

```yml
kahuna:
  backup_dir: /opt/camusdb/backups        # required to enable backups; must not be blank
  pitr_window_seconds: 3600               # how far back a restore may target; > 0 and <= 21600 (6h). Default 3600 (1h)
  base_snapshot_interval_seconds: 1800    # base-image cadence; > 0 and <= pitr_window_seconds. Default 1800 (30m)
```

When `backup_dir` is unset, all the endpoints below return **HTTP 503** (`BackupNotConfigured`). The
catalog manifests and the per-backup artifacts are both stored in this directory.

### Backup directory permissions

A backup holds the data of all databases. The backup directory must belong to the server's user, and
other users must not be able to change it. The server examines the directory when it starts.

| Directory at start | Result |
|--------------------|--------|
| Does not exist | The server creates it with mode `0700`. |
| Mode `0700` | The server uses it. |
| The group or other users can read it but cannot write to it (for example `0755`) | The server changes the mode to `0700` and uses it. |
| The group or other users can write to it (for example `0775`) | The server does not start. |
| A symbolic link | The server does not start. |

When the server does not start, it writes one line to standard error and exits with code 1. The line
has the code `CADB070F` (`BackupInsecureRoot`), the directory, its mode, and the command that repairs it.

```text
Startup failed: CADB070F BackupInsecureRoot: 'kahuna.backup_dir' (/opt/camusdb/backups) has mode 0775: its group or other users can write to it, so another user could change or replace a backup. Restrict it to the server's user with "chmod 700 '/opt/camusdb/backups'" and start the server again.
```

For a symbolic link, set `backup_dir` to the directory that the link points to. On Windows the server
refuses a link only. Access there comes from the ACL that the directory inherits.

The server examines the directory again at the start of each backup, restore, and garbage collection.
If the directory became writable by the group or other users, or became a symbolic link, the request
returns `CADB070F` (`BackupInsecureRoot`, HTTP 500). The server then writes and deletes nothing in
the directory.

```json
{ "status": "failed", "code": "CADB070F", "message": "The configured backup or restore directory is unsafe (a symlink, or group/world-writable). Restrict it to the server's user and retry. (operation 27856b1f79e8)" }
```

The response has no server path. The server log has a line with the same operation id, the
directory, and its mode. The automatic garbage collection writes an error to the log at each run
until the directory is repaired. `GET /v1/backups` and `GET /v1/backups/{id}/chain` continue to work.

To repair the directory, run `chmod 700` on it and send the request again. A restart is not
necessary. The server examines the directory at the start of an operation only. A change made during
an operation applies to the subsequent operation.

**Restore is disabled by default.** `POST /v1/restore` returns **HTTP 403** (`RemoteRestoreDisabled`)
until you set `restore_root` to a server-owned directory that all restore targets must live under
(destinations are confined to it). `allow_unconfined_remote_restore: true` lifts the confinement and is
insecure — avoid it in production.

**Retention/GC is automatic.** Old backups are garbage-collected after each backup and on a periodic
tick per `backup_retention_max_chains` / `_max_age_seconds` / `_max_bytes`. GC deletes only complete
chains, and a valid full root is always left for each retained leaf. `POST /v1/backups/gc?dryRun=true`
previews what would be reclaimed; `dryRun=false` starts it on demand.

## Authorization

When authentication is enabled, all backup and restore endpoints require a **superuser** bearer token
(the same bar as user administration). Present it as `Authorization: Bearer <token>`, and use HTTPS —
a token over plaintext is refused when TLS is required. When authentication is disabled, only loopback
callers can use the endpoints. A request from another address returns `CADB0517 InsufficientPrivilege`
(`BackupController.EnsureBackupTransportAllowed`).

## HTTP API

All endpoints are versioned under `/v1`. Requests and responses are JSON with camelCase fields.

| Method | Path | Body | Description |
|--------|------|------|-------------|
| `POST` | `/v1/backups/full` | — | Take a full backup now. |
| `POST` | `/v1/backups/incremental` | `{ "parentBackupId": "<guid>" }` | Take an incremental backup on top of a parent. |
| `POST` | `/v1/backups/coordinated` | — | Take a cluster-wide coordinated full backup (production recommendation for clusters). |
| `GET`  | `/v1/backups` | — | List all backups in the catalog. |
| `GET`  | `/v1/backups/{id}/chain` | — | Resolve and validate the chain ending at `{id}` (root-first); the head carries `minRecoverablePhysicalMs`/`maxRecoverablePhysicalMs`. |
| `POST` | `/v1/backups/gc?dryRun=<bool>` | — | Preview (`dryRun=true`) or run backup retention + orphan sweep. |
| `POST` | `/v1/restore` | `{ "leafBackupId": "<guid>", "targetDir": "/abs/data-root", "targetTimeMs": 0 }` | Offline restore into a fresh CamusDB **data root**. |

The `backup` commands of [`camus-cli`](https://github.com/camusdb/camussqlsh) cover all of these
operations. `backup restore` needs `camus-cli` 0.20.4 or later.

`targetTimeMs` is Unix epoch **milliseconds**; `0` means "latest recoverable point in the chain". A
non-zero value must fall within the selected chain's **exact recoverable coverage**
(`minRecoverablePhysicalMs`..`maxRecoverablePhysicalMs`, reported by the chain/restore responses) —
otherwise it is rejected with `RestorePointOutOfWindow` (HTTP 422). Recoverability depends on the
chain alone. Elapsed wall-clock time does not change it. This means that an archived backup remains
restorable.

Backups verify each artifact (size + SHA-256) before publish and before restore and fail closed on a
missing/corrupt/extra file. An incremental that can no longer be based on its parent is
taken as a full backup. The response then carries `requestedKind`/`actualKind`/`substitutionReason`,
which makes the substitution visible.

Error codes surface as JSON `{ "status": "failed", "code": "...", "message": "..." }` with a matching
HTTP status: `BackupNotConfigured` → 503, `RemoteRestoreDisabled` → 403, `BackupChainInvalid` → 422,
`BackupCorruptArtifact` → 422, `RestoreTargetConflict` → 409, `RestorePointOutOfWindow` → 422,
`BackupNeedsFullBackup` → 409, `BackupExactCheckpointUnavailable` → 409, `InsufficientPrivilege` → 403,
`BackupTopologyChanged` → 503, `BackupNotCoordinator` → 421, `BackupInsecureRoot` → 500.

### Cluster, consistency, and authenticity

- **Consistency.** A coordinated backup (`/v1/backups/coordinated`) is a single consistent HLC cut across
  all partitions. A cross-partition transaction cannot be torn, because both capture and restore cut on
  the shared commit HLC in place of per-shard WAL time. Issue coordinated backups on the
  **coordinator** node — a non-coordinator returns `BackupNotCoordinator` (421). If the topology
  changes mid-backup, the backup aborts with `BackupTopologyChanged` (503) and publishes no artifacts.
  Retry it once the topology is stable.
- **Cluster identity.** Set `kahuna.backup_cluster_id` identically on all nodes. Manifests carry it (and
  the coordinator node). A restore will not chain artifacts from a different cluster or a stale
  topology. Listings surface `clusterId` / `coordinatorNode`.
- **Authenticity.** Set `kahuna.backup_mac_key_file` to sign manifests. Use the same HMAC-SHA-256 key
  file on all nodes, and store it outside `backup_dir`. A node with a key then returns an error for an
  unsigned or tampered manifest. The backup directory must not be a symbolic link, and its group and
  other users must not have write access. See [Backup directory permissions](#backup-directory-permissions).
- **Confidentiality.** There is **no encryption at rest** — artifacts are plaintext protected by
  filesystem permissions and the integrity MAC. Keep `backup_dir` on an access-controlled, ideally
  encrypted, volume.

### Examples

```sh
# Take a full backup
curl -sX POST http://localhost:5095/v1/backups/full -H "Authorization: Bearer $TOKEN"

# Take an incremental on top of it
curl -sX POST http://localhost:5095/v1/backups/incremental \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"parentBackupId":"<full-guid>"}'

# List and inspect a chain
curl -s http://localhost:5095/v1/backups -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:5095/v1/backups/<leaf-guid>/chain -H "Authorization: Bearer $TOKEN"

# Restore to a point in time into a fresh directory
curl -sX POST http://localhost:5095/v1/restore \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{
    "leafBackupId": "<leaf-guid>",
    "targetDir": "/opt/camusdb/restores/shop",
    "targetTimeMs": 1786335000000
  }'
```

## Restore is offline — the runbook

Taking backups (full/incremental/coordinated), listing, and chain validation are **online** and safe
while the server serves traffic. **Restore is offline**: it rebuilds the data into a *fresh* directory
and does **not** touch the running server's storage. There is no hot in-place restore.

A restore needs the id of the last backup in the chain. `backup list` in `camus-cli` (or
`GET /v1/backups`) returns it. The catalog is stored in `backup_dir`, and it survives the loss of the
data directory. In that case, start a server with the same `backup_dir` and an empty `data_dir`, and
list the backups there.

A restored image is put into use in four steps.

1. **Restore into a fresh data root.** Run `backup restore` in `camus-cli`, or call `POST /v1/restore`.

   ```text
   backup restore <leaf-backup-id> to '<directory>' [at '<time>']
   ```

   This example restores the data as it was at 04:10 UTC.

   ```text
   camus> backup restore a8f84658-1f1a-46de-b47e-41f8b3d47cec to '/opt/camusdb/restores/shop' at '2026-08-10 04:10:00'
             Folder: /opt/camusdb/restores/shop
          Backup Id: a8f84658-1f1a-46de-b47e-41f8b3d47cec
    Entries Applied: 120
   Last Entry (UTC): 2026-08-10 04:09:58.871
   Restore OK (00:00:05.204)
   ```

   - The target is an absolute path on the server, under `restore_root`. It is a new, empty/absent
     directory and is **not** the live `data_dir` (nor its `kv`/`wal` subdirectories — the request is
     rejected otherwise). The running server is unaffected.
   - `at` is optional. It is a UTC time or Unix epoch milliseconds, within the coverage that
     `backup chain` shows. Without it, the restore uses the latest recoverable point in the chain.
   - `camus-cli` waits 300 seconds for the restore. For a large backup, set a higher `BackupTimeout=`
     in the connection string. The server continues the restore after the client stops waiting.

   CamusDB lays out the restored storage under `{targetDir}/kv` and creates an empty
   `{targetDir}/wal`. This means that the target is a complete, bootable CamusDB data directory.
   `camus-cli` shows it as `Folder`, and the HTTP response echoes it back as `dataRoot`.
2. **Stop the CamusDB server.**
3. **Start a fresh server with `data_dir` set to the restored directory.**

   ```sh
   camusdb --data-dir /opt/camusdb/restores/shop
   ```

   No manual file moves are needed — the node's storage (`{dataRoot}/kv/{revision}`) and WAL
   (`{dataRoot}/wal/{revision}`) resolve directly to the restored image. Keep the same
   `kahuna.storage`/revision settings the backup was taken with. A backup is bound to the storage
   revision it was taken under: a server on a newer revision opens a different directory and does
   not read it. To carry a backup across revisions, restore it with the CamusDB version that took it
   and then dump it logically — see [logical-dump-and-reimport.md](logical-dump-and-reimport.md).
4. **(Cluster only)** whole-cluster disaster recovery restores all nodes to one coordinated point and
   brings the cluster back up. To add a node to a **running** cluster from a backup, use the seeded
   join below: a restored data root started alone does not keep its data.

## Seeding a joining node from a backup

A node that joins a running cluster (`join_existing: true`) with an empty WAL presents to the leader
at index 0. The leader then sends it a full snapshot, and that snapshot overwrites the restored store.
This means that a restored data root alone does not help. The seeded join fixes this. Before the node joins, it
replays the backup chain into its store and writes one committed checkpoint per partition into its
WAL at the index the chain reached. The leader then sends only the entries after that index.

1. **Restore the chain into a fresh data root** with `backup restore` or `POST /v1/restore` on any
   node, as in step 1 above. Note the backup id and the target time you used. Give the time to `at` in
   Unix epoch milliseconds, because the seed options below use that unit.
2. **Copy the data root to the new host** and use it as the new node's `data_dir`. Do not start a
   node on it before the next step: its WAL must stay empty.
3. **Make the backup catalog readable on the new host** and set `kahuna.backup_dir` to it. The seed
   reads the chain from that directory. It does not read the chain from the data root.
4. **Start the node with the seed options** set in its configuration.

   ```yml
   mode: cluster
   peers: [10.0.0.1:7070, 10.0.0.2:7070]   # seeds: members of the running cluster
   join_existing: true
   pitr_bootstrap_from: <leafBackupId>
   pitr_bootstrap_target_time_ms: 0         # the targetTimeMs of the restore; 0 = latest
   kahuna:
     backup_dir: /opt/camusdb/backups
   ```

   or `--join-existing true --pitr-bootstrap-from <leafBackupId>` on the command line.
5. **Remove `pitr_bootstrap_from`** from the configuration after the node is up.

The node does not start when one of the following conditions is true. It returns
`PitrBootstrapFailed` (`CADB0710`) and a message that names the cause.

- `data_dir` does not hold the restored image (`{data_dir}/kv/{revision}` is missing or empty). The
  replay builds on the full backup's image and does not install it.
- The WAL (`{data_dir}/wal/{revision}`) is not empty. The node ran before, or an earlier seed stopped
  part way. Copy a fresh data root into place, or remove `pitr_bootstrap_from` to start the node as it is.
- The store or the WAL is not RocksDB.
- A manifest in the chain fails authentication: `kahuna.backup_mac_key_file` is set and the manifest
  is unsigned or signed with another key. The seed checks manifests exactly as a restore does.
- The chain belongs to another cluster: a manifest carries a `kahuna.backup_cluster_id` that differs
  from this node's. The seeded indexes would describe the other cluster's log. A chain that carries
  no cluster id (taken before the id was set) is accepted.
- The chain cannot be resolved, or the target is outside the chain's coverage or older than the
  leader's retention window (`pitr_window_seconds` plus `base_snapshot_interval_seconds`). Past that
  window, the entries after the seeded index are gone from the leader. It sends a snapshot anyway.
- An earlier seed attempt in the same process failed.

`pitr_bootstrap_target_time_ms` must match the `targetTimeMs` of the restore. With a different value,
the store and the WAL describe two different points in time.

## Notes and limits

- **Coordinated vs full on the embedded node.** For a single embedded node the two are effectively
  equivalent; coordinated matters for real multi-node clusters, where it takes one consistent cut
  across all partitions.
- **Incremental fallback.** If an incremental's parent has aged past the retention floor, Kahuna cannot
  produce a contiguous increment. The server then takes a full backup in its place, and the response
  shows the substitution in `actualKind` and `substitutionReason`. When the parent chain spans several
  nodes, the replacement is a coordinated backup. A node that is not the coordinator then returns
  `BackupNotCoordinator` (421); retry the request on the coordinator.
- **Retention cost.** Retained WAL is roughly `pitr_window_seconds × write throughput`, plus the base
  images overlapping the window. Choose the window from how far back you need to recover.
- **Local filesystem only** in this version — there is no object-storage backup target yet.
- **Large values are included.** A compressed or out-of-line column value (see
  [Large values](storage-layout.md)) is ordinary data in the store. A backup captures the full store
  and the WAL, and does not work from a list of key spaces. This means that large values need no extra
  step, and a restore to any point reads each row with the values it pointed at then.
