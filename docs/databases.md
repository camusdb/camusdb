# Databases

## Lifecycle

Databases in CamusDB must be **created explicitly** before use. Opening or querying a name that has not been registered throws `DatabaseDoesntExist` (error code `CADB0010`).

```sql
CREATE DATABASE mydb;
```

With the optional `IF NOT EXISTS` clause, the statement does nothing when the database already exists.

```sql
CREATE DATABASE IF NOT EXISTS mydb;
```

Dropping a database removes its registry entry. In cluster mode, it also purges all key-spaces of the database from the shared node.

```sql
DROP DATABASE mydb;
DROP DATABASE IF EXISTS mydb;  -- no-op when absent
```

## Immutable identity

Each database is assigned an **immutable id** (a 24-character hex ObjectId, e.g. `6a1f2c3d4e5f000000000001`) at creation time. All storage keys, such as table rows and index entries, are prefixed with this id. The human-readable name is not part of any storage key.

The name is a display-only label. It is stored in the registry (`_system/dbregistry/db:{name}` in cluster mode, or a per-process map in standalone mode) and used only to look up the id. Once the id is resolved, the name plays no further role in routing or storage.

Because storage keys use the id, the on-disk and key-space layout does not depend on the database name.

- No CamusDB operation renames or moves the id directory (`{DataDirectory}/{id}/`).
- In cluster mode, all four key-space prefixes (`{id}/`, `{id}:`, `{id}:{tableId}|r/`, `{id}:{tableId}|i:{indexId}/`) are stable across renames.
- Two databases on the same cluster node have distinct id prefixes. Their key spaces are separate, even if their tables have the same name.

## Rename

```sql
RENAME DATABASE old TO new;
ALTER DATABASE old RENAME TO new;   -- equivalent
```

Both spellings are accepted and produce the same operation; the `ALTER` form matches
`ALTER TABLE t RENAME TO …`. Neither requires a context database — the statement names its target —
and neither opens a transaction.

Rename is a **registry-only** operation. It swaps the `name→id` binding atomically in a single KV transaction. The id, the id-based directory, the Kahuna keys, the table ids and the cached descriptor are left untouched.

A completed rename gives the following guarantees.

- `OPEN(old)` throws `DatabaseDoesntExist` immediately after the rename completes.
- `OPEN(new)` resolves to the same id and returns the same cached descriptor.
- There is no window where neither name resolves — the registry swap is atomic.
- In-flight operations on the database continue uninterrupted. A node that did not run the rename shows the old display name until its next open of the database. This is harmless. The name is display-only.
- Renaming to an existing or reserved name throws `DatabaseAlreadyExists` or `DatabaseNameReserved`.

A database rename is not a schema change, so a [schema edition](schema-editions.md) cannot hold it. The
database registry is outside the schema of the database. To give the clients of the old name time to move,
keep the old name as an alias (next section). A rename during a migration does not change the editions:
`old@v2` and `new@v2` select the same edition when the old name is an alias.

## Rename with an alias

A rename can keep the old name as an alias of the database, so that clients that still send the old name continue to work while they move to the new name.

```sql
RENAME DATABASE shop TO store WITH (ALIAS = true);
ALTER DATABASE shop RENAME TO store WITH (ALIAS = true, DEADLINE = '7 days');
```

The alias key (`_system/dbregistry/alias:{name}`) is written in the same KV transaction as the rename. The rules of an alias are as follows.

- A statement, a transaction and a typed row request can name the database by the alias. The alias resolves to the database id, so reads, writes, schema changes and `shop@edition` requests reach the same database.
- Privileges are kept by database id. An alias gives no new access, and a database that the caller cannot see stays hidden through its alias.
- An alias reserves its name. `CREATE DATABASE`, a branch, a relink and `RENAME … TO` refuse the name of an alias of another database with `DatabaseAlreadyExists`. `CREATE DATABASE IF NOT EXISTS shop` opens the renamed database.
- `DROP DATABASE shop` through an alias is refused, also with `IF EXISTS`. The error gives the current name. A drop names the database by its name.
- `RENAME DATABASE` names the database by its name. A rename through an alias throws `DatabaseDoesntExist`.
- A rename back to the old name removes the alias in the same transaction. A rename that changes only the letter case keeps no alias.
- A database has at most 8 aliases. A rename that would give it a ninth alias is refused with `SchemaLimitExceeded` (`CADB0408`). A rename back to one of its aliases removes that alias, so it does not add to the count. The count is read under the lock of the name key, so two renames of one database on two nodes cannot both pass the limit. A rename without `ALIAS = true` has no limit.
- `DROP DATABASE` removes all aliases of the database, so their names become free. The drop removes the registry entry only when the name still belongs to the database it checked. If a rename on another node moved the database away first, the drop is refused with `DatabaseDoesntExist` and no data is removed.

`DEADLINE` takes a duration with the units of an edition deadline, such as `'2 hours'` or `'7 days'`. A month and a year are refused, because their length depends on the calendar. A deadline after the year 9999 is refused with `InvalidInput`. `DEADLINE` without `ALIAS = true` is refused. The leader of the registry partition removes an alias whose deadline passed. The removal loop waits `database_alias_check_interval_ms` (default 10 seconds) after the end of each pass. An alias therefore stays for one interval or more after its deadline. The length of a pass, a change of leader and a failed removal can make the delay longer. A failed removal is logged, and the next pass tries it again.

To remove an alias before its deadline:

```sql
ALTER DATABASE store DROP ALIAS shop;
```

To list the aliases:

```sql
SHOW DATABASE ALIASES;
```

| Column | Description |
|--------|-------------|
| `alias` | The old name |
| `database` | The current name of the database |
| `created_at` | When the rename kept the alias (UTC, ISO-8601) |
| `deadline` | When the alias ends, or `never` |

`SHOW DATABASE ALIASES` lists only the aliases of the databases that the caller can see. `ALTER DATABASE … DROP ALIAS` needs a superuser, as `RENAME DATABASE` does.

In cluster mode, each node caches the aliases it resolves. Each change of the registry moves the registry generation in its own KV transaction, so a change that commits always tells the caches of the other nodes. `RENAME DATABASE`, `DROP ALIAS` and `DROP DATABASE` return only after the registry generation lease (`registry_generation_lease_ms`) passed on every node. After the statement returns, no node resolves a removed alias or a renamed name from its cache. A removal pass for deadlines returns after the same wait.

## Error codes

| Code | Constant | When thrown |
|------|----------|-------------|
| `CADB0010` | `DatabaseDoesntExist` | Open / query / DDL on an unregistered name, or, with authentication on, on a database on which the caller has no grant. HTTP 404, gRPC `NotFound` |
| `CADB0012` | `DatabaseAlreadyExists` | `CREATE DATABASE` or `RENAME … TO` when the target name is already registered, or is an alias of another database |
| `CADB0014` | `SystemSpaceCorrupt` | Database directory or `kv/` sub-directory is missing, and no `creating.lock` sentinel is present |
| `CADB0018` | `DatabaseNameReserved` | `CREATE DATABASE` or `RENAME … TO` a reserved name (`_system`, `information_schema`) |
| `CADB0408` | `SchemaLimitExceeded` | `RENAME … WITH (ALIAS = true)` when the database already has 8 aliases |
| `CADB0019` | `DatabaseCreationIncomplete` | Standalone: `creating.lock` found but `kv/` absent — the process crashed mid-creation; drop and recreate to recover |

## Reserved names

User databases cannot use these reserved names.

- `_system` — internal registry and schema-replication namespace
- `information_schema` — reserved for future SQL compatibility
