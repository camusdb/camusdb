# Time-travel reads (`AS OF SYSTEM TIME`)

CamusDB can read a table as it existed at a point in the past. Append an `AS OF SYSTEM TIME`
clause to a `SELECT`, and the statement reads a single consistent historical snapshot in place of
the latest committed data. The snapshot covers each table the statement scans, including the tables
in joins and subqueries.

```sql
-- relative: the leaderboard as it was 10 seconds ago
SELECT * FROM leaderboard AS OF SYSTEM TIME '-10s';

-- absolute: the leaderboard at a specific instant (UTC)
SELECT * FROM leaderboard AS OF SYSTEM TIME '2026-07-19 20:00:00+00:00';
```

## Syntax

The clause goes **immediately after the `FROM` table, before `WHERE`**. This is the standard
time-travel placement.

```sql
SELECT * FROM accounts AS OF SYSTEM TIME '-10s' WHERE id = 9910;

SELECT score FROM leaderboard AS OF SYSTEM TIME '-1m'
WHERE score > 5 ORDER BY score DESC LIMIT 10;
```

String values may be single- or double-quoted (`'-10s'` or `"-10s"`).

The value can take five forms.

| Form | Example | Meaning |
|------|---------|---------|
| Relative offset (string) | `'-10s'`, `'-500ms'`, `'-2m'`, `'-1h'`, `'-1d'` | that far into the past, relative to now |
| Absolute timestamp (string) | `'2026-07-19 20:00:00+00:00'`, `'2026-07-19T20:00:00Z'` | a UTC instant |
| Epoch milliseconds (integer) | `1721420000000` | a UTC instant, Unix ms |
| Parameter | `@ts` | a bound string or integer value, resolved as above |
| Function | `follower_read_timestamp()` | a recent time that a nearby copy of the data can usually serve (see [Follower reads](#follower-reads)) |

Relative offsets support the units `ms`, `s`, `m`, `h`, `d` and must be negative (into the past).
A timestamp string that omits the timezone is interpreted as UTC. `follower_read_timestamp()` takes no
arguments, and no other function is accepted. The server computes a relative offset and the function again
each time the statement runs, also for a prepared statement.

## Semantics

- The read sees the **highest committed revision of each key at or before the resolved timestamp**.
  A write committed *after* that instant is invisible to the historical read but visible to a normal
  `SELECT`.
- The snapshot is fixed for the entire statement. Joins and subqueries all observe the same point
  in time.
- Historical reads are lock-free and don't block writers.
- A compressed or out-of-line value is read at the same timestamp as its row. An
  `ALTER TABLE ... REWRITE STORAGE` writes new versions and leaves old ones unchanged. This means
  that a historical read before the rewrite returns the same values as a read after it. For more
  information, see [Large values](storage-layout.md).

## How it works

CamusDB's storage layer (Kahuna) is multi-version: each key retains its prior revisions, each tagged
with the Hybrid Logical Clock (HLC) timestamp at which it committed. A CamusDB read already
carries a *read timestamp*; a normal query uses "latest", and `AS OF SYSTEM TIME` supplies a
past timestamp. The value is resolved to an HLC, and the query reads from a cheap read-only
snapshot pinned to it. This is the same mechanism used for serializable read-only snapshots, aimed
at an earlier point.

## Follower reads

By default, the leader of a partition answers every read of it, including a read of the past. With
`follower_reads_enabled: true`, a node that holds a copy of the partition answers a time-travel read
itself when the read time is old enough. The result is the same in both cases. For the settings and their
limits, see [Follower reads](configuration.md#follower-reads).

`follower_read_timestamp()` gives a read time that is old enough in normal operation:

```sql
SELECT * FROM accounts AS OF SYSTEM TIME follower_read_timestamp() WHERE id = 10;
```

The function returns the present minus `kahuna.commit_admission_lag_ms` minus 2 seconds. With the
recommended limit of 5000, the read is 7 seconds old. The 2 seconds cover the replication delay and the
pause between two log entries of an idle partition. If the follower cannot serve that time, the read goes to
the leader and returns the same rows.

- **It does not see recent writes.** A row that the client wrote in the last few seconds is not in the
  result. Use a `SELECT` without the clause to read it.
- **It works on every node.** On a standalone node, and in a cluster without follower reads, the statement
  returns rows of the same age, and the node or the leader answers it. With no admission limit set, the
  read is 2 seconds old.
- **It is part of the clause only.** `SELECT follower_read_timestamp()` is an unknown function.

## Restrictions

- **Autocommit read-only only.** `AS OF SYSTEM TIME` is rejected in an explicit multi-statement
  transaction. Such a transaction is already pinned to a read snapshot and cannot be moved to an
  arbitrary past point. The clause is also read-only — there is no
  historical `UPDATE`/`DELETE`.
- **Only on the outer query.** The clause is read on the outer query of a `SELECT`, and on the
  outer source query of `INSERT … SELECT` and `CREATE TABLE … AS SELECT`, which copy rows from the
  past. A subquery reads in the snapshot of its statement. For this reason, the clause is refused
  in the following positions.

  - A CTE body or a derived table.
  - A scalar, `IN`, `EXISTS` or `LATERAL` subquery.
  - Any subquery of `INSERT`, `UPDATE` or `DELETE` (`WHERE`, `SET`, `VALUES`, `FROM`, `USING`,
    `ON CONFLICT`, `RETURNING`).
  - An operand of `UNION`, `INTERSECT` or `EXCEPT`. For more information, see
    [Set operations](set-operations.md).
- **Only past instants.** A value resolving to a future time, or to a time at or before the Unix
  epoch, is rejected.
- **A truncated table cannot be read before its current contents began.** `TRUNCATE` replaces the
  key-space a table's rows live in, and a live schema can locate only the current one. A snapshot
  earlier than that cut is refused with `CADB0537`
  (`SnapshotPrecedesContentsGeneration`, HTTP 400). An empty result in that case
  would look the same as a correct empty answer. A snapshot exactly at the cut is allowed
  and observes the new, empty contents. To read the older rows, recover them under a new table with
  `CREATE TABLE … RELINK TO` — see [`TRUNCATE TABLE`](truncate-table.md#time-travel).
- **A branch database cannot be read before its fork.** A branch holds no rows from before its
  fork, and it reads its source as of the fork. A snapshot earlier than the fork is refused with
  `CADB0850` (`SnapshotPrecedesBranchFork`, HTTP 400). The rule applies to a `SELECT` and to the
  source of an `INSERT … SELECT` or `CREATE TABLE … AS SELECT` copy. A snapshot at or after the
  fork is allowed. To read the earlier state, run the statement in the source database.
  `SHOW ANCESTORS FROM <branch>` lists the source and the fork timestamp. For more information,
  see [Database branching](database-branching.md#4-reads).
- **Retention bounds how far back you can look.** The snapshot can only resolve against revisions
  that are retained by the storage layer. A read that needs history that was already removed is refused
  with `CADB0847` (`SnapshotTooOld`, HTTP 409). It does not return an empty result. By default, the
  storage layer keeps the revisions of the PITR window (`kahuna.pitr_window_seconds`, one hour). To
  change the window, see
  [Persistent MVCC revision retention](configuration.md#persistent-mvcc-revision-retention).

A rejection surfaces as a `CamusDBException` with code `CADB0409` (`InvalidAsOfSystemTime`,
HTTP 400), unless the restriction names a different code.
