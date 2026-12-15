# Schema editions

A schema edition is a named version of the catalog of a database. A request selects an edition with the
database name, as in `shop@v2`. During a migration, two editions are live at the same time. The previous
edition has the old names, types and columns, and the new edition has the new ones. The old and the new
version of an application can then use one database while a deploy is in progress. Each version reads and
writes the schema that it knows.

```sql
BEGIN;
BEGIN EDITION 'v2' WITH (DEADLINE = '2 days');
ALTER TABLE orders ADD COLUMN region string NOT NULL USING ('unknown');
ALTER TABLE orders ALTER COLUMN total TYPE int64
    USING (CAST(total * 100 AS int64)) DOWN USING (CAST(total AS float64) / 100);
ALTER TABLE orders DROP COLUMN legacy_flag DOWN USING (false);
ALTER TABLE orders RENAME COLUMN note TO remark;
ALTER TABLE orders RENAME TO customer_orders;
COMMIT;
```

The old application continues with the database name `shop`. The new application connects with `shop@v2`.
When no client uses the old schema, `ALTER DATABASE shop COMPLETE EDITION 'v2'` removes what only the old
schema used.

## Contents

- [Terms](#terms)
- [Deploy sequence](#deploy-sequence)
- [Example](#example)
- [Select an edition](#select-an-edition)
- [Requests with no edition](#requests-with-no-edition)
- [BEGIN EDITION](#begin-edition)
- [Statements in an edition block](#statements-in-an-edition-block)
- [COMMIT and ROLLBACK of the block](#commit-and-rollback-of-the-block)
- [COMPLETE EDITION](#complete-edition)
- [ROLLBACK EDITION](#rollback-edition)
- [ALTER EDITION](#alter-edition)
- [Privileges](#privileges)
- [SHOW EDITIONS and SHOW EDITION](#show-editions-and-show-edition)
- [USING and DOWN USING](#using-and-down-using)
- [Dependents of a changed column](#dependents-of-a-changed-column)
- [Open transactions](#open-transactions)
- [Deadline](#deadline)
- [Cost during a migration](#cost-during-a-migration)
- [Settings](#settings)
- [Monitoring](#monitoring)
- [Error codes](#error-codes)
- [Limits](#limits)
- [Comparison with pgroll](#comparison-with-pgroll)
- [Related documents](#related-documents)

## Terms

- **Edition**: a named version of the catalog of a database. It decides which tables, views, sequences,
  columns and indexes a request sees, and under which names and types. Each database starts with the
  edition `base`.
- **Edition block**: an explicit transaction that starts with `BEGIN EDITION` and holds the schema
  statements of a migration.
- **Migration**: the change from one edition to the next. It starts at the `COMMIT` of the edition block
  and ends at the completion or at the rollback of the edition.
- **Previous edition**: the edition that was current when the migration started.
- **New edition**: the edition that the edition block creates.
- **Completion**: `ALTER DATABASE … COMPLETE EDITION`. The new edition becomes the only edition, and the
  database removes what only the previous edition used.
- **Rollback of an edition**: `ALTER DATABASE … ROLLBACK EDITION`. The previous edition stays the only
  edition, and the database removes what only the new edition had.
- **Request with no edition**: a request that names the database without `@edition`.
- **Column expression**: a `USING` or `DOWN USING` expression. A write of one edition computes it for a
  column that only the other edition sees.

## Deploy sequence

1. Run the edition block. When `COMMIT` returns, the new edition is `Active` on every node. The statements
   of the block do their long work, for example the fill of a new column, before the `COMMIT`.
2. Deploy the new version of the application with the database name `shop@v2`. The instances of the old
   version continue with `shop` or `shop@base`.
3. Stop the old version. Then read `SHOW EDITIONS` until `requests` of the previous edition and
   `unnamed_requests` of the new edition stop. The counts come from every node.
4. Complete the edition. If the new version is bad, roll the edition back.

After the completion, the name `v2` stays valid. An application can keep `shop@v2` in its configuration
until a later edition is completed.

## Example

The table before the migration:

```sql
CREATE TABLE orders (id int64 PRIMARY KEY, total float64 NOT NULL, note string NULL,
                     legacy_flag bool NOT NULL DEFAULT (true));
INSERT INTO orders (id, total, note) VALUES (1, 12.5, 'first');
```

The edition block at the start of this page creates edition `v2`. After its `COMMIT`, the two editions
see the same row in two forms:

| Request | Statement | Result |
| --- | --- | --- |
| `shop` or `shop@base` | `SELECT * FROM orders` | `id=1, total=12.5, note='first', legacy_flag=true` |
| `shop@v2` | `SELECT * FROM customer_orders` | `id=1, total=1250, remark='first', region='unknown'` |

A write of one edition is a write of the other:

```sql
-- shop (old application)
INSERT INTO orders (id, total, note, legacy_flag) VALUES (2, 3.25, 'old', true);
-- shop@v2 (new application)
INSERT INTO customer_orders (id, total, remark, region) VALUES (3, 990, 'new', 'eu');
```

The new edition reads row 2 as `total=325, region='unknown'`: the write of the old application computed
`USING` for each column that it cannot see. The previous edition reads row 3 as `total=9.9,
legacy_flag=false`: the write of the new application computed `DOWN USING`.

After `ALTER DATABASE shop COMPLETE EDITION 'v2'`, a request with `shop` reads `customer_orders` with the
new columns. A request with `shop@base` gets `CADB0853`, because edition `base` is `Retired`.

The order of the statements in the block is important. A statement that adds a column to a table (an
`ADD COLUMN` with a default, `NOT NULL` or `USING`, a type change, or `SET NOT NULL … USING`) must come
before the other statements on that table. See [Statements in an edition block](#statements-in-an-edition-block).

## Select an edition

A request selects an edition with `database@edition` in the place of the database name. This applies to
the SQL requests over HTTP and gRPC, to the typed row requests, and to the split-range call of the cluster
API. An edition name has the rules of an identifier: ASCII letters, digits and underscore, at most
`max_identifier_length` characters. The comparison ignores case. A malformed selector, such as `shop@` or
`shop@a@b`, is refused with `CADB0400`.

An explicit transaction belongs to the database, and its first statement selects its edition. A later
statement of the transaction that names another edition is refused with `CADB0400`.

A schema statement always applies to the newest catalog. The `@edition` part of its database name has no
effect.

The SQL that a trigger or a procedure runs (`Sql` in an inline body, `context.Sql` in a DLL) runs in the
transaction of the statement that fired or called it, and in the edition of that transaction. For a write
of the previous edition, the SQL of its trigger sees the tables and columns of the previous edition; for a
write of the new edition, those of the new edition; for a request with no edition, the previous names
first, then the new names. See [csharp-extensions.md](csharp-extensions.md#triggers).

Which edition a request gets:

| Phase | Request names the previous edition | Request names the new edition | Request with no edition |
| --- | --- | --- | --- |
| No migration | — | — | The current edition. |
| New edition `Active` | The previous edition. | The new edition. | Previous names first, then new names. See [Requests with no edition](#requests-with-no-edition). |
| `Active`, after the deadline | `CADB0858` | The new edition. | `CADB0858` |
| Completion in progress (`Completing`) | `CADB0853` | The new edition. | The new edition. |
| After the completion | `CADB0853` | The new edition (now `Current`). | The new edition. |
| Rollback in progress (`RollingBack`) | The previous edition. | `CADB0853` | The previous edition. |
| After the rollback | The previous edition (`Current`). | `CADB0853` | The previous edition. |

An unknown edition name also gets `CADB0853`. The message names the edition, its state, the time of its
last state change and the current edition.

An edition gives no new access. A privilege is stored by the id of an object, and both editions name the
same object.

## Requests with no edition

During a migration, a request with no edition looks up each name of a table, view or sequence in the
previous edition first. When the previous edition has no relation with that name, the request looks it up
in the new edition.

Other rules:

- A table under its previous name has the columns of the previous edition, so `SELECT *` gives them.
- A write counts as a write of the previous edition. It computes `USING` for each column that only the new
  edition sees.
- A table that the block renamed has two names. Through its new name, it has the column names of the new
  edition, but a write still writes as the previous edition. A value for a column that has a `USING`
  expression is then refused with `CADB0857`.
- A table that kept its name has the column names of the previous edition only. A column name that only
  the new edition has is unknown.
- A view reads the edition that it belongs to. A view that both editions have reads the previous edition,
  also when the block renamed or changed a table under it. A view that the block created, or the new name of a
  view that it renamed, reads the new edition. A write through a view still writes as the previous edition.
- A foreign key holds for a write through each name of a renamed table.
- `SHOW TABLES` lists the names of both editions. A renamed table appears two times.
- The statement does not use the query result cache.

The edition of a request with no edition changes at three moments:

1. The `COMMIT` of the edition block. Until then, the request uses the current edition only.
2. The step to `Completing` in `COMPLETE EDITION`. From then, the request uses the new edition.
3. The step to `RollingBack` in `ROLLBACK EDITION`. From then, the request uses the previous edition only.

The deadline also refuses a request with no edition (`CADB0858`). Name the new edition to continue.

## BEGIN EDITION

```sql
BEGIN EDITION 'name' [WITH (DEADLINE = 'duration')]
```

`BEGIN EDITION` must be the first schema statement of an explicit transaction. The rules:

- It needs `transactional_ddl_enabled` (on by default) and the `ALTER` privilege on the database. See
  [Privileges](#privileges).
- It takes the DDL lock of the database. Other schema statements of the database wait until the block
  commits or rolls back.
- It is refused with `CADB0855` while another migration of the database is live. A database has one
  migration at a time.
- It is refused with `CADB0854` when the database has or had an edition with that name. An edition name is
  never used again, also after a rollback.
- In a cluster, it is refused with `CADB0856` while a node runs a build that does not know editions, or
  while a node does not answer. The check runs again at the `COMMIT` of the block.

`DEADLINE` takes a duration as text: `'90 minutes'`, `'2 hours'`, `'1 day'`. The unit words are the words
of `INTERVAL`. A month and a year are refused, because their length depends on the calendar. The duration
must be between `edition_min_deadline_ms` (1 minute) and `edition_max_deadline_ms` (30 days).
`DEADLINE = 'none'` sets no deadline. The only key of the `WITH` list is `DEADLINE`. See [Deadline](#deadline).

## Statements in an edition block

The block accepts these schema statements on a relation that both editions see:

| Statement | Previous edition | New edition | `COMPLETE EDITION` | `ROLLBACK EDITION` |
| --- | --- | --- | --- | --- |
| `CREATE TABLE`, `CREATE VIEW`, `CREATE SEQUENCE` | Does not see it. | Sees it. | Keeps it. | Drops it, with its rows. |
| `ALTER TABLE … RENAME TO`, `ALTER VIEW … RENAME TO`, `ALTER MATERIALIZED VIEW … RENAME TO`, `ALTER SEQUENCE … RENAME TO` | Old name. | New name. | Removes the old name. | Gives the old name back. |
| `ALTER TABLE … RENAME COLUMN` | Old name. | New name. | Removes the old name. | Gives the old name back. |
| `ALTER TABLE … RENAME INDEX` | Old name. | New name. | Removes the old name. | Gives the old name back. |
| `DROP TABLE`, `DROP VIEW`, `DROP MATERIALIZED VIEW`, `DROP SEQUENCE` | Sees it. | Does not see it. | Drops it. In a root database, a dropped table becomes an orphan, which `RELINK` can recover. | Shows it again. |
| `ALTER TABLE … ADD COLUMN … [USING (expr)]` | Does not see it. Its writes give the column the `USING` value, or the default. | Sees it. | Keeps it. | Drops it, with its values. |
| `ALTER TABLE … DROP COLUMN c [DOWN USING (expr)]` | Sees it. | Does not see it. Its writes give the column the `DOWN USING` value, or the default. | Drops it. | Shows it again. |
| `ALTER TABLE … ALTER COLUMN c TYPE t USING (up) DOWN USING (down)` | Old type. | New type. | Drops the old column. | Drops the new column. |
| `ALTER TABLE … ALTER COLUMN c SET NOT NULL USING (up) [DOWN USING (down)]` | Column accepts NULL. | Column is `NOT NULL`. | Drops the old column. | Drops the new column. |

Other rules of the block:

- Any schema statement can change a relation that the block created. `CREATE OR REPLACE VIEW` can replace
  a view that the block created only.
- Other schema statements on a relation that both editions see are refused with `CADB0538`. Examples are
  `CREATE INDEX`, `DROP INDEX`, `ADD CONSTRAINT` and `SET NOT NULL` without `USING`.
- A `DROP` with `CASCADE`, and a `DROP` of more than one object, are refused.
- A row write (`INSERT`, `UPDATE`, `DELETE`, an upsert or a typed row request) is refused with `CADB0538`,
  also on a table that the block created. A read is permitted.
- A second `BEGIN EDITION` in the same transaction is refused.
- A statement can name an object that an earlier statement of the block created or renamed.
- In the block, `ADD COLUMN … NOT NULL` needs a `DEFAULT` or a `USING` expression, because a write of the
  previous edition must give the column a value. `DROP COLUMN` of a `NOT NULL` column needs a default or
  `DOWN USING` for the same reason.
- `ALTER COLUMN … TYPE` needs both expressions. `SET NOT NULL … USING` without `DOWN USING` uses the column
  value without change as its `DOWN USING`.
- `RENAME INDEX` is refused for an index without an id (an index from an old release), and for an index with
  a hidden name.

**Order of the statements.** A statement that adds a column runs on the shared table: `ADD COLUMN` with a
default, `NOT NULL` or `USING`, `ALTER COLUMN … TYPE`, and `SET NOT NULL … USING`. Such a statement is
refused after a statement that changed the same table inside the block only, such as a rename, a
`DROP COLUMN` or a type change. The message says: "Run the statement before the other changes to the
table, or commit first". Put the statements that add a column first, and at most one type change for each
table.

**Long work in the block.** `ADD COLUMN … USING`, a type change and `SET NOT NULL … USING` fill the new
column for each row that exists before the statement returns. A type change also builds a copy of each index
on the column. These statements therefore take time in proportion to the size of the table.

## COMMIT and ROLLBACK of the block

`COMMIT` publishes all the changes of the block as one change, on every node. When `COMMIT` returns, the new
edition is `Active`. A block with no schema change is refused at `COMMIT` with `CADB0400`.

`ROLLBACK`, a failed statement or a lost session discards the block. Nothing is published, and the columns
that the block added to shared tables are removed.

While the block is open, the writes of other transactions compute its `USING` expressions. A write whose
expression fails does not fail: it stores NULL and records the failure. The `COMMIT` of the block then fails
with `CADB0857`, and its message gives the failure. Correct the rows, then run the block again.

## COMPLETE EDITION

```sql
ALTER DATABASE shop COMPLETE EDITION 'v2' [FORCE]
```

The statement needs the `ALTER` and `DROP` privileges on the database. It runs these steps, and it returns
after the last step:

1. It checks the recent use of the previous edition on every node. It refuses the completion with
   `CADB0859` when a statement named the previous edition, or named no edition, in the last
   `edition_recent_use_ms`. It also refuses when a node does not answer. `FORCE` skips this check.
2. The new edition goes to `Completing`, and the previous edition goes to `Retired`. Every live node applies
   this step. Then the use check runs again. If a request of the previous edition arrived between the two
   checks, the edition goes back to `Active`, and the statement fails with `CADB0859`.
3. The database drops what only the previous edition used: the dropped relations, the dropped and replaced
   columns, and the indexes that a type change replaced. A dropped column changes the schema only. Its
   values leave the disk at the next write of each row. Views that read a replaced column move to the new
   column.
4. The new edition goes to `Current`.

A completion cannot be undone. If a step fails, the edition keeps its state and the error is in
`last_error` of `SHOW EDITIONS`. Run the same statement again to continue from the recorded state.

While the edition is `Completing`, other schema statements of the database are refused with `CADB0855`.
Two statements are permitted, so that an operator can remove an object that stops the job: a drop of a
relation that the migration did not change, and `ALTER TABLE … DROP CONSTRAINT` on such a table.

## ROLLBACK EDITION

```sql
ALTER DATABASE shop ROLLBACK EDITION 'v2'
```

The statement needs the `ALTER` and `DROP` privileges on the database. It runs these steps:

1. The new edition goes to `RollingBack`. From then, no request can select it.
2. The database drops each relation, column and index copy that the new edition added.
3. Each renamed or dropped relation, column and index gets its previous name back.
4. The new edition goes to `RolledBack`, and the previous edition stays `Current`.

The statement returns a warning that names each dropped object. The rollback keeps these values:

- The rows that the new edition wrote to a table of both editions.
- The values that the new edition wrote to a changed column. The old column holds them, as `DOWN USING`
  computed them.

The rollback loses these values:

- The rows of the tables that the block created. The rollback drops such a table as an ordinary `DROP TABLE`
  does, so in a root database the table becomes an orphan, which `RELINK` can recover until its retention
  ends. See [recover-dropped-objects.md](recover-dropped-objects.md).
- The values of the columns that the block added, and of the new column of a type change.

A rollback is refused with `CADB0855` after the completion started. If a step fails, the edition keeps its
state and its error. Run the same statement again to continue. While the edition is `RollingBack`, other
schema statements of the database are refused with `CADB0855`, with the two exceptions that
[COMPLETE EDITION](#complete-edition) gives.

## ALTER EDITION

```sql
ALTER DATABASE shop ALTER EDITION 'v2' SET (DEADLINE = '6 hours')
ALTER DATABASE shop ALTER EDITION 'v2' SET (DEADLINE = 'none')
```

The new deadline counts from the time of the statement. `'none'` removes the deadline. Both forms open the
previous edition again when the old deadline closed it. The statement needs the `ALTER` privilege on the
database, and the edition must be `Active`.

## Privileges

With authentication on, each edition statement needs privileges on the whole database: a grant on
`shop.*`, or a global grant on `*.*`. A grant on one table does not satisfy them, because an edition acts on
every table of the database. The block holds the DDL lock of the database, the deadline refuses the requests
of the previous edition on every table, and the completion and the rollback drop relations and columns.

| Statement | Privileges on the database |
| --- | --- |
| `BEGIN EDITION` | `ALTER` |
| `ALTER DATABASE … ALTER EDITION … SET` | `ALTER` |
| `ALTER DATABASE … COMPLETE EDITION` | `ALTER` and `DROP` |
| `ALTER DATABASE … ROLLBACK EDITION` | `ALTER` and `DROP` |
| `SHOW EDITIONS`, `SHOW EDITION` | `SELECT` |

Other rules:

- The statements in a block keep their own checks. `CREATE TABLE` in a block needs `CREATE TABLE`, a rename
  needs `ALTER` and a drop needs `DROP`, as outside a block.
- `COMPLETE`, `ROLLBACK` and `ALTER EDITION` check the database that they name, whatever the database of the
  connection is. A caller with no grant on that database gets `CADB0010`, the answer for a database that does
  not exist.
- `ALTER` and `DROP` can come from two `GRANT` statements.
- A superuser can run every edition statement.

A deploy account needs these grants for a migration from `BEGIN EDITION` to `COMPLETE`:

```sql
GRANT ALTER, DROP, CREATE TABLE ON shop.* TO deployer;
```

## SHOW EDITIONS and SHOW EDITION

`SHOW EDITIONS` lists the editions of the database, the newest first. It needs the `SELECT` privilege, and it
works with the database name alone, also after the deadline.

| Column | Meaning |
| --- | --- |
| `number` | The number of the edition in the database. `base` is 0. |
| `name` | The name of the edition. |
| `state` | `Active`, `Completing`, `Current`, `RollingBack`, `RolledBack` or `Retired`. |
| `parent` | The edition that was current when the edition started. |
| `created_at` | The time of `BEGIN EDITION`, in UTC. `base` shows `1970-01-01T00:00:00.000Z`. |
| `state_changed_at` | The time of the last change of state. |
| `deadline` | The deadline, or NULL. |
| `previous_refused_at` | The time at which the deadline closed the previous edition, or NULL. |
| `is_default` | True for the current edition. While the completion is in progress, true for the new edition. |
| `last_error` | The error that stopped a completion or a rollback, or NULL. |
| `requests` | The statements that named the edition, summed over the nodes. |
| `last_request_at` | The time of the last such statement. |
| `unnamed_requests` | The statements with no edition during the migration that created the edition. These clients change edition at the completion. |
| `last_unnamed_request_at` | The time of the last such statement. |
| `unanswered_nodes` | The number of nodes that did not send their counts. |

Each node counts in memory, and only while a migration is live. A restart of a node sets its counts to zero.
After a completion or a rollback, the oldest finished editions past `edition_history_limit` leave the
listing. Their names stay reserved.

`SHOW EDITION 'v2'` lists the changes of the live migration, one row for each change:

| Column | Meaning |
| --- | --- |
| `kind` | `renamed_table`, `renamed_view`, `renamed_sequence`, `created_table`, `created_view`, `created_sequence`, `dropped_table`, `dropped_view`, `dropped_sequence`, `renamed_column`, `added_column`, `dropped_column`, `column_expression`, `renamed_index`, `copied_index` or `replaced_index`. |
| `object` | The relation, with its name in the new edition. |
| `name` | The name in the new edition. |
| `previous_name` | The name in the previous edition. |
| `detail` | More information, for example the text of a column expression. |
| `on_rollback` | What a rollback does to the change. |

A type change shows as a `dropped_column` and an `added_column` with the same name, and two
`column_expression` rows. An edition with no live migration has no rows.

## USING and DOWN USING

### When each expression runs

- `USING` gives the value of a column that only the new edition sees. A write of the previous edition, or a
  write with no edition, computes it. The fill computes it for each row that exists when the statement runs.
- `DOWN USING` gives the value of a column that only the previous edition sees. A write of the new edition
  computes it.
- An `INSERT` always computes the expression. An upsert computes it on its insert and on its update.
- An `UPDATE` computes the expression only when the statement, or a `BEFORE` trigger, changed a column that
  the expression reads. An update of another column keeps the value that the other edition wrote. A value
  therefore does not go through `DOWN USING` and back through `USING` on an unrelated update.
- The expression runs after the `BEFORE` triggers and before the checks of the column.

### What an expression can contain

An expression has the rules of an [expression index](expression-indexes.md#allowed-expressions):

- Columns of the same row, operators, `CASE`, `CAST`, constants, and built-in functions that always give the
  same result for the same input.
- No subquery, no aggregate, no window function, no extension or inline function, and no function such as
  `random()` or `now()`.
- The expression cannot read its own column.
- A `USING` expression cannot read a column that the block added, because the previous edition computes it
  and does not see that column.
- The result type must be assignable to the column. A constant NULL for a `NOT NULL` column is refused.

The expression is stored with column ids, so a later rename does not change it.

### Errors

A write whose expression fails, or gives a value that breaks a rule of the column (its type, `NOT NULL`, a
length bound, an integer width or a `CHECK`), fails with `CADB0857`. The message names the clause, the
edition, the table and the column, and gives the inner error. The write changes nothing.

A failure of the fill fails the statement in the block, and with it the block. The table stays as it was.

### Defaults

- `ADD COLUMN … DEFAULT (x) USING (expr)` is valid. A write of the new edition uses the default. A write of
  the previous edition and the fill use the expression.
- An identity or a sequence default cannot have `USING`.
- A type change keeps a constant default and converts it to the new type. A default that does not convert
  is refused. A function default, a sequence default and an identity are refused.

## Dependents of a changed column

A type change, or `SET NOT NULL … USING`, gives each object that reads the old column one rule:

- **Index.** The block builds a copy of the index on the new column, under a hidden name. Each edition uses
  its own index under the same name. Writes of both editions keep both. The completion drops the old index.
  The copies count against `max_indexes_per_table`. A unique index must hold for the values of `USING`, or
  the statement fails with `CADB0300`.
- **CHECK constraint.** The constraint follows the column name, so each edition checks its own column. A
  value that a write computes for the other column must also meet the constraint. The condition must be
  valid for the new type.
- **View.** A view reads the column of the edition of the request. The completion moves the view to the new
  column. A view that computes with the column, and does not only output it, is refused with `CADB0530`.

The type change is refused for these columns, each with a message that gives the reason:

- A primary key column, an identity column, a column with a sequence or function default, and a row-level
  TTL column.
- A column of a foreign key, on either side.
- A column that a materialized view reads, also through other views.
- A column that a typed trigger maps, or that an inline trigger body reads.
- A column that another column expression reads.
- A column in a GIN index, in the index of a constraint, or in an index that also reads another column that
  the block added or changed.
- A column that the block added, a column of a table that the block created, and a change to the same type.

The new column has no statistics until the next `ANALYZE`.

## Open transactions

- A transaction that read through an old name before the `COMMIT` of the block commits after it.
- A `SELECT` that runs across the `COMMIT` of the block reads the edition that it named. With no edition, it
  reads the previous edition. It starts again when it had read no row yet.
- A statement that names no edition and starts just before the first migration of the node can get the retryable
  `CADB0504` when it reads a table that the block changed. Run the transaction again.
- A write that is running when a schema change removes a column that an index reads gets the retryable
  `CADB0502`. A completion and a rollback remove columns.
- A transaction that wrote a table that the block changed, and commits after the `COMMIT` of the block, gets
  the retryable `CADB0502`. Run the transaction again.
- A step of a new column (`ADD COLUMN`, a type change) fails an open transaction that writes that table with
  `CADB0502`, as an `ADD COLUMN` outside a block does.
- After the step to `Completing`, the next statement of a transaction of the previous edition is refused with
  `CADB0853`. As after any failed statement, the transaction can then only roll back.
- A cursor that returned its first row continues to read its edition until its end, also after the end of the
  migration: each row has the column names and the types of that edition. A cursor that returned no row yet can
  start again, and it is refused when its edition is gone.
- After the deadline, the next statement of a transaction of the previous edition is refused with
  `CADB0858`. A transaction that runs no other statement can still commit.

## Deadline

The deadline closes the previous edition to requests. It never completes and never rolls back an edition.

- The deadline of `BEGIN EDITION` counts from the time of that statement. The deadline of `ALTER EDITION`
  counts from the time of `ALTER EDITION`.
- Each node checks the deadlines of its open databases every `edition_deadline_check_interval_ms`. Only the
  schema leader of the database acts, with its own clock, and the change goes to every node as a schema
  change. No node refuses a request from its own clock.
- After the deadline, a request that names the previous edition, and a request with no edition, gets
  `CADB0858`. The message names both editions, the deadline and the statement that gives a new deadline.
- `SHOW EDITIONS`, `ALTER EDITION`, `COMPLETE EDITION` and `ROLLBACK EDITION` still work with the database
  name alone.
- A new deadline, or `'none'`, opens the previous edition again. A completion or a rollback also ends the
  refusal.
- The leader checks only the databases that it has open. A deadline on a database that no request opened
  on the leader is not checked.
- A restore or a branch that brings a deadline from the past closes the previous edition at the first check.
  A clock that jumps forward closes it early. In both cases no data is wrong, and a new deadline opens it
  again.

A write of the previous edition gets a warning before the deadline. The warning names the edition and the
time after which it takes no requests. A query result has no warning field, so a `SELECT` gets no warning.

## Cost during a migration

- A write of a table with a column expression computes the expression: one evaluation for each computed
  column and row.
- A type change keeps two cells in each row, and two entries for each index on the column, until the
  completion or the rollback.
- The statements of the block that fill a column write each row of the table one time.
- A statement of the previous edition, and a statement with no edition, does not use the query result
  cache.
- The database builds a view of the previous edition for each schema version during the migration.
- After the first migration in a process, each SQL statement allocates one small object for the edition
  selection.
- With no live migration, a statement does no work for editions.

## Settings

| Setting | Default | Class | Meaning |
| --- | --- | --- | --- |
| `transactional_ddl_enabled` | `true` | Runtime, cluster | Must be on for `BEGIN EDITION`. |
| `edition_min_deadline_ms` | `60000` | Runtime, cluster | The smallest deadline. |
| `edition_max_deadline_ms` | `2592000000` (30 days) | Runtime, cluster | The largest deadline. |
| `edition_deadline_check_interval_ms` | `5000` | Runtime, node | How often each node checks the deadlines. `0` stops the checks. |
| `edition_recent_use_ms` | `60000` | Runtime, cluster | The window of recent use for `COMPLETE EDITION`. `0` turns the check off. |
| `edition_history_limit` | `20` | Runtime, cluster | The number of finished editions that `SHOW EDITIONS` keeps. `0` keeps all. |

See [configuration.md](configuration.md) and [runtime-cluster-settings.md](runtime-cluster-settings.md).

## Monitoring

Metrics:

| Instrument | Tags | Meaning |
| --- | --- | --- |
| `camus.edition.requests` | `role` (`previous`, `new`, `none`) | Statements during a migration, by the role of the edition that they named. |
| `camus.edition.refused` | `reason` (`deadline`, `not_selectable`) | Statements that an edition refused. |
| `camus.edition.computations` | `direction` (`up`, `down`) | Values that writes computed with `USING` or `DOWN USING`. |
| `camus.edition.fill_rows` | — | Rows for which the fill computed a `USING` value. A retried batch counts again. |

Log lines:

- Each node logs each change of state and each change of a deadline.
- A node logs a statement with no edition during a migration, at most one time a minute for each database,
  with the client address.
- The schema leader logs a warning when the deadline closes a previous edition that had use in the window of
  `edition_recent_use_ms`.

To find the clients that still need the previous edition, watch `camus.edition.requests` with `role` set to
`previous` or `none` before the deadline, and `camus.edition.refused` with `reason` set to `deadline` after
it. The log line of a statement with no edition gives the client address.

## Error codes

| Code | HTTP | gRPC | Cause |
| --- | --- | --- | --- |
| `CADB0853` | 409 | `FAILED_PRECONDITION` | The request names an edition that does not exist or that takes no requests (`Retired`, `RolledBack` or `RollingBack`). |
| `CADB0854` | 409 | `ALREADY_EXISTS` | `BEGIN EDITION` names an edition that the database has or had. |
| `CADB0855` | 409 | `FAILED_PRECONDITION` | Another migration is live; an ordinary schema change of a relation that the migration changed; a schema change while a completion or a rollback is in progress; a completion or a rollback of an edition in the wrong state; a definition outside the block that reads an object that the block created. |
| `CADB0856` | 409 | `FAILED_PRECONDITION` | A node runs a build that does not know editions, or does not answer. |
| `CADB0857` | 400 | `INVALID_ARGUMENT` | A write could not compute a column expression, or the value breaks a rule of the column. |
| `CADB0858` | 409 | `FAILED_PRECONDITION` | The deadline closed the previous edition. |
| `CADB0859` | 409 | `FAILED_PRECONDITION` | `COMPLETE EDITION` found recent use of the previous edition. |
| `CADB0538` | 400 | `FAILED_PRECONDITION` | A statement that an edition block does not accept. |
| `CADB0502` | 409 | `ABORTED` | An open transaction that wrote a table that the block changed. Retry the transaction. |
| `CADB0504` | 409 | `ABORTED` | A migration started, or the served edition changed, while the statement ran. Retry the transaction. |

## Limits

- One live migration for each database.
- A column expression reads the same row only. It cannot keep two tables equal, so a table split or merge
  is not possible.
- `ADD CHECK`, `ADD UNIQUE` and `ADD FOREIGN KEY` with `USING` are not available. `SET DEFAULT` and
  `DROP DEFAULT` do not exist.
- `CREATE INDEX` and `DROP INDEX` on a table of both editions are refused in a block. Create or drop the
  index outside the migration.
- A statement that adds a column must come before the other changes of the same table in the block.
- A request with no edition does not find a new column name on a table that kept its name.
- The completion and the rollback are not background jobs. A stop of the process, or a change of leader, in
  the middle leaves the edition in `Completing` or `RollingBack`. Run the same statement again to continue.
- The completion does not wait for the open transactions of the previous edition. Their next statement is
  refused.
- Functions, triggers, extensions and users have no edition. One of each serves both editions.
- A database rename is not part of an edition, because the database registry is outside the schema. Use
  `RENAME DATABASE … WITH (ALIAS = true)`; see [databases.md](databases.md#rename-with-an-alias).
- A logical dump does not hold editions. See
  [logical-dump-and-reimport.md](logical-dump-and-reimport.md).

## Comparison with pgroll

pgroll is a migration tool for PostgreSQL with the same expand and contract model. The differences:

- pgroll gives each version a PostgreSQL schema of views, and a client selects it with `search_path`.
  CamusDB has no view layer and no `search_path`: the database name selects the edition, and `SELECT *`,
  `DESCRIBE`, the typed row requests and `ON CONFLICT` see the edition directly.
- pgroll keeps the two columns equal with `BEFORE` triggers. CamusDB computes the expressions in the write
  path, and the edition of the request gives the direction.
- In pgroll, each update of the old schema computes `up` again. In CamusDB an unrelated update keeps the
  value that the other edition wrote.
- pgroll renames the hidden column at the completion. CamusDB keeps the new column and drops the old one.
- pgroll fills the new column after the start. In CamusDB the statement in the block fills it, so the new
  edition is complete when `COMMIT` returns.

## Related documents

- [distributed-schema-architecture.md](distributed-schema-architecture.md) §9.3: the catalog model, the
  schema changes and the lifecycle steps.
- [transactions-locking-and-isolation.md](transactions-locking-and-isolation.md) §9.7: schema statements
  inside an explicit transaction.
- [databases.md](databases.md): database rename with an alias.
- [postgresql-differences.md](postgresql-differences.md#schema-editions).
