# Column defaults

```sql
<column> <type> DEFAULT (<expression>)
<column> <type> DEFAULT <function>(<arguments>)
<column> <type> DEFAULT { CURRENT_TIMESTAMP | CURRENT_DATE | LOCALTIMESTAMP }
```

A column default gives a value to a column that an `INSERT` leaves out, or that an `INSERT` or `UPDATE`
sets to `DEFAULT`. `CREATE TABLE` and `ALTER TABLE … ADD COLUMN` take the same forms.

One function call needs no parentheses around it, so `DEFAULT now()`, `DEFAULT CURRENT_TIMESTAMP` and
`DEFAULT nextval('s')` are the same as `DEFAULT (now())`, `DEFAULT (CURRENT_TIMESTAMP)` and
`DEFAULT (nextval('s'))`. Every other default needs the parentheses: `DEFAULT 1` returns `CADB0406`. Write
`DEFAULT (1)`.

## Forms

| Default | When it is evaluated |
| --- | --- |
| An expression of literals, operators and deterministic functions, for example `DEFAULT (0)`, `DEFAULT ('new')`, `DEFAULT (1 + 2)`, `DEFAULT (upper('a') \|\| 'b')` or `DEFAULT (DATE '2026-03-15' + 1)` | Once, when the `CREATE TABLE` or `ALTER TABLE` runs. The column stores the value. `SHOW CREATE TABLE` shows the value, so `DEFAULT (1 + 2)` is shown as `DEFAULT(3)`. |
| One call of a volatile function that takes no argument, for example `DEFAULT (gen_uuid_v7())`, `DEFAULT (random())`, `DEFAULT now()` or `DEFAULT CURRENT_TIMESTAMP` | For each inserted row. `now()` gives all rows of one `INSERT` the same time, see [Current time](data-types.md#current-time). |
| `DEFAULT (nextval('<sequence>'))` | For each inserted row, a value from the sequence. See [Sequences](sequences.md). |

An expression that fails returns its error when the DDL runs. For example, `DEFAULT (1 / 0)` returns
`CADB0400` "Division by zero".

## Type

The value of a default must have the column type, or convert to it as a value of an `INSERT` does.
Otherwise the `CREATE TABLE` or `ALTER TABLE` returns `CADB0400`:

```text
CREATE TABLE t (id INT64 PRIMARY KEY, w INT64 DEFAULT ('abc'));
-- CADB0400 Column 'w' has a DEFAULT of type String, which cannot be converted to the column type Integer64
```

A value converts in these cases:

- an `int64` to `float64`, `float32` or `numeric`;
- a `float64` to `float32` or `numeric`, a `float32` to `numeric`, and a `numeric` to `float64` or `float32`;
- a `date` to `datetime`;
- a `string` to `id`, `float64`, `float32`, `date`, `datetime`, `bytes` (a `0x…` or `\x…` hex string), `uuid`,
  `numeric` or `jsonb`.

The type of an expression is the type of its value, so `STRING DEFAULT (1 + 2)` and `INT64 DEFAULT (2.5 * 2)`
are refused. Write `DEFAULT ('3')` or `DEFAULT (5)`.

An array default converts each element to the element type of the column. `DEFAULT (ARRAY[1, 2])` on an
`array(float64)` column stores `ARRAY[1.0, 2.0]`, and `ARRAY[]` takes the element type of the column. On an
`array(string)` column the same default returns `Column 'w' has a DEFAULT of type ARRAY<Integer64>, which cannot be
converted to the column type ARRAY<String>`.

A table created by an earlier version can hold a default that its column cannot hold. The table stays readable
and writable with explicit values, and `ALTER TABLE … DROP COLUMN` removes the column. Every `INSERT` that uses
that default fails, as it did before.

## How SHOW CREATE TABLE shows a default

`SHOW CREATE TABLE` prints a constant default as a literal that reads back as the same value. A logical dump
replays the statement, so the restored column gets the same default.

| Stored value | Printed as |
| --- | --- |
| An integer, a float or a bool | `DEFAULT(3)`, `DEFAULT(2.5)`, `DEFAULT(true)` |
| A string, date, datetime, uuid or id | A string, for example `DEFAULT('2026-03-15')` |
| Bytes | `DEFAULT(X'00FF')` |
| A numeric or jsonb value | A typed literal, for example `DEFAULT(NUMERIC '9.99')` or `DEFAULT(JSONB '{"a": 1}')` |
| `Infinity`, `-Infinity` or `NaN` | A string, for example `DEFAULT('Infinity')` |
| An array | `DEFAULT(ARRAY[1, NULL, 3])`. A non-finite float element is printed as `CAST('Infinity' AS FLOAT64)`, because the elements of `ARRAY[…]` need a common type. |

`SHOW COLUMNS` shows a scalar default as its text, and an array default as the `ARRAY[…]` literal above.

A default with no literal form, such as an `interval` value that an earlier version stored on a `string` column,
makes both statements return `CADB0099`, and the message names the table and the column. Drop the column to
remove it.

## Rules

A default is evaluated without a row and outside the statement that inserts the row. Each form in the
table below returns `CADB0400` (`InvalidInput`), and the message names the rule.

| Form | Message |
| --- | --- |
| A column, for example `DEFAULT (id + 1)` | `A column DEFAULT cannot reference a column ('id')` |
| A subquery, for example `DEFAULT ((SELECT 1))` | `A column DEFAULT cannot contain a subquery` |
| An aggregate function, for example `DEFAULT (max(1))` | `A column DEFAULT cannot contain an aggregate function` |
| A window function, for example `DEFAULT (row_number() OVER ())` | `A column DEFAULT cannot contain a window function` |
| A parameter, for example `DEFAULT (@p)` | `A column DEFAULT cannot contain a parameter (@p)` |
| A volatile call inside an expression, for example `DEFAULT (random() * 10)` or `DEFAULT (now() + INTERVAL '1 day')` | `A volatile function default must be one zero-argument function call and nothing else, …` |
| A volatile function with an argument, for example `DEFAULT (gen_random_bytes(16))` | The same message |
| A session function, for example `DEFAULT (current_user())` | `Function 'current_user' cannot be used as a column default` |

The insert path evaluates a default for each row only when the default is one call on its own. An
expression around a volatile call would otherwise be evaluated once and give every row the same value.
PostgreSQL accepts `DEFAULT (random() * 10)` and evaluates it for each row. See
[Differences from PostgreSQL](postgresql-differences.md).

`SHOW CREATE TABLE` prints a clock default as a call in parentheses: `DEFAULT CURRENT_TIMESTAMP` is shown as
`DEFAULT(current_timestamp())`. `DEFAULT CURRENT_TIMESTAMP(3)` returns `CADB0533`, because a clock function
takes no precision.
