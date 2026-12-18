# C# extensions: functions, aggregates, table functions, triggers and procedures

CamusDB can run your own C# code as SQL scalar functions, as aggregate functions, as table
functions in `FROM`, as row triggers, and as stored procedures. The code ships as a .NET assembly (a DLL) that the operator deploys next to the server
and lists in the configuration. The server loads it when it starts.

A scalar function, a trigger and a procedure can also be written in SQL, with C# source in the statement
and no file to deploy: see [Inline functions](#inline-functions), [Triggers in C#](#triggers-in-c) and
[Procedures in C#](#procedures-in-c). That form does not need a superuser.

The DLL is **not stored in the database** and is not replicated between nodes. Each node loads
the files named in its configuration. This makes the extension **available** on that node. A
database uses an extension only after `CREATE EXTENSION` **installs** it there. The installed record
names the version and the SHA-256 of the build. A node must load that exact build, or the statements
that need the extension return an error on that node (see [Installing an extension in a database](#installing-an-extension-in-a-database)).

- [Writing an extension](#writing-an-extension)
  - [The contract package](#the-contract-package)
  - [The manifest](#the-manifest)
  - [Scalar functions](#scalar-functions)
  - [Value mapping](#value-mapping)
  - [Table functions](#table-functions)
  - [Aggregate functions](#aggregate-functions)
  - [Triggers](#triggers)
  - [Typed trigger rows](#typed-trigger-rows)
  - [Triggers in C#](#triggers-in-c)
  - [Procedures](#procedures)
  - [Procedures in C#](#procedures-in-c)
  - [The SQL session](#the-sql-session)
- [Installing an extension in a database](#installing-an-extension-in-a-database)
- [Deployment](#deployment)
- [SAFE and UNSAFE assemblies](#safe-and-unsafe-assemblies)
- [Inline functions](#inline-functions)
- [Transactions, retries and side effects](#transactions-retries-and-side-effects)
- [Limits and guardrails](#limits-and-guardrails)
- [Observability](#observability)
- [Error codes](#error-codes)

## Writing an extension

### The contract package

An extension is a class library that references the `CamusDB.Extensions.Abstractions` NuGet
package. Target `netstandard2.0` or `net10.0`; the server loads both.

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>netstandard2.0</TargetFramework>
    <LangVersion>latest</LangVersion>
    <Nullable>enable</Nullable>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="CamusDB.Extensions.Abstractions" Version="0.17.*" />
  </ItemGroup>
</Project>
```

The package is **versioned with the server**: reference the version of the servers you deploy to. The
server includes a copy of the contract. This means that the extension's output folder does not need one.
An extension compiled against a newer contract than the server's is not loaded (`CADB0803`). While CamusDB
is 0.x, a newer major.minor counts as newer. A 0.x minor release may break the contract. For this reason,
pin one minor version, such as `0.17.*`, and do not use `0.*`. From 1.0 on, a newer major counts. An
extension built against the same or an older version loads. The newest contract package on NuGet is
0.17.2, and it loads on 0.17, 0.18 and 0.19 servers. Maintainers publish the package with `scripts/publish-nuget.sh`,
together with the server tool and at the same version. The pack step returns an error when the package
version differs from the version of the contract assembly.

The types an extension can see are in the contract assembly: the `[CamusFunction]` and
`[CamusProcedure]` attributes, the `ICamusTrigger` and `ICamusProcedure` interfaces, and the context
and row types. Its XML documentation is the reference for each member. The server always gives an
extension the server's copy of the contract. This means that an extension can ship with any copy of it
next to its DLL. An extension compiled against a newer contract than the server's is refused at startup
(see above for what "newer" means).

### The manifest

An extension assembly declares its name and version once, in an assembly-level `CamusExtension` attribute.

```csharp
[assembly: CamusExtension("geo", "1.2.0", Requires = new[] { "units" })]
```

- The **name** is how SQL refers to the extension: `CREATE EXTENSION geo`, and the qualified call
  `geo.distance(a, b)`. It must be an identifier (a letter or underscore, then letters, digits
  and underscores). Names are case-insensitive.
- The **version** is SemVer: `major.minor.patch` with an optional `-prerelease` suffix and no
  `+build` metadata. A node can load two versions of one extension side by side; each database
  picks one.
- **Requires** names extensions that must be installed in a database before this one can be.

The server reads the manifest from the assembly's metadata before it loads the assembly. This means
that no extension code is executed to read it. The server stops at startup (`CADB0827`) if an
assembly is missing a manifest, if its name is not an identifier, or if its version is not SemVer.

### Scalar functions

A scalar function is a public static method marked with `[CamusFunction("name")]`.

```csharp
using CamusDB.Extensions;

[assembly: CamusExtension("text_utils", "1.0.0")]

public static class TextFunctions
{
    [CamusFunction("slugify")]
    public static string Slugify(string value) => /* ... */;

    [CamusFunction("greet", Aliases = new[] { "hello" })]
    public static string Greet(string? name, string greeting = "hello")
        => greeting + " " + (name ?? "stranger");

    [CamusFunction("random_token", IsVolatile = true)]
    public static string RandomToken() => Guid.NewGuid().ToString("N");
}
```

```sql
CREATE EXTENSION text_utils;  -- once per database; see "Installing an extension in a database"
SELECT slugify(title) FROM posts WHERE slugify(title) = 'hello-world';
SELECT greet(NULL), hello('ann', 'hi');
```

- **Names** are case-insensitive. A name or alias that collides with a built-in function, an
  aggregate (`count`, `sum`, `min`, `max`, `avg`, and the other aggregate names the engine reserves),
  or a built-in table function stops the server at startup. An extension cannot replace a built-in.
  Scalar functions, aggregates and table functions share **one name space**: one extension cannot
  use a name for two of them. `CREATE EXTENSION` returns an error when another installed
  extension uses the same name for any of the three.
- **NULL.** A parameter of type `Nullable<T>` (`long?`) or a reference type annotated nullable
  (`string?`, `byte[]?`) receives SQL NULL as `null`. For any other parameter, a NULL argument makes
  the result NULL, and the method is not called. Returning `null` returns SQL NULL.
- **Optional parameters** make a range of accepted argument counts. A missing argument takes the
  parameter's default value.
- **Volatility.** Set `IsVolatile = true` when the result can differ for the same arguments. A
  volatile function bypasses the query result cache and is refused in a CHECK constraint. A
  **non-volatile** function in a column `DEFAULT` is evaluated **once, when the table is created**,
  and stored as a constant; a volatile one is evaluated for each inserted row. Mark a function
  volatile if each row needs a new value.
- **Errors.** An exception from the method ends the statement with `CADB0809` and the function name
  and message. A wrong argument type is reported before the method is called, with the function name and
  argument position.
- **Cost.** The server compiles one typed adapter per method when it loads the extension. A call then
  costs one delegate invocation, the same as a built-in function: there is no reflection on the call
  path.
- **Thread safety.** Concurrent statements call the method at the same time.
- **Where a call is evaluated.** A function call is evaluated on the node that coordinates the
  statement. In a distributed scan, an expression that calls an extension function is not sent to a
  peer node, since a peer may not load the same file. A filter that calls one is evaluated on the
  coordinator.

### Value mapping

| SQL type | CLR type |
| --- | --- |
| `INT64` | `long` |
| `FLOAT64` | `double` (an `INT64` argument converts) |
| `FLOAT32` | `float` |
| `BOOL` | `bool` |
| `STRING` | `string` |
| `OID` (Id) | `string` (the ObjectId text) |
| `UUID` | `Guid` (a `STRING` argument in UUID form converts) |
| `BYTES` (also vectors) | `byte[]` |
| `DATE`, `DATETIME` | `DateTime` in UTC; a returned `DateTime` is a `DATETIME` |
| `NUMERIC` | `decimal` (an `INT64` argument converts) |
| `ARRAY(E)` | `IReadOnlyList<T>`, where `T` is the mapping of `E` |

A parameter or return type outside the table stops the server at startup with the method name and
the reason. JSON values are `STRING`.

**Arrays.** Declare an array as `IReadOnlyList<T>`, for example `IReadOnlyList<long>` or
`IReadOnlyList<string>`. A CLR array type such as `long[]` in a signature is refused. However, a method
declared `IReadOnlyList<long>` can *return* a `long[]`.

- A NULL **array** follows the parameter rule: it makes the result NULL for `IReadOnlyList<long>`, and
  arrives as `null` for a parameter declared `IReadOnlyList<long>?`.
- A NULL **element** arrives as `null` in a reference element (`IReadOnlyList<string>`). In a value
  element, it arrives as `null` if the element type is declared nullable (`IReadOnlyList<long?>`). A NULL element in an
  `IReadOnlyList<long>` argument fails the statement with the function name, the argument and the
  position.
- Each element follows the scalar rules. For example, an `INT64` element reaches an
  `IReadOnlyList<double>` as a double.
- **Copies, both ways.** The function receives a new read-only list that is separate from the
  engine's storage. A returned list is copied into the engine value before the call returns. A later
  change to the returned list does not affect the engine value.
- A function that returns `IReadOnlyList<T>` declares its element type. This means that `CREATE TABLE … AS SELECT`
  and a derived table over it get an `ARRAY(E)` column with the right element type.
- **Not mapped:** nested arrays (`IReadOnlyList<IReadOnlyList<long>>`) and arrays of `byte[]`. Both
  stop the server at startup.
- `IRow.GetValue` and procedure arguments box an array as a list with nullable elements
  (`IReadOnlyList<long?>`, `IReadOnlyList<string?>`). `IRow.GetArray<T>` reads it with the element
  type you choose, and `IWritableRow.SetArray<T>` writes one in a BEFORE trigger. A session parameter
  can be a `long[]`, a `List<string>`, or any other list of a mapped element type.

**NUMERIC values are not truncated.** NUMERIC has a precision of 38 digits, with 9 after the point.
A .NET `decimal` has 28 or 29 significant digits. A NUMERIC value whose digits do not fit a `decimal`
causes the error `CADB0810`, and no digits are lost. A returned `decimal` with more than 9 fractional digits rounds
half away from zero, the same as text cast to NUMERIC.

### Table functions

A table function is a public static method marked `[CamusTableFunction("name")]` that returns
`IEnumerable<T>`. It is used as a relation in `FROM`, the same as the built-in `generate_series`.

```csharp
public static class TextTables
{
    [CamusTableFunction("split_words", Column = "word")]
    public static IEnumerable<string> SplitWords(string text)
    {
        foreach (string word in text.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            yield return word;
    }

    [CamusTableFunction("count_to", CountRowsMethod = nameof(CountToRows))]
    public static IEnumerable<long> CountTo(long n)
    {
        for (long i = 1; i <= n; i++)
            yield return i;
    }

    public static long? CountToRows(long n) => n < 0 ? 0 : n;
}
```

```sql
SELECT word FROM split_words('a b c');
SELECT w.word, d.weight FROM split_words(@text) AS w JOIN dictionary d ON d.term = w.word;
SELECT n FROM count_to(1000) AS n WHERE n % 7 = 0 LIMIT 10;
SELECT t FROM split_words('x y') AS s(t);   -- a column alias renames the column
```

- **One output column.** `T` is one mapped type, arrays included. `Column` names the column. When
  `Column` is not set, the function name (or the relation alias) names it. A row class with several columns is not
  supported in this version.
- **Arguments** follow the scalar-function rules. An argument can name a column of an item to the left
  of the call in the same `FROM`. The function is then called one time for each row of that item, as a
  `LATERAL` function does (see [LATERAL](./joins.md#lateral)). A NULL argument for a parameter that does not accept NULL
  gives zero rows, and so does a `null` return value. A `null` element is a NULL row value.
- **Laziness and disposal.** The server pulls one value at a time and can stop at any point: a
  `LIMIT`, a cancel, an error elsewhere in the query. It then disposes the enumerator. This means that a
  `finally` block or a `using` in an iterator method is executed. Yield each value when it is ready,
  and do not collect the output in a list first. The server checks the statement's cancellation
  between two values. A value that takes long to compute delays a cancel, and the server cannot stop
  code that does not yield. One read of the function makes at most `max_table_function_rows` rows
  (default 5,000,000). The next row returns `CADB0561`; see
  [request-resource-limits.md](request-resource-limits.md#functions-in-from).
- **Re-reads and volatility.** A join can read a relation more than once. A function that is not
  `IsVolatile` is called again for each read. It must give the same values for the same
  arguments. The output of an `IsVolatile = true` function is kept for the statement after its first
  read (it spills like other kept rows). Later reads in the same statement see the same rows, and the
  next statement calls the function again.
- **Row estimate.** `CountRowsMethod` names a public static method of the same class, with the same
  parameters, that returns `long?`. The planner calls it when the arguments are constants and uses
  the result as the leaf's estimate; `EXPLAIN` shows it on the `function-scan` node. If
  `CountRowsMethod` is not set, the leaf gets the default estimate. Keep the method cheap and free of effects.
- **Errors.** An exception from the method or from the enumerator ends the statement with `CADB0809`
  and the function name.
- **Where it is called.** A table function is called on the node that coordinates the statement.
  It is not sent to a peer.

### Aggregate functions

An aggregate is a public class marked `[CamusAggregate("name")]` that implements
`ICamusAggregate<TState>`.

```csharp
[CamusAggregate("geomean")]
public sealed class GeoMean : ICamusAggregate<GeoMean.State>
{
    public sealed class State { public double LogSum; public long Count; }

    public State Create() => new State();

    public void Accumulate(State state, double x)
    {
        if (x > 0) { state.LogSum += Math.Log(x); state.Count++; }
    }

    public double? Finish(State state) => state.Count == 0 ? null : Math.Exp(state.LogSum / state.Count);
}
```

```sql
SELECT geomean(price) FROM items;
SELECT category, geomean(price) AS g, count(*) FROM items GROUP BY category HAVING geomean(price) > 10;
INSERT INTO summary (category, g) SELECT category, geomean(price) FROM items GROUP BY category;
```

- **The methods.** `Create` comes from the interface. `Accumulate(TState state, ...)` takes the SQL
  arguments after the state and returns `void`; it must be the only public method of that name.
  `Finish(TState state)` returns the result, of a mapped type (an array too); `null` is SQL NULL. The
  argument and result types are the aggregate's SQL signature, which is why the server finds these
  two methods by name. An optional `Merge(TState into, TState other)` is accepted and not called in
  this version (see below).
- **NULL.** A row whose argument is NULL for a parameter that does not accept NULL is skipped, the
  SQL rule for built-in aggregates. A `Nullable<T>` or nullable reference parameter receives the NULL.
- **Groups and zero rows.** The server calls `Create` once per group, `Accumulate` once per row of the
  group, and `Finish` once. A global aggregate over zero rows calls `Create` and then `Finish`. A
  `GROUP BY` over zero rows produces zero groups and calls none of the methods.
- **State.** One instance of the class exists per engine, and all statements share it. Keep all
  per-group data in the state object. One state is used by one thread at a time.
- **Where it is allowed.** In the select list (bare or as part of an expression, such as
  `geomean(x) * 2`) and in `HAVING`, like a built-in aggregate. `WHERE`, `JOIN ON` and `GROUP BY`
  refuse it, and so do a CHECK constraint and a column `DEFAULT`. Window functions are not supported,
  and an aggregate call cannot use `DISTINCT`, for built-in and extension aggregates alike.
- **Memory.** A spilling `GROUP BY` charges each group's state against the memory budget. The
  server cannot measure your state. It charges `StateSizeHint` bytes for each state (64 when you give
  none). If your state contains a collection, you should give a larger hint. A `GROUP BY` with many
  groups will then spill to disk before memory is exhausted. A spilling `GROUP BY` writes raw rows to
  disk and does not write your state. It gives the same result as a `GROUP BY` that does not spill.
- **Not distributed in this version.** An extension aggregate is always computed over the gathered
  rows, on the node where the statement is executed. Partial aggregation splits a built-in `count`,
  `sum`, `min`, `max` or `avg` across the nodes, but it does not split an extension aggregate.
- **Errors.** An exception from `Create`, `Accumulate` or `Finish` ends the statement with `CADB0809`
  and the aggregate name. A wrong argument count fails before any row is read.
- **Cost.** The server compiles the three calls once, when it loads the extension. A row costs one
  delegate call and its argument conversions. A `GROUP BY` of 200,000 rows into 100 groups took the
  same time with an extension aggregate as with `SUM`.

### Triggers

A trigger is a public class with a public parameterless constructor that implements
`ICamusTrigger`.

```csharp
public sealed class AuditTrigger : ICamusTrigger
{
    public Task FireAsync(ITriggerContext context)
    {
        IRow? row = (IRow?)context.New ?? context.Old;

        return context.Sql.ExecuteAsync(
            "INSERT INTO audit_log (op, tbl, name) VALUES (@op, @tbl, @name)",
            new Dictionary<string, object?>
            {
                ["op"] = context.Operation.ToString(),
                ["tbl"] = context.TableName,
                ["name"] = row?.GetString("name"),
            });
    }
}
```

```sql
CREATE TRIGGER audit ON orders AFTER INSERT, UPDATE, DELETE EXTERNAL NAME 'MyCompany.Ext.AuditTrigger';
CREATE TRIGGER normalize ON orders BEFORE INSERT, UPDATE EXTERNAL NAME 'MyCompany.Ext.NormalizeTrigger';
DROP TRIGGER audit ON orders;
```

`EXTERNAL NAME` is the full CLR type name. The words `TRIGGER`, `BEFORE`, `AFTER`, `EXTERNAL` and
`NAME` are not reserved. You can use them as table and column names.

**Firing.**

- A trigger fires **once per affected row**, in the statement's transaction, on the node where the
  statement is executed.
- A **BEFORE** trigger fires before the row is validated and written. In INSERT and UPDATE it can
  change `context.New`; the changed row is converted to the column types and must pass NOT
  NULL, length and CHECK rules, exactly as if the statement had supplied the values. In BEFORE
  INSERT the row id is not assigned yet. A BEFORE DELETE trigger cannot change the row, but it can veto
  the delete by throwing.
- An **AFTER** trigger fires after the statement wrote all its rows and passed its foreign-key
  checks, once per row, in statement order. It sees the final rows and cannot change them. A
  statement that writes in several chunks (a large `INSERT … SELECT`) fires its AFTER triggers
  only after the last chunk. Until then, those rows are kept in memory and charged against the
  per-operator budget `spill_threshold_bytes`. Past that budget, the statement returns `CADB0826`.
- A BEFORE UPDATE trigger can change any column. For this reason, the update prepares all
  foreign-key checks of the table, and a NULL that the statement assigns to a NOT NULL column is
  checked after the trigger ran. This means that a trigger can repair it. The final row must pass
  all rules.
- **A BEFORE trigger's SQL must not change a row its statement has already read.** UPDATE and DELETE
  read a chunk of rows, run the BEFORE triggers row by row, then write the chunk. If a BEFORE
  trigger's SQL updates or deletes another row of that same chunk, the statement returns
  `CADB0825`. This prevents a write from a stale copy of that row. A change to a row of an earlier chunk,
  or any change from an AFTER trigger, is allowed.
- `OLD` and `NEW` carry **every column** of the row, large values included.
- Triggers fire in creation order.

**What fires.** SQL `INSERT` (with `VALUES` or `SELECT`), `UPDATE`, `DELETE` (with or without
`RETURNING`), DML run by a procedure or by another trigger, and the typed insert, update and delete
APIs over HTTP and gRPC.

**What does not fire.** Row work that the engine does for itself: `DROP TABLE`, `TRUNCATE`, TTL
expiry, the backfill of `ALTER TABLE … ADD COLUMN`, the rewrite that `DROP COLUMN` does for a column
with no id, `ALTER TABLE … REWRITE STORAGE`, `CREATE TABLE … AS SELECT`, materialized-view refresh,
and restore.

**A trigger is not a security control.** Because of the list above, a user who may run `TRUNCATE`
or `DROP TABLE`, and an operator who restores a backup, change rows that no trigger sees. The
logical dump creates the triggers after it loads the rows, so the load does not fire them, and a
recovered table does not have them. As a result, an
audit trigger has gaps, and a BEFORE trigger that blocks a change blocks it for `INSERT`, `UPDATE`
and `DELETE` only. Use privileges to control who may change a table. Use a trigger to keep data
consistent for the writes that fire it. This is the same as in PostgreSQL, where `TRUNCATE` does not
fire DELETE triggers.

**Where triggers can be created.** Triggers can be created on tables only. Views and materialized
views cannot have triggers. A dropped table that is recovered comes back with neither its triggers
nor its foreign keys; re-create them.

**Threading and state.** The server creates **one instance per engine** and shares it between
concurrent statements. Keep no per-statement state in fields. Static state is per engine too. Each
engine loads each extension into a separate load context.

**Privileges.** `CREATE TRIGGER` and `DROP TRIGGER` need the `ALTER` privilege on the table, the same
as `ALTER TABLE`. The owner of an inline trigger can also drop it when the owner does not have `ALTER`; see
[Triggers in C#](#triggers-in-c). `CREATE TRIGGER` also needs `EXECUTE` on the extension of the trigger
type, or on the inline functions that an inline body calls. Every user has that privilege by default. A
writer of the table does not need it. See
[EXECUTE on functions and procedures](sql-authentication.md#execute-on-functions-and-procedures).

**Cluster mode.** Trigger DDL replicates through the schema log to all nodes. It must be executed on
the database's **schema leader**, the same as view and sequence DDL. On a follower, the statement
returns an error that names the leader.

**Schema editions.** A trigger has no edition. During a [schema edition](schema-editions.md) migration,
one trigger fires for the writes of both editions. These rules apply:

- The trigger gets the table and the row in the shape of the edition of the write. For a write of the
  previous edition, or a write with no edition, `TableName` is the previous table name, and the row has
  the column names of the previous edition. A column that only the new edition sees is not in the row.
- The `USING` and `DOWN USING` expressions run after the `BEFORE` triggers. An update computes an
  expression when the statement, or a `BEFORE` trigger, changed a column that the expression reads.
- The fill of a new column does not fire triggers.
- In the edition block, a rename or a drop of a column that a typed trigger maps, or that the body of an
  inline trigger names, is refused with `CADB0530`. A type change of such a column is refused too.
- The SQL that a trigger runs through `Sql` or `context.Sql` uses the edition of the write: a write of
  `shop@v2` runs it in edition `v2`, a write of `shop@base` in edition `base`, and a write with no
  edition with the rule for a request with no edition. A table that only one edition has is found only
  from that edition. The SQL of a procedure uses the edition of its `CALL` in the same way.

### Typed trigger rows

A trigger that implements `ICamusTrigger<TRow>` receives OLD and NEW as instances of `TRow`, a row
class that you define, and not as `IRow` objects.

```csharp
public sealed class OrderRow
{
    public string? Id { get; set; }
    public string Name { get; set; } = "";
    [CamusColumn("total_cents")] public long? Total { get; set; }
    public IReadOnlyList<string>? Tags { get; set; }
}

public sealed class TrimOrderName : ICamusTrigger<OrderRow>
{
    public Task FireAsync(ITriggerContext<OrderRow> context)
    {
        if (context.New is { } row)
            row.Name = row.Name.Trim();   // BEFORE: written back
        return Task.CompletedTask;
    }
}
```

```sql
CREATE TRIGGER trim ON orders BEFORE INSERT, UPDATE EXTERNAL NAME 'MyCompany.Ext.TrimOrderName';
```

- **Mapping.** Each public property with a public getter and a public setter maps to the column of the
  same name (case-insensitive), or to the name in its `[CamusColumn("...")]`. Init-only properties,
  fields and indexers are not mapped. Columns the class does not map are ignored. This means that a
  class can model part of a row.
- **Types.** A property type must be the [value mapping](#value-mapping) of its column, exactly:
  `long` (or `long?`) for `INT64`, `DateTime` for `DATE` and `DATETIME`, `IReadOnlyList<string>` for
  `ARRAY(STRING)`, and so on. `CREATE TRIGGER` returns `CADB0836` for a property that matches no
  column or has another type. The message lists all problems and the type that fits.
- **NULL.** A `Nullable<T>` property, or a reference property annotated nullable (`string?`),
  receives NULL as `null`. A NULL in any other property fails the statement with `CADB0818` and the
  column name. A column that is not set when the trigger fires is NULL too. This applies to a column
  the INSERT omits and to the row id in BEFORE INSERT. Map such columns to nullable properties.
- **BEFORE triggers write back changed properties only.** After the call the server compares each
  property of NEW with the value it started with (byte arrays and lists by content) and writes back
  only the ones that differ, through the same path as `IWritableRow.Set`: the values are converted to
  the column types and the row must pass NOT NULL, length and CHECK rules. An unchanged property
  costs no write. An AFTER trigger's changes to its objects are ignored. To read the untyped rows, cast
  the context to `ITriggerContext`.
- **Schema changes.** The columns that the class maps are stored in the trigger record. While the trigger exists,
  `ALTER TABLE … DROP COLUMN` and `RENAME COLUMN` of a mapped column are refused with `CADB0530`;
  drop the trigger first. Other columns change freely. If `ALTER EXTENSION … UPDATE` brings a row
  class that no longer fits the table, the first DML on each node that fires the trigger returns
  `CADB0836`.
- **Cost.** Each fired row creates one object per image (OLD, NEW) and converts each mapped column.
  The untyped `ICamusTrigger` reads the row in place and does not copy it. You should prefer it on a
  hot table. The rows that wait for AFTER triggers are kept in the engine's form. This means that the
  `CADB0826` budget is the same for both kinds. The mapping is compiled once per row class, and no
  reflection is used per row.

### Triggers in C#

A row trigger can also be a C# method body in `CREATE TRIGGER`. This form needs no extension DLL. The
server compiles the body in memory, with the same pipeline and the same rules as an
[inline function](#inline-functions), plus the additions below. A user with the `ALTER` privilege on
the table creates one; no superuser is necessary. The setting `inline_triggers_enabled` must be on
(see [configuration](configuration.md#inline-functions)).

```sql
CREATE TRIGGER slug ON posts BEFORE INSERT, UPDATE LANGUAGE csharp AS $$
    if (NEW!.title is { } title)
        NEW.slug = slugify(title);          // an inline function, called as a method
    if (NEW.price is < 0)
        throw new ArgumentException("price must not be negative");
$$;

CREATE TRIGGER audit ON orders AFTER INSERT, UPDATE, DELETE LANGUAGE csharp AS $$
    await Sql.Set("op", Operation.ToString()).Set("id", (OLD ?? NEW)!.id)
             .ExecuteAsync("INSERT INTO audit_log (op, order_id) VALUES (@op, @id)");
$$;

DROP TRIGGER slug ON posts;
```

The two forms share one record and fire in one list: the triggers of one timing on one table fire in
creation order, whatever their form.

**What the body sees.** The server writes the class around the body. That class defines the names in
the table below, and the body can use each of them.

| Name | Type | Notes |
| --- | --- | --- |
| `NEW` | a row class generated from the table | `null` for DELETE. One property per column, named as the column and typed from its SQL type (`long?`, `string?`, `double?`, `bool?`, `Guid?`, `byte[]?`, `DateTime?`, `decimal?`, `IReadOnlyList<T?>?`). A set in a BEFORE trigger changes the row the statement writes; a set in an AFTER trigger throws. |
| `OLD` | the same row class, read-only | `null` for INSERT. A set throws. |
| `Operation`, `Timing`, `TableName`, `TriggerName` | as on `ITriggerContext` | |
| `Sql` | `InlineSqlSession` | `Set(name, value)` once for each parameter, then `await ExecuteAsync(sql)` or `await QueryAsync(sql)`. `Set` has one overload for each SQL type. This means that the body does not pass values as `object`. The parameters of the `Set` calls belong to the next statement only. The SQL text must be a constant: see below. |
| `Context` | `ITriggerContext` | The row API of the DLL form. Use it for a column that is not mapped to a property (see below). |
| The inline functions of the database | methods | `slugify(string? s)`: one method for each function, with the CLR types of its signature. The call applies the function's NULL rule and the function's budget. |

A column named like a C# keyword gets a verbatim `@`: the property of a column `class` is
`NEW.@class`. No property is generated for a column whose name is one of the names in the table
above (`Sql`, `Context`, `Timing` and so on), whose name starts with `__camus`, or whose SQL type is
not in the mapping. Read and write such a column through `Context.New.GetString("Timing")` and
`Context.New!.Set("Timing", "x")`.

The row class and the method stubs come from the table and the functions at compile time. Each node
compiles the body at the first fire after a change to them. This means that
`ALTER TABLE ... ADD COLUMN` or `CREATE OR REPLACE FUNCTION` takes effect at the next fire, and the
trigger does not need to change. A body that names a column which is then dropped, or calls a
function which is then dropped, does not compile again: each statement that fires it returns
`CADB0845` until the trigger is dropped or created again. To prevent this, `ALTER TABLE … DROP COLUMN`
and `RENAME COLUMN` are refused with `CADB0530` while the body of an inline trigger on the table names
the column. `DROP FUNCTION` is refused with `CADB0844` while a body calls the function. The same
applies to a `CREATE OR REPLACE FUNCTION` that changes the types. The check works on the text of the
body. A column matches each identifier of that name, and each string literal that is exactly the
name, as in `Context.New.GetString("total")`. A function matches each identifier of that name that is
not the part after the dot of `a.b`. This means that a local variable with the name of a column or of
a function also blocks the drop. Drop the trigger first, or create it again with a body that does not
use the name. A change of a column's type is not checked.

**The SQL text is a constant.** The text given to `Sql.ExecuteAsync` and `Sql.QueryAsync` must be
a compile-time constant: a literal, or literals joined with `+`. A body that builds the text from a
value is refused with `CADB0839`, and so is a body that takes one of these methods as a delegate.
The SQL is executed with the rights of the trigger's owner, and the row values come from the user who
writes the table. If a body joined a value into the text, that user could run SQL with the owner's
rights. Give each value to `Sql.Set(name, value)` and name it `@name` in the text, as the second
statement below does.

```csharp
// Refused: NEW.note comes from the writer.
await Sql.ExecuteAsync("UPDATE cfg SET v = '" + NEW!.note + "' WHERE k = 'audit'");

// Accepted: the value is a parameter.
await Sql.Set("note", NEW!.note).ExecuteAsync("UPDATE cfg SET v = @note WHERE k = 'audit'");
```

**`await` and the budgets.** The body is the body of an `async` method. It can `await` the methods
of `Sql`, and only those: `Task.Run`, `Task.Delay`, `Task.WhenAll` and the other members of `Task` are
refused. `await` is allowed in the statements of the body. It is not allowed in a lambda or a local
function. Each call of `ExecuteAsync` and `QueryAsync` must have its `await` in the same expression.
`CREATE TRIGGER` refuses a body that drops the task or keeps it in a variable (`CADB0839`): the body would
continue while its statement runs, outside its budget. `DateTime.UtcNow` and `Guid.NewGuid()` are
allowed: a trigger is not cached and has side effects by nature. The other rules of a function body apply.

A trigger created before this rule can keep the task of a statement in a variable, or drop it. It still
fires. The server waits for each statement that the body started before it ends the fire, so the rows of
that statement are written with the statement that fired the trigger, and its error fails that statement
with `CADB0823`.

The budgets of `inline_function_call_timeout_ms`, `inline_function_allocation_limit_bytes` and
`inline_function_array_limit` apply to one fire of the body for one row. A fire over a budget fails
its statement with `CADB0840`, and the message names the trigger. The time and the memory of a
statement that the body sends through `Sql` are not part of the budget. That statement has separate
limits, and the transaction's mutation limit stops a body that sends SQL in a loop. The memory that
the body allocates after an `await` counts, also when the body continues on another thread.

**Rights.** The SQL of the body is executed with the rights of the trigger's owner, the user who
created it. The rights of the user whose statement fired the trigger are not used. The DLL form uses
the rights of the user whose statement fired it. This is safe for the DLL form because its author is
an operator who installed the extension. The author of an inline trigger can be any user with `ALTER`
on one table. If an inline trigger used the invoker's rights, an administrator's `INSERT` would run
the author's SQL with the administrator's rights. As a result, the owner's rights decide what the
SQL of an inline trigger can do.

- A writer can write to `audit_log` through a trigger whose owner has rights on it, even if the
  writer does not.
- An owner who does not have those rights cannot get them from the writer, or from a superuser.
- `current_user()` in the SQL of the body returns the owner. To record the writer in an audit row,
  the writer's statement sets a column to `current_user()`, and the trigger copies it from `NEW`.
- When the owner does not have a privilege that the SQL needs, the write that fires the trigger returns
  `CADB0517`. The message names the trigger, its table and its owner. Give the owner the privilege, or
  create the trigger again as a user who has it.
- In a new branch, the owner has no grant until one is given. Until then, a write that fires the
  trigger returns the same `CADB0517` error for the branch.
- When the owner is dropped, or a new user has the old name, the fire returns `CADB0846`. The rights
  of the writer are not used in this case. To fix it, a superuser drops the trigger or creates it
  again as a user who may run its SQL.

**Drop.** `DROP TRIGGER` needs `ALTER` on the table. A superuser and the owner of the trigger can also
drop it. The owner can drop the trigger also after `ALTER` was revoked. However, the owner needs some
grant in the database, because the database is visible only to users with a grant. The owner is
matched by user id. This means that a new user with the old owner's name is not the owner. A
trigger that was created while authentication was off has no owner. Only `ALTER` or a superuser can
drop it.

The changes of a BEFORE trigger to `NEW` need no privilege of the owner: they are part of the write
that the statement makes.

**A trigger with no owner.** A trigger created while authentication was off has no owner. While authentication
is off, there are no rights to check, and its SQL is executed in the same way as the statement that
fired it. After authentication is turned on, each statement that its body sends through `Sql` returns
`CADB0846` for all writers, a superuser included. The body continues to fire. This means that a
BEFORE trigger that changes only `NEW` continues to work. A body that catches the error does not
prevent the statement from failing (`CADB0823`). Before authentication was on, any user with API
access could create a trigger. If its SQL ran with the rights of the writer, an administrator's
`INSERT` would run that SQL with the administrator's rights. To keep such a trigger, a superuser
drops it and creates it again as a user who may run its SQL. `SHOW TRIGGERS` shows an empty owner for
these triggers.

**Errors.** A body that does not compile is refused at `CREATE TRIGGER` with `CADB0838`, and a body
that uses something not allowed is refused with `CADB0839`. In both cases the record is not added to
the schema. A `throw` in the body fails the statement with `CADB0818` and the exception's message. If
the body catches the error of its SQL and returns, the statement fails anyway (`CADB0823`). With
`inline_triggers_enabled` off, `CREATE TRIGGER ... LANGUAGE csharp` is refused with `CADB0841`;
existing triggers continue to fire. A `CREATE TRIGGER ... LANGUAGE csharp` counts against the same
rate as `CREATE FUNCTION` (see [Compile rate](#compile-rate)).

**Listing.** `SHOW TRIGGERS [ON table]` lists the triggers of both forms, and `SHOW CREATE TRIGGER name
ON table` gives the statement that creates one again: `EXTERNAL NAME '...'` for the DLL form, and
`LANGUAGE csharp AS $$ body $$` for the inline form, with a tagged quote (`$fn$`) when the body
contains `$$`. Both need `SELECT` or `ALTER` on the database.

### Procedures

A procedure is a public class with a public parameterless constructor, marked
`[CamusProcedure("name")]`, that implements `ICamusProcedure`.

```csharp
[CamusProcedure("transfer", MinArguments = 3, MaxArguments = 3)]
public sealed class Transfer : ICamusProcedure
{
    public async Task ExecuteAsync(IProcedureContext context)
    {
        string from = (string)context.Arguments[0]!;
        string to = (string)context.Arguments[1]!;
        long amount = (long)context.Arguments[2]!;

        await context.Sql.ExecuteAsync("UPDATE accounts SET balance = balance - @a WHERE name = @n",
            new Dictionary<string, object?> { ["a"] = amount, ["n"] = from });
        await context.Sql.ExecuteAsync("UPDATE accounts SET balance = balance + @a WHERE name = @n",
            new Dictionary<string, object?> { ["a"] = amount, ["n"] = to });
    }
}
```

```sql
CALL transfer('alice', 'bob', 30);
CALL transfer(@from, @to, 10 * 3);
```

- Arguments are evaluated before the procedure starts (parameters, expressions and functions are
  allowed) and arrive as values of the [value mapping](#value-mapping), or `null` for SQL NULL. A
  call outside `MinArguments`..`MaxArguments` fails before any argument is evaluated.
- The procedure is part of the statement's transaction. Everything it writes commits or rolls back
  with the `CALL`; an exception rolls back all of it, and the statement returns `CADB0822`.
- The result of `CALL` is the total number of rows its SQL changed. It returns no result set in this
  version.
- `CALL` is a no-rows statement: send it to `/execute-sql-non-query` or to gRPC `ExecuteNonQuery`.
  It is not preparable.
- `CALL` of a procedure of an extension needs the `EXECUTE` privilege on the extension. Only superusers have it
  by default. `GRANT EXECUTE ON EXTENSION geo TO app` gives it to a user; see
  [EXECUTE on functions and procedures](sql-authentication.md#execute-on-functions-and-procedures). The SQL of
  the procedure is executed with the rights of the caller.
- `CALL` is not a reserved word.

### Procedures in C#

A procedure can also be a C# method body in `CREATE PROCEDURE`. This form needs no extension DLL. The
server compiles the body in memory, with the same pipeline and the same rules as an
[inline trigger](#triggers-in-c). A user with the `CREATE` privilege on the database creates one; no
superuser is necessary. The setting `inline_procedures_enabled` must be on (see
[configuration](configuration.md#inline-functions)).

```sql
CREATE PROCEDURE transfer(source STRING, target STRING, amount INT64) LANGUAGE csharp AS $$
    if (amount is not > 0)
        throw new ArgumentException("the amount must be positive");

    await Sql.Set("n", source).Set("a", amount)
             .ExecuteAsync("UPDATE accounts SET balance = balance - @a WHERE name = @n");
    await Sql.Set("n", target).Set("a", amount)
             .ExecuteAsync("UPDATE accounts SET balance = balance + @a WHERE name = @n");

    var rows = await Sql.Set("n", source).QueryAsync("SELECT balance FROM accounts WHERE name = @n");
    if (rows.Count == 1 && rows[0].GetInt64("balance") < 0)
        throw new InvalidOperationException("insufficient funds");
$$;

CALL transfer('alice', 'bob', 30);
DROP PROCEDURE transfer;
```

These are the statements.

```
CREATE [OR REPLACE] PROCEDURE name ( [parameter TYPE [, ...]] )
    LANGUAGE csharp
    AS $$ body $$

DROP PROCEDURE [IF EXISTS] name
ALTER PROCEDURE name OWNER TO user
CALL name ( [argument [, ...]] )
SHOW PROCEDURES
SHOW CREATE PROCEDURE name
```

- **The name** is a plain identifier, case-insensitive. Put a keyword between backquotes in all statements:
  ``CREATE PROCEDURE `order`() …`` and ``CALL `order`()``. Functions and procedures of all kinds share one
  name space. A name that a function, an aggregate, a table function, another procedure or a member of a
  loaded extension already uses returns `CADB0851`. In the other direction, `CREATE FUNCTION` with the
  name of a procedure returns `CADB0842`, and `CREATE EXTENSION` with a member of that name returns
  `CADB0832`. There are no overloads.
- **Parameters** have the types of an [inline function](#the-statements), and the nullable C# type of each:
  `long?`, `string?`, `IReadOnlyList<T?>?`. A NULL argument arrives as `null`, and the body is executed.
  The number of arguments must be equal to the number of parameters. The server converts an argument to
  the type of its parameter as it does for a function call. A wrong number returns `CADB0400` before an
  argument is evaluated, and a wrong type returns it before the body starts. The names `Sql`, `ProcedureName` and `await` are not accepted for a parameter.
- **The result** of `CALL` is the total number of rows the body's SQL changed. The body returns nothing:
  `return;` ends it, and the statement has no `RETURNS` clause.
- **`CREATE OR REPLACE`** keeps the owner. It can change the parameters, because no other object of the
  schema can call a procedure.

**What the body sees.** The body can use the names in this table, and the types of
[an inline function](#what-a-body-can-use).

| Name | Type | Notes |
| --- | --- | --- |
| The parameters | nullable C# types | Local variables. The body can change them. |
| `Sql` | `InlineSqlSession` | As in a trigger: `Set(name, value)` once for each parameter, then `await ExecuteAsync(sql)` or `await QueryAsync(sql)`. The SQL text must be a constant, for the same reason as in a trigger. Write `await` directly before each call. |
| `ProcedureName` | `string` | |
| The inline functions that the body calls | methods | One method for each function, with the types of its signature. |

`DateTime.UtcNow` and `Guid.NewGuid()` follow the rules of a trigger body, and so does the position of
`await`: each call of `ExecuteAsync` and `QueryAsync` must have its `await` in the same expression.
`CREATE PROCEDURE` refuses a body that drops the task or keeps it in a variable (`CADB0839`). The session accepts
`SELECT`, `INSERT`, `UPDATE` and `DELETE`. A body cannot `CALL` another procedure, execute DDL, or
commit. Its SQL is part of the transaction of the `CALL` (see [The SQL session](#the-sql-session)).

**Who can call it.** The owner of the procedure, superusers, and users with the `EXECUTE` privilege. Another
user gets `CADB0517`. The owner or a superuser gives the privilege:

```sql
GRANT EXECUTE ON PROCEDURE transfer TO teller;
GRANT EXECUTE ON PROCEDURE transfer TO PUBLIC;   -- every user
```

The body then changes the tables with the owner's rights, and the caller needs no grant on them. Grant a
procedure only when its body limits what a caller can do. Give a procedure that other users call an owner
with only the privileges its body needs, not a superuser: `ALTER PROCEDURE … OWNER TO` a dedicated user.
`GRANT EXECUTE … TO PUBLIC` on a procedure that a superuser owns returns a warning. The owner also needs
`EXECUTE` on the inline functions that the body calls. See
[EXECUTE on functions and procedures](sql-authentication.md#execute-on-functions-and-procedures).

**Rights.** The SQL of the body is executed with the rights of the procedure's owner, for all callers.
The author of an inline procedure is not always a superuser. If the caller's rights were used, a `CALL`
by a superuser would execute the author's SQL with superuser rights.

- `current_user()` in the SQL of the body returns the owner.
- The server reads the owner's grants at each `CALL`. A `GRANT` or a `REVOKE` takes effect at the next one.
- When the owner is dropped, the `CALL` returns `CADB0852`, also for a superuser and also when a new user
  has the old name. A superuser gives the procedure a new owner with `ALTER PROCEDURE … OWNER TO`.
- A procedure that was created while authentication was off has no owner. After authentication is turned
  on, only a superuser or a user with `EXECUTE` can call it, and each statement that its body sends through `Sql` returns
  `CADB0852` until a superuser gives it an owner.
- When the owner does not have a privilege that the SQL needs, the `CALL` returns `CADB0517`. The message
  names the procedure and its owner.
- In a new branch, the owner has no grant until one is given. Until then, a `CALL` whose body sends SQL
  returns the same `CADB0517` error for the branch.

`CREATE OR REPLACE PROCEDURE`, `DROP PROCEDURE` and `ALTER PROCEDURE` need the owner or a superuser.
**`OWNER TO` another user needs a superuser.** The body then has that user's rights. Without this rule, an
author could give a body to a superuser and wait until a superuser calls it. A replace by a superuser does
not change the owner.

**Budgets.** One `CALL` has the time, memory and array budgets of one function call, and a `CALL` over a
budget returns `CADB0840`. The time and the memory of the statements that the body sends are not part of
the budget. `statement_timeout_ms` covers the complete `CALL`, its SQL included. All writes of a stopped
`CALL` are discarded.

**Errors.** A body that does not compile is refused at `CREATE PROCEDURE` with `CADB0838`, and a body that
uses something not allowed is refused with `CADB0839`. A `throw` in the body fails the `CALL` with
`CADB0822` and the exception's message. If the body catches the error of its SQL and returns, the `CALL`
fails anyway (`CADB0823`). This includes a SQL text that does not parse and a statement that the session
refuses. With `inline_procedures_enabled` off, `CREATE PROCEDURE` is refused with
`CADB0841`; existing procedures can be called as before. `CREATE [OR REPLACE] PROCEDURE` counts against the
same rate as `CREATE FUNCTION` (see [Compile rate](#compile-rate)).

**In a rolling upgrade.** `CREATE [OR REPLACE] PROCEDURE`, `DROP PROCEDURE` and `ALTER PROCEDURE … OWNER TO`
of an inline procedure are refused with `NodeBuildTooOld` (`CADB0856`) while a node of the cluster runs an older
build without inline procedures. Such a node would stop at the change and apply no later schema change of the
database until it is upgraded. The message names the nodes to upgrade. Upgrade them, then run the statement again.

- In an explicit transaction the statement is checked, and the `COMMIT` is checked again.
- A node that does not answer within 2 seconds is not counted. If it comes back on an older build, it stops at
  the change, and the statement waits for it and fails with a timeout, although the other nodes applied the change.
- The statement returns when every live node applied the change. A `CALL` that starts after that uses the new body
  and the rights of the new owner on every live node.

**Functions that a body calls.** `DROP FUNCTION`, and a `CREATE OR REPLACE FUNCTION` that changes the
types, are refused with `CADB0844` while the body of a procedure calls the function. A call in C# counts, and
a call in the SQL of the body counts too. `CREATE PROCEDURE` finds the names and stores them with the
procedure.

- In C#, the check works on the text of the body, as it does for a trigger: a local variable with the name of
  a function that exists also counts. A parameter with that name does not.
- In SQL, the function can be created after the procedure. The server binds the SQL when the `CALL` executes
  it. A function or an aggregate of an extension, and a table function, count as well: `DROP EXTENSION` is
  refused while the SQL of a procedure calls one (see
  [Installing an extension in a database](#installing-an-extension-in-a-database)).

A replace that changes only the body of the function takes effect at the next `CALL`. A `CALL` uses one
version of the procedure and of the functions that it calls in C#, also when a transaction that changes both
commits at the same time.

**Listing.** `SHOW PROCEDURES` lists the procedures that `CALL` can execute in the current database, in
both forms: `name`, `arguments`, `form` (`csharp` or `extension`), `extension`, `owner`, `generation`,
`source_sha256`, `rule_revision`, `created_at` and `state`. For a procedure of an extension only `name`,
`form` and `extension` have a value. The state is per node, as for
[a function](#in-a-cluster). `SHOW CREATE PROCEDURE name` gives the statement that creates an inline
procedure again. For a procedure of an extension it returns an error that names the extension. Both need
`SELECT` or `CREATE` on the database.

**In a cluster** a procedure has the rules of [a function](#in-a-cluster). The DDL is executed on the
schema leader, the schema log carries the source text, and each node compiles the body at its first `CALL`.

### The SQL session

Statements sent through `context.Sql` are part of the transaction of the statement that called your
code.

- `ExecuteAsync` takes an `INSERT`, `UPDATE` or `DELETE` and returns the number of changed rows.
  `QueryAsync` takes a `SELECT` and returns copies of the rows. You can use the copies after the
  call.
- `QueryAsync` keeps the complete result in memory. A result over `max_buffered_result_rows` or
  `max_buffered_result_bytes` returns `CADB0556`, as it does for a buffered response (see
  [request-resource-limits.md](request-resource-limits.md)). The limit is for one query. Add a `WHERE` clause
  or `LIMIT` to read less.
- DDL and transaction control (`BEGIN`, `COMMIT`, `ROLLBACK`) are refused with `CADB0820`.
- The SQL is executed **with the privileges of the user** whose statement fired the trigger or called
  the procedure. An [inline trigger](#triggers-in-c) and an [inline procedure](#procedures-in-c) are
  different: their SQL uses the owner's rights.
  This means that all users who write a table with a DLL trigger that writes to an audit table need
  `INSERT` on that audit table. Give them `INSERT` only. Do not give `ALL PRIVILEGES`: a user who can
  also `UPDATE` or `DELETE` the audit table can change its history. If the writers must not have even
  `INSERT` there, use an inline trigger, whose owner has the right.
- A placeholder `@name` takes the dictionary entry `name`. The dictionary key can include the `@` or
  leave it out.
- Writes count against the transaction's mutation limit (`max_mutations_per_transaction`), and fire
  the triggers of the tables they write.
- When your code lets an error from the session's SQL escape, the caller gets the original error
  code. For example, a duplicate key is returned as a duplicate-key error.
- **An error from the session ends the calling statement, even if your code catches it.** A failed
  statement in a transaction aborts the transaction, as in PostgreSQL (see
  `transactions-locking-and-isolation.md`, §9.4). That rule covers the session's SQL too: the session
  marks the transaction on each failure of its SQL. A text that does not parse and a statement that the
  session refuses (`CADB0820`) are failures too. This means that a trigger or procedure that
  catches the error and returns fails its statement with `CADB0823` anyway. Later statements on the
  transaction are refused, and its commit rolls it back with `CADB0824`.
- **The calling statement waits for each statement that your code started.** When `FireAsync` or
  `ExecuteAsync` returns, the server waits for the session's statements that are still running before it
  continues. Code that starts a statement and does not await it therefore still has its rows written with
  the calling statement, and an error of that statement fails the calling statement with `CADB0823`.
  Await each statement where you start it: two statements of one session that run at the same time share
  one transaction.
- Byte arrays are copied in both directions. Changing an array that `GetBytes`, a function argument
  or a procedure argument gave you does not change stored data, and the server copies each array you
  pass to it.

## Installing an extension in a database

Loading an extension makes it **available** on a node. Its functions, aggregates, table functions,
triggers and procedures resolve only in a database where it is **installed**.

```sql
CREATE EXTENSION geo;                  -- the highest version this node loads
CREATE EXTENSION geo VERSION '1.2.0';  -- an exact version
ALTER EXTENSION geo UPDATE;            -- move to the highest loaded version
ALTER EXTENSION geo UPDATE TO '1.3.0'; -- or to an exact one
DROP EXTENSION geo;

CREATE EXTENSION IF NOT EXISTS geo;    -- a no-op when geo is installed, at any version
DROP EXTENSION IF EXISTS geo;          -- a no-op when geo is not installed

SELECT distance(a, b) FROM routes;     -- plain name
SELECT geo.distance(a, b) FROM routes; -- qualified with the extension name
```

The three statements are schema DDL. They replicate through the schema log. This means that all
nodes of a cluster change at the same schema version, and the change survives a restart. In cluster
mode the statements are executed on the database's schema leader, the same as trigger DDL. Only a
superuser may run them.

After `CREATE EXTENSION`, every user can call the functions of the extension, and only superusers can `CALL`
its procedures. `GRANT` and `REVOKE EXECUTE ON EXTENSION` change both; see
[EXECUTE on functions and procedures](sql-authentication.md#execute-on-functions-and-procedures).

- **The IF forms.** `CREATE EXTENSION IF NOT EXISTS` is a no-op when the extension is installed. It
  does not change the installed version, even when it names another version; use
  `ALTER EXTENSION ... UPDATE` for that. When the extension is not installed, it acts as
  `CREATE EXTENSION`. `DROP EXTENSION IF EXISTS` is a no-op when the extension is not installed. When
  it is installed, it acts as `DROP EXTENSION`, and dependents block it in the same way (`CADB0833`).
  If the IF clause is omitted, `CREATE EXTENSION` returns `CADB0829` when the extension is installed,
  and `DROP EXTENSION` returns `CADB0830` when it is not installed.

- **One name, one member.** An unqualified name resolves against the built-ins and the extensions
  installed in the current database. An extension cannot shadow a built-in (the node does not boot
  with one that does). `CREATE EXTENSION` returns `CADB0832` for an extension that defines a
  procedure name, or a function, aggregate or table-function name, that another installed extension
  already defines. Two extensions that share a name can both be loaded on a node and installed in
  different databases.
- **Requirements.** `CREATE EXTENSION` returns `CADB0831` while an extension in the manifest's
  `Requires` list is not installed. `DROP EXTENSION` is not allowed while another installed extension
  requires this one.
- **Dependencies.** `DROP EXTENSION` returns `CADB0833` while a column default, a CHECK constraint, a
  view, a materialized view, a trigger or the SQL of an [inline procedure](#procedures-in-c) uses one of the
  extension's members (a view, a materialized view and a procedure can also call its aggregates and table
  functions). The error lists those objects.
  Drop them first; there is no `CASCADE`. `ALTER EXTENSION ... UPDATE` is refused the same way when
  the target version does not define a member that such an object uses.
- **Triggers follow the extension.** A trigger names its extension. The version and the hash are
  stored only in the extension's record. This means that `ALTER EXTENSION ... UPDATE` moves all
  functions, aggregates, table functions, procedures and triggers of the extension to the new build in
  one step. No trigger is dropped or re-created.
- **Caches.** Cached results, bound statements and cached plans are keyed on the database's
  installed extensions. This means that none of them is served after an install, an update or a drop
  changes what a function call means.

### Rolling upgrade

1. Deploy the new file on all nodes next to the old one and add it to `extension_assemblies`. Then
   restart each node in turn. Both versions are now loaded, and databases continue to use the old one.
2. Run `ALTER EXTENSION geo UPDATE TO '2.0.0'` in each database. All nodes switch at the same
   schema version.
3. Later, remove the old file from the configuration and restart the nodes again.

In cluster mode, the node where you run `CREATE EXTENSION` or `ALTER EXTENSION ... UPDATE` first asks
the other nodes in the cluster which builds they loaded. The statement returns `CADB0835` while a node
that answers does not load the target build: the same name, version, SHA-256 and dependency hash. The
error names those nodes. A node that does not answer within 2 seconds is skipped, and the node that
runs the statement logs a warning that names it. If the skipped node comes back and the file is
missing, see the next section. The skip can affect availability on that node but not correctness:
each statement on that node compares the installed build with the build that the node loaded
(`CADB0834`).

If `CREATE EXTENSION geo` omits `VERSION`, it installs the highest version loaded by the node where
the statement is executed. During a rolling upgrade that can be the new version. In scripts, always
write the version.

### A node without the installed build

A node that does not load the installed build of an extension (no file with that name and version,
or a file with another SHA-256) starts normally and serves all statements that do not use the
extension. It logs an error that names the database and the extension when it opens the database.
On that node, a statement that calls one of the extension's functions or procedures, or writes to a
table with one of its triggers, returns `CADB0834`. `SHOW EXTENSIONS` lists the extension with the
status `missing`.

## Deployment

Two configuration lists name the files to load, one for SAFE and one for UNSAFE assemblies.

```yaml
extension_assemblies:          # SAFE: checked before loading
  - /opt/camusdb/extensions/MyCompany.Ext.dll
unsafe_extension_assemblies:   # UNSAFE: loaded without the check
  - /opt/camusdb/extensions/MyCompany.Reviewed.dll
```

The command-line flags are `--extension-assemblies` and `--unsafe-extension-assemblies` (space
separated). See [configuration.md](configuration.md).

- Paths must be **absolute**. A relative path, a missing file, a file that is not a .NET assembly, a
  path listed twice, a file that does not contain a manifest, and two files with the same extension
  name and version each stop the server at startup with a `CADB080x` or `CADB0827` error that names
  the path. A node starts only if it can load all the code it was told to load.
- Both settings are restart-class: the server reads them once, when it starts. To change an
  extension, replace the file and restart the node.
- A private dependency of an UNSAFE extension resolves from the extension's folder (through its
  `.deps.json` when there is one). Each extension loads into a separate load context. This means that
  two extensions can carry different versions of one dependency.
- **All nodes must deploy the same files.** An installed extension records the SHA-256 of its
  assembly and a **dependency hash**. On a node that loads another build of the same version, the
  statements that use the extension return `CADB0834`, and the different code is not executed. This
  covers functions, procedures and triggers alike. To upgrade an extension, follow the
  [rolling upgrade](#rolling-upgrade).
- **The dependency hash.** For an UNSAFE extension, the server hashes all other files in the folder
  of the extension's assembly and in its subfolders when it starts. This includes any file there,
  such as the `.deps.json`, a private assembly or a native library. A file that the extension does
  not load, such as a `.pdb`, counts too. Give each UNSAFE extension a separate folder, and deploy
  that folder as one unit. A SAFE extension cannot load a private file. Its dependency hash is always
  the hash of an empty list. `SHOW EXTENSIONS` shows the value in `dependencies_sha256`.
- **A dependency loads only with the bytes it had at startup.** A dependency loads at its first use.
  At that time the server reads its bytes again, and a file that is new or changed since the start is
  not loaded. The extension then gets a load error. Restart the node to load new files.
- **After a change of dependency files.** An install record made before this check existed pins no
  dependencies. To pin them, or to accept new dependency files with the same version, deploy the
  files on all nodes and restart the nodes. Then run `ALTER EXTENSION name UPDATE TO 'same version'`.
- **The extension folder is as sensitive as the server binary.** Code in it is loaded into the server
  process. Only the operator account may write to it.
- The browser playground does not support extensions.
- The logical dump (`camus-dump` 0.18.0 and later) carries `CREATE EXTENSION name VERSION 'v'` for
  each installed extension, and the `CREATE TRIGGER` statement of each trigger, after the rows. It
  does not carry the DLL files; deploy them before you load the dump. See
  [logical-dump-and-reimport.md](logical-dump-and-reimport.md).

## SAFE and UNSAFE assemblies

A file in `extension_assemblies` is **SAFE**. Before the server loads it, it reads the assembly's
metadata tables, and no extension code is executed at this point. The file is refused when the
metadata contains any of the items below.

- a reference to an assembly outside the allow-list: the contract and the compute-only framework
  facades (`netstandard`, `System.Runtime`, `System.Collections`, `System.Linq`, `System.Memory`,
  `System.Threading`, `System.Text.RegularExpressions`, and a few more);
- a type in `System.Net`, `System.Runtime.Loader`, `System.Runtime.InteropServices`,
  `System.Reflection` (except its attribute types, which all compiled assemblies use),
  `System.IO.MemoryMappedFiles`, `System.IO.Pipes`, `System.IO.IsolatedStorage`, `System.Timers` or
  `Microsoft.Win32`;
- the types `File`, `FileStream`, `Directory`, `FileInfo`, `DirectoryInfo`, `FileSystemInfo`,
  `FileSystemWatcher`, `DriveInfo`, `RandomAccess`, `Process`, `Debugger`, `AppDomain`, `Activator`,
  `Assembly`, `Unsafe`, `ArrayPool<T>`, `Thread`, `ThreadPool`, `System.Threading.Timer`,
  `Parallel` and `TaskFactory`;
- single members of other types, grouped by type.
  - of `Environment`: `Exit`, `FailFast`, `ExitCode` (set), `SetEnvironmentVariable`,
    `GetEnvironmentVariable`, `GetEnvironmentVariables`, `ExpandEnvironmentVariables`,
    `GetCommandLineArgs`, `CommandLine`, `ProcessPath`, `ProcessId`, `MachineName`, `UserName`,
    `UserDomainName`, `CurrentDirectory`, `SystemDirectory`, `GetFolderPath`, `GetLogicalDrives`
    and `StackTrace`;
  - of `Type`: `GetType`, `GetTypeFromProgID`, `GetTypeFromCLSID` and `InvokeMember`;
  - of `Delegate`: `CreateDelegate` and `DynamicInvoke`;
  - `MethodBase.Invoke`, `Task.Run`, `Task.Start`, `Task.Factory`,
    `RuntimeHelpers.GetUninitializedObject`, `GC.Collect`, `GC.TryStartNoGCRegion` and
    `GC.AddMemoryPressure`;
- a P/Invoke declaration (`DllImport`), or code compiled with `/unsafe`.

Each part of these lists blocks a specific risk.

- **Reflection** is banned at the namespace level. With single bans,
  `typeof(string).Module.GetType("System.IO.File")` and a delegate made from the method would
  reach a banned type that the assembly does not reference.
- **The environment and the host names** can hold the deployment's secrets: a function that
  returns an environment variable shows it to any user who can call the function.
- **Threads, the thread pool, timers, `Parallel` and `Task.Run`** start code that continues to run
  after the call. No statement waits for that code, and no cancellation reaches it.
- **`Unsafe`** reads and writes any memory, also in code that is not compiled with `/unsafe`. An
  array given back to the shared `ArrayPool<T>` that the pool did not hand out damages the buffers of
  other requests.

The error lists all findings at once. At run time, the SAFE extension's load context also blocks any
assembly outside the allow-list. This means that a dynamic load cannot go around the check.

A file in `unsafe_extension_assemblies` skips both checks. The server logs a warning for it at
startup, and `SHOW EXTENSIONS` shows its trust as `unsafe`.

**SAFE is a guardrail. It does not isolate the code.** .NET does not provide in-process isolation:
an extension's code shares the server process and the server's rights. The SAFE check catches
accidental use of a dangerous API. It does not stop code that loops forever or allocates unbounded
memory. The lists also cannot name all framework members that reach a file or the network. For
example, a `StreamReader` opened on a path, or an XML reader opened on a URI, passes the check. This
means that a SAFE extension that passes the check is not proven harmless, and a reviewer must read
all of its code. Deploy only code you have reviewed. Your control over which files the server loads
is the real security boundary.

An existing SAFE extension that uses a member that this release bans fails the startup with
`CADB0806`, and the message names the member. Change the code, or move the file to
`unsafe_extension_assemblies` after a review.

## Inline functions

An inline function is a SQL scalar function whose body is C# source text in the statement that
creates it. No file is deployed, and the user who creates it does not have to be a superuser.

```sql
CREATE FUNCTION slugify(s STRING) RETURNS STRING LANGUAGE csharp AS $$
    return s.Trim().ToLowerInvariant().Replace(' ', '-');
$$;

SELECT slugify(title) FROM posts;
DROP FUNCTION slugify;
```

The server compiles the body in memory. It can do that for a user it does not trust because the
check is the opposite of the SAFE check above. The SAFE check blocks a list of dangerous APIs and
allows the rest. That is a guardrail for code an operator reviewed. An inline function body
compiles only if **each** type and member it uses is on a list of allowed ones. In addition, all
loops and recursion in the body are bounded by a time, memory and stack budget.

The feature is off by default. To turn it on, set `inline_functions_enabled: true` on all nodes and
restart them. With the setting off, `CREATE FUNCTION` returns `CADB0841`. Functions that already
exist can be called as before.

### The statements

```
CREATE [OR REPLACE] FUNCTION name ( [parameter TYPE [, ...]] )
    RETURNS TYPE
    [RETURNS NULL ON NULL INPUT | CALLED ON NULL INPUT]
    LANGUAGE csharp
    AS $$ body $$

DROP FUNCTION [IF EXISTS] name
ALTER FUNCTION name OWNER TO user
SHOW FUNCTIONS
SHOW CREATE FUNCTION name
```

- **The name** is a plain identifier, case-insensitive. Functions of all kinds share one name
  space. A name that a built-in function, an aggregate, a table function or a member of a loaded
  extension already uses returns `CADB0842`. There are no overloads: one name, one signature.
- **Types.** A parameter and the result have one of `INT64`, `FLOAT64`, `FLOAT32`, `BOOL`, `STRING`,
  `UUID`, `BYTES`, `DATETIME` and `NUMERIC`, or `ARRAY(E)` of one of them except `BYTES`. The body
  sees them as `long`, `double`, `float`, `bool`, `string`, `Guid`, `byte[]`, `DateTime`, `decimal`
  and `IReadOnlyList<T?>`. An array element is always nullable. Any element of a SQL array can be
  NULL.
- **NULL.** The default is `RETURNS NULL ON NULL INPUT`: a NULL argument makes the result NULL and
  the body does not run. With `CALLED ON NULL INPUT`, each parameter has its nullable type
  (`string?`, `long?`) and the body sees `null`. The result type is always nullable, and
  `return null;` is SQL NULL.
- **The body** is the statements of one C# method. The parameters have the names the statement
  gave them, in the same letter case. These namespaces are imported: `System`,
  `System.Collections.Generic`, `System.Globalization`, `System.Linq`, `System.Text` and
  `System.Text.RegularExpressions`. The language is C# 12.
- **The dollar quote.** The text between `$$` and `$$` is raw: quotes, semicolons and comments in
  it are text. A body that contains `$$` needs a quote with a tag, as in `$fn$ ... $fn$`.
- **`CREATE OR REPLACE`** leaves the function's owner and the objects that call it in place. It
  returns `CADB0844` in two cases.
  - the parameter types or the result type change, while a view, a materialized view, a CHECK
    constraint or the body of an inline trigger or procedure calls the function;
  - the body, a parameter name or the NULL rule changes, while a CHECK constraint calls the
    function.

  The second rule exists because the owner of a function needs no right on the table. If the rule
  did not exist, the owner could replace the body with `return true;` and turn off the table's
  constraint. The rows already stored were checked against the old body only. To change such a function,
  drop the constraint, replace the function, and add the constraint again: the add checks the stored
  rows against the new body. A replace with the same text is not a change and passes. Views and
  materialized views see a new body at their next evaluation.
- **`DROP FUNCTION`** returns an error while a view, a materialized view, a CHECK constraint or the body of
  an inline trigger or procedure calls the function (`CADB0844`). A column default is not in that list. An inline
  function is deterministic. This means that the default is computed once when the table is
  created, and the table stores that value.

An exception from the body fails the statement with `CADB0809` and the exception's message, as for
an extension function. A compiler error fails `CREATE FUNCTION` with `CADB0838` and the compiler's
messages, with the line and the column in the body.

### What a body can use

A body can use local variables, loops, `if` and `switch`, pattern matching, lambdas and local
functions, `try`/`catch`/`finally`, `throw`, `checked`, string interpolation, tuples, arrays and
collection expressions. It can also use the types in this table, and no others.

| Area | Types |
| --- | --- |
| Values | `bool`, the integer types, `char`, `float`, `double`, `decimal`, `string`, `Guid`, `DateTime`, `TimeSpan`, `DateOnly`, `TimeOnly`, `DayOfWeek`, `Nullable<T>`, tuples, `Math`, `MathF`, `Convert`, `BitConverter` |
| Text | `StringBuilder`, `StringComparison`, `StringComparer.Ordinal` and `OrdinalIgnoreCase`, `CultureInfo.InvariantCulture`, `Regex` and its match types |
| Collections | arrays, `List<T>`, `Dictionary<K,V>`, `HashSet<T>`, `SortedDictionary<K,V>`, `SortedSet<T>`, `Queue<T>`, `Stack<T>`, and LINQ (`Enumerable`) |
| Delegates | `Func<...>`, `Action<...>`, `Predicate<T>` |
| Exceptions | `Exception`, `ArgumentException`, `ArgumentNullException`, `ArgumentOutOfRangeException`, `InvalidOperationException`, `FormatException`, `OverflowException`, `DivideByZeroException`, `KeyNotFoundException`, `IndexOutOfRangeException`, `NullReferenceException`, `RegexMatchTimeoutException`: construction, `Message`, and `catch` |

A type or a member that is not on the list is refused with `CADB0839`, and the message names each
one with its position in the body. The list is the rule: a member that a newer .NET adds is refused
until a server release adds it.

### What a body cannot use, and why

| Refused | Why |
| --- | --- |
| Files, the network, processes, the environment, threads, tasks, `Type` and all of reflection, `Span<T>`, pointers, `unsafe`, `stackalloc`, attributes, `extern` | A body gets its arguments and no other input. `typeof` and `GetType()` are refused because they lead to reflection, which reaches all other APIs. |
| `DateTime.Now`, `UtcNow`, `Today`, `Random`, `Guid.NewGuid`, `GetHashCode`, `Environment`, `DateTime.Parse`, `ToLocalTime`, the `z` and `U` date formats | The result of a function depends on its arguments only. This means that all nodes compute the same value. The hash of a string changes between processes, and the last three read the time zone of the machine. |
| `new string(c, n)`, `PadLeft`, `PadRight`, `string.Format`, a capacity argument (`new List<int>(n)`), `Enumerable.Range` and `Repeat`, `Array.Resize`, a `ToString` format that is not a constant | Each makes memory that the size of the arguments does not bound. In .NET, a format precision can be as large as 999,999,999, which is a 1 GB string. A constant format of at most 64 characters with a precision of at most 2 digits is allowed, and an interpolation alignment of at most 1,024. |
| `await`, `async`, `yield`, `lock`, `using`, `goto` and labels | A body executes on one thread from start to end. A jump would make a loop that no budget check sees. |
| Query expressions (`from x in xs select ...`) | Use the method form, `xs.Where(...).Select(...)`. |
| Keeping a lazy sequence: `var q = xs.Where(...)`, or an `IEnumerable<T>` parameter of a local function | A loop that wraps a stored sequence again and again builds a chain deeper than the stack. End the expression with `ToList()` or `ToArray()`. A LINQ chain in one expression is allowed. |
| `object` as an element or a type argument (`List<object>`, `object[]`, a tuple with an `object`) | A value nested in a value to any depth overflows the stack when the framework prints or compares it. |
| A cast to an interface (`(IList<int>)x`, `x as IEnumerable<int>`), generic local functions, `const string`, anonymous types, ranges (`a..b`) and `^n` | Each is a way around one of the rules above, or needs a compiler helper that is not allowed. |
| `ex.ToString()`, an exception in a string, an exception in a list | The text of an exception contains the server's stack. Read `ex.Message`. |
| A comparison written in the body: `xs.Sort((a, b) => ...)`, `Array.Sort(xs, (a, b) => ...)`, `Comparison<T>`, `Comparer<T>.Create(...)` | A sort of .NET catches an error of the comparison and raises another one. When the comparison calls back into the body, a recursion through the sort overflows the stack on its way out. No budget check is made there. Order with `OrderBy` and a key (`xs.OrderBy(x => x.Length).ThenBy(x => x)`), or pass a comparer of the framework: `StringComparer.Ordinal`, `Comparer<T>.Default`. |
| A `Regex` with no match timeout | Use the constructor and the static methods that take a `matchTimeout`. The server limits the timeout to the time the call has left. The result of `Matches` can be read with `foreach` only. |
| A type of more than 256 type names or more than 32 levels (`Dictionary<string, List<long>>` is 4 names and 3 levels), a value type larger than 1,024 bytes (a tuple of more than 128 numbers) | A value tuple lives on the stack. `var t1 = (n, n); var t2 = (t1, t1);` and thirteen more lines make a local of half a megabyte. The method that contains it overflows the stack when it is entered, before any budget check can happen. A type nested a thousand levels deep does the same in the framework's `Equals` and `ToString`. Keep large or deep data in a list, an array or a dictionary. |
| A method, lambda or local function that works with more than 32 KiB of values at one time | The estimate counts each local and each operation that makes a value larger than a register: 1,000 `decimal` operations, or 4,000 `long` locals, in one body. Move a part of the work to a local function, which has a separate frame. |
| Lambdas nested more than four levels deep in calls, or hundreds of lambdas nested two or three levels deep | The compiler binds a lambda once for each overload of the method it is given to, and a lambda nested in it once for each of those: `xs.Sum(a => xs.Sum(b => xs.Sum(c => ...)))` costs about seven times more with each level, and ten levels hold a compile thread for hours. A local function is bound one time wherever it is called from. To nest, use a local function such as `long Inner(long a) => xs.Sum(b => ...)`. |
| An inferred type that can grow with each line or each call: `var t2 = (t1, t1)` thirty times, `xs.Select(a => (a, a)).Select(b => (b, b))` thirty times, `ToDictionary(k => d, v => d)` of a dictionary thirty times | The compiler walks a type element by element, and such a type has billions of elements. The server bounds the size of each inferred type from the syntax before it compiles, with a generous limit that real code does not reach; a body that reaches it gets the remedy in the message: write the type of the local or of the lambda parameter. |

`sb.Append($"...")` is not allowed. It binds to an overload that takes a string handler. Write
`sb.Append(x)` for each part, or build the text first: `string text = $"..."; sb.Append(text);`.

### Budgets

A call that goes over a budget fails its statement with `CADB0840`. The node goes on.

| Budget | Setting | Default |
| --- | --- | --- |
| Time of one call | `inline_function_call_timeout_ms` | 1000 |
| Managed memory one call allocates | `inline_function_allocation_limit_bytes` | 16777216 (16 MiB) |
| Elements of one array made with `new T[n]` | `inline_function_array_limit` | 1048576 |
| Depth of the body's own calls | none: the free stack of the thread | |
| Time of the whole statement | `statement_timeout_ms` | 0 (no limit) |

**A budget covers one call. `statement_timeout_ms` covers the statement.** `SELECT f(x) FROM big_table`
calls `f` once for each row, and each call gets the full budget. This means that the call budgets
alone do not bound the statement. If each call is within its budget, the statement takes as long as
the size of the table requires. `statement_timeout_ms` bounds it (see
[request-resource-limits.md](request-resource-limits.md#statement-timeout)). A statement, a read or a
write, that has not finished at that limit returns `CADB0562`. None of the writes of a stopped
statement persist.

- A call gets at most the time that is left before the statement's deadline. It stops at the statement's
  deadline with `CADB0562`, even if its call budget has time left. A trigger fire does the
  same, and the time its SQL takes does not move the deadline.
- The SQL that a trigger executes is part of the statement that fired it and has the same deadline.
- Schema DDL is not bounded by the setting, except `CREATE TABLE … AS`.

The setting is off by default, as in PostgreSQL. A limit would make long statements that work today
fail. On a node where the users who may create a function are not trusted with its CPU, you should
set it. Give `CREATE` on a database only to users who may use that much of the node for that long.

The server compiles a check into the start of each loop body, lambda, local function, `catch`
block and `finally` block. An endless loop ends at the time limit. An endless recursion returns
`CADB0840` before the stack overflows. The same code in an extension DLL would end the server
process. A `catch` in the body cannot catch these errors.

After a budget stops a call, the `finally` blocks of the body are skipped. The call fails. This
means that no code reads what such a block would write. The same is true for a trigger body: the fire fails its statement,
and a `finally` block that sets a column of `NEW` does not run.

The checks happen between two framework calls. A single call (a sort, a `Replace`) finishes before
the next check, which is why the allowed members are the ones whose cost the size of their inputs
bounds. For memory, run the server with a heap hard limit (`DOTNET_GCHeapHardLimit` or
`DOTNET_GCHeapHardLimitPercent`, see [configuration.md](configuration.md#memory-proportional-cache-defaults)):
under it, a call that asks for too much gets a catchable error and `CADB0840`. The operating
system then does not have to stop the process.

The limits of the compiler are `inline_function_source_limit_bytes` (64 KiB for one body),
`inline_function_compile_timeout_ms` (10 s), `inline_function_compile_concurrency` (2 compiles at a
time on a node) and `max_inline_functions_per_database` (256 functions, and as many procedures). A body may be nested at most 128
levels deep. A compile that goes over a limit fails its statement.

A compile that runs out of time is a failure that can pass: a busy host can cause it with any body. This
applies to a compile that waited too long for a slot, to one that stopped at its time limit, and to one
that did not stop. For 30 seconds, each statement on that node that fires the trigger, or calls the
function or the procedure, returns `CADB0845`. The first statement after that compiles the body again. No
restart and no change of the trigger is necessary. A body that runs out of time on each try must be made
simpler. All other compile failures stay until the owner replaces the body.

The compiler checks its time limit between its stages. For this reason, the server does not rely
on the limit alone. The two shapes of body that make a compiler work for hours (lambdas nested
in calls of overloaded methods, and inferred types that double with each step) are refused from the
syntax, before the compiler sees them (see the table above). Each compile has a dedicated
thread, with a stack large enough for the deepest type a body of the largest size can make. The
statement stops waiting at the time limit and returns `CADB0838`. A compile that does not stop even
then uses its compile slot until it ends. It is counted and logged with the function's name and
source hash. While it runs, the node does not start a second compile of the same source: a statement that
needs one fails at once, and the node tries again after 30 seconds. This means that one slow body occupies
one slot however often it is used, and that slow bodies together occupy at most
`inline_function_compile_concurrency` cores.

### Compile rate

These limits bound one compile. `max_inline_definitions_per_user_per_minute` (60) bounds how often one
user starts them. It counts the statements that compile C# on the node that executes them:
`CREATE [OR REPLACE] FUNCTION`, `CREATE [OR REPLACE] PROCEDURE` and `CREATE TRIGGER ... LANGUAGE csharp`.
Each of them compiles the body there. Each node then compiles a new or replaced function, procedure or
trigger again at its next call or fire. Without this limit, a loop of `CREATE OR REPLACE FUNCTION`, or of
`DROP FUNCTION` and `CREATE FUNCTION`, would occupy the compile slots of all nodes and change the
schema for as long as the loop continued.

- A user can run that many such statements at once, and then one every `60 / value` seconds.
  The statement past the limit returns `CADB0848` before it compiles, and the message says when the
  next one can run.
- A statement counts when it reaches the compile, whether or not the body compiles: a body that
  returns `CADB0838` used the same compile. A statement refused before the compile, for a missing
  privilege, a name that is taken or a type that is not accepted, does not count.
- Functions, procedures and triggers share one count. Alternating them does not increase the rate.
- Superusers are not limited, and with authentication off nobody is: a superuser, and with
  authentication off any client, can already drop the database. Load a dump with many functions as
  a superuser, or raise the setting while it loads.
- The count is kept on each node, by user id. `CREATE FUNCTION` is executed on the schema leader of
  its database. A user who creates functions in databases with different schema leaders has a count
  on each of those nodes. A change of schema leader starts a new count.
- It is a runtime cluster setting: `SET CLUSTER SETTING max_inline_definitions_per_user_per_minute = 120`
  applies to the next statement. `0` or less disables it.


### Deterministic by construction

An inline function cannot be volatile, and for this reason it does not take a volatility flag. A
view, a materialized view or a CHECK constraint can call it. A column default that calls it is
stored as a constant. The result cache can store the result of a query that calls it. The caches hold no result of an older
body: a replace or a drop changes the stamp they key on.

Text is formatted and parsed with the invariant culture on all nodes, whatever the culture of the
process. A `DateTime` that the body builds carries no time zone. It is stored digit for digit as UTC.

Two things depend on the host. For this reason, run all nodes of a cluster on the same server
build, with the same globalization mode (the server image uses the invariant mode).

- a comparison that follows the culture, such as `s.CompareTo(t)`, `list.Sort()` on strings and
  `StartsWith` with no `StringComparison`. Pass `StringComparison.Ordinal` for an order that is the
  same everywhere.
- the last bit of a `Math` function such as `Sin` or `Pow`, which follows the platform's math
  library, as it does for the built-in functions.

### Privileges and ownership

- `CREATE FUNCTION` needs the `CREATE` privilege on the database (`GRANT CREATE ON db.* TO user`;
  `ALL PRIVILEGES` on the database includes it), or a superuser.
- The user who creates a function owns it. `CREATE OR REPLACE`, `DROP FUNCTION` and
  `ALTER FUNCTION ... OWNER TO` need the owner or a superuser. A replace changes the meaning of
  each view and CHECK that calls the function. This means that a grant is not enough. When the owner's account is
  dropped, only a superuser can change the function.
- A function does not run with its owner's rights. It reads no table and no setting. For this reason, any
  user who can run a statement can call a function in it by default. To limit a function, its owner or a
  superuser runs `REVOKE EXECUTE ON FUNCTION name FROM PUBLIC`, and then grants `EXECUTE` to users; see
  [EXECUTE on functions and procedures](sql-authentication.md#execute-on-functions-and-procedures).
- `EXECUTE` does not hide the body. A user with `SELECT` on the database can read it with
  `SHOW CREATE FUNCTION`.
- `SHOW FUNCTIONS` and `SHOW CREATE FUNCTION` need `SELECT` or `CREATE` on the database.
- **Do not put a secret in a body.** The source text of an inline function, trigger or procedure is
  stored in the schema and written to the logical dump. `SHOW CREATE FUNCTION`, `SHOW CREATE TRIGGER` and
  `SHOW CREATE PROCEDURE` show it to all users with `SELECT` on the database. A key, a salt or a password in a body
  is visible to all of them.

### In a cluster

`CREATE FUNCTION` is executed on the schema leader of the database. That node compiles the body to
check it. The schema log carries the **source text** and its hash. Compiled code is not sent. Each
node, the proposing node too, compiles a function at its **first call** and caches the code in
memory. A node compiles a function only if it calls that function. Two functions with the same source and
signature share one compiled unit.

`SHOW FUNCTIONS` lists the functions of the current database: `name`, `arguments`, `returns`,
`null_input`, `language`, `owner`, `generation` (how many times the function was replaced),
`source_sha256`, `rule_revision` and `state`. The state is per node: `not compiled`, `compiled`, or
`failed:` with the reason. A row with the state `unloading` is the code of a dropped or replaced
function that a running statement is using. The row goes away when that statement ends.

If a node cannot compile a function, the statements that call it on that node return `CADB0845`.
The other nodes are not affected. This can happen in a rolling upgrade, when a function uses a member that the
older build does not allow yet. Upgrade all nodes before you create functions that need the new
build, or replace the function. Each function record stores the revision of the rules it was
accepted under. If the compile ran out of time, the node compiles the function again by itself after
30 seconds (see [Budgets](#budgets)).

Rule revision 3 removed `Comparison<T>` and `Comparer<T>.Create`. A function or a trigger that was
created under an earlier revision and that defines a comparison in its body returns `CADB0845` on a
node of this build, until its owner replaces the body.

`SHOW CREATE FUNCTION name` returns the statement that creates the function again, with a tagged
dollar quote when the body needs one. Use it to copy a function to another database. A logical dump
carries the functions and their owners the same way; see
[logical-dump-and-reimport.md](logical-dump-and-reimport.md).

**Memory.** A loaded function takes about 5 to 10 KB on a node. The code of a dropped or replaced
function leaves the process when the last statement that uses it ends. The compiler has separate
caches of a fixed size. A node that compiled many different functions uses up to about 45 MB for
them, and no more after that.

### Not in this version

Overloads, default parameter values, aggregate and table-valued inline functions, a call from the
body to SQL or to another SQL function, `DATE` and `JSONB` parameters, text encodings
(`Encoding.UTF8`), and the cancellation of a running call by `CANCEL QUERY` (the time limit ends
it).

## Transactions, retries and side effects

- What your code writes **through `context.Sql`** is part of the statement's transaction. It commits
  with the statement and rolls back with it, exactly once in effect.
- The server can run a statement **more than once**. In autocommit mode a serializable conflict
  replays the statement from a new transaction, and a schema change in progress can make a
  transaction retry. A statement is retried in the same transaction only if the failed attempt
  made no writes. Once a statement or its triggers wrote, the retry starts from a new transaction
  (`CADB0504`). Each failed attempt rolls back its in-database effects. This means that they occur
  once. Any
  effect **outside the database** (a network call, a file, a log line, a counter in memory) occurs
  **at least once**. Make such effects idempotent, or do them after the transaction commits.
- A trigger or procedure error in an explicit transaction (`BEGIN … COMMIT`) rolls back the
  transaction, as any statement error does. There are no savepoints.

## Limits and guardrails

- **Nesting.** Triggers and procedures can nest — a trigger's SQL can fire another trigger — up to 16
  levels. Deeper nesting, for example a trigger that writes to the table it is defined on, fails the
  statement with `CADB0819`.
- **Mutation limit.** Trigger and procedure writes count against `max_mutations_per_transaction`. The
  rows an AFTER trigger waits for are bounded by the same limit.
- **Cancellation is cooperative.** The contexts carry a `CancellationToken`. A statement that writes
  cannot be cancelled once it starts writing. For this reason, the token does not fire in this
  version. Your code should observe it anyway.
- **Runaway code in an extension cannot be stopped.** A loop that does not return blocks its statement
  forever, and a stack overflow ends the server process. Neither can be caught. An
  [inline function](#inline-functions) is different: the server compiles budget checks into its
  body.
- **Not supported in this version:** window functions, `DISTINCT` in an aggregate call, table
  functions with more than one column, and the distributed partial aggregation of an extension
  aggregate.

## Observability

`SHOW EXTENSIONS` lists the builds the node loaded, one row per build: `name` and `version` (from
the manifest), `status`, `path`, `sha256`, `trust` (`safe` or `unsafe`), `requires`, the
comma-separated `functions`, `triggers`, `procedures`, `aggregates` and `table_functions` it
registered, and `signatures`: the SQL signature of each function, aggregate and table function,
joined by `; ` (for example `split_words(STRING) -> SETOF STRING` and
`sum_list(ARRAY(INT64)) -> INT64`; an optional parameter is in brackets), and `dependencies_sha256`,
the [dependency hash](#deployment) (NULL for a `missing` row whose record predates the hash). When the statement is executed in a
database, `status` is `installed` for the build that database uses and `available` for the others.
A row with status `missing` (and no path or trust) shows an extension the database installed
that this node does not load. A node that loads no extensions returns no rows in a database that
has installed none. The statement is node-local (compare the `sha256` and
`dependencies_sha256` columns across nodes to find a node with another build) and requires a
superuser.

The triggers of a table are part of its schema record. The server also logs each loaded extension
and its members at startup.

## Error codes

| Code | Meaning |
| --- | --- |
| `CADB0800` | An extension path is relative or listed twice (startup) |
| `CADB0801` | An extension file does not exist (startup) |
| `CADB0802` | An extension file is not a loadable .NET assembly (startup) |
| `CADB0803` | An extension was built against a newer contract than the server's (startup) |
| `CADB0804` | Two extension files declare the same extension name and version (startup) |
| `CADB0805` | A function, aggregate or table-function name collides with a built-in, or one extension defines a name twice (startup) |
| `CADB0806` | A SAFE extension failed the SAFE check; the message lists all findings (startup) |
| `CADB0807` | A SAFE extension tried to load an assembly outside the allow-list (run time) |
| `CADB0808` | An extension member has a shape the server cannot bind (startup) |
| `CADB0809` | An extension function, aggregate or table function threw (HTTP 400) |
| `CADB0810` | A NUMERIC value does not fit a `decimal`, or the reverse (HTTP 400) |
| `CADB0811` | `CREATE TRIGGER` named a type that no installed extension defines (HTTP 400) |
| `CADB0812` | `CREATE TRIGGER` named a type that two installed extensions define (HTTP 400) |
| `CADB0813` | `CREATE TRIGGER` named a type that is not a trigger (HTTP 400) |
| `CADB0814` | The table already has a trigger with that name (HTTP 409) |
| `CADB0815` | `DROP TRIGGER` named a trigger the table does not have (HTTP 404) |
| `CADB0816` | The target of `CREATE TRIGGER` is a view or a materialized view (HTTP 400) |
| `CADB0817` | The installed version of a trigger's extension does not define its type (HTTP 503) |
| `CADB0818` | A trigger threw; the writes of the statement are discarded (HTTP 400) |
| `CADB0819` | Triggers and procedures nested more than 16 levels (HTTP 400) |
| `CADB0820` | The SQL session refused a statement that is not SELECT, INSERT, UPDATE or DELETE (HTTP 400) |
| `CADB0821` | `CALL`, `DROP PROCEDURE`, `ALTER PROCEDURE` or `SHOW CREATE PROCEDURE` named a procedure the database does not have: no `CREATE PROCEDURE` and no installed extension defined it (HTTP 404) |
| `CADB0822` | A procedure threw; everything the `CALL` wrote rolls back (HTTP 400) |
| `CADB0823` | A trigger or procedure caught an error from its own SQL and returned; the statement fails (HTTP 400) |
| `CADB0824` | A commit of a transaction in which an extension's SQL failed; roll it back (HTTP 409) |
| `CADB0825` | A BEFORE trigger's SQL changed a row that its statement already read and has not finished writing (HTTP 409) |
| `CADB0826` | The rows kept for AFTER triggers exceed `spill_threshold_bytes` (HTTP 400) |
| `CADB0827` | An extension assembly has no manifest, or an invalid one (startup) |
| `CADB0828` | `CREATE` or `ALTER EXTENSION` named an extension or a version this node does not load (HTTP 400) |
| `CADB0829` | The extension is already installed in the database (HTTP 409) |
| `CADB0830` | The extension is not installed in the database, or `CREATE TRIGGER` named a type of an extension that is loaded but not installed (HTTP 404) |
| `CADB0831` | An extension the manifest requires is not installed (HTTP 400) |
| `CADB0832` | Another installed extension defines one of the extension's procedure, function, aggregate or table-function names (HTTP 409) |
| `CADB0833` | Objects depend on the extension, or on a member the target version lacks; the message lists them (HTTP 409) |
| `CADB0834` | The database installed an extension build that this node does not load (HTTP 503) |
| `CADB0835` | A live node does not load the target build of `CREATE` or `ALTER EXTENSION` (HTTP 409) |
| `CADB0836` | A typed trigger's row class does not fit the table; the message lists all problems (HTTP 400) |
| `CADB0838` | The body of an inline function, trigger or procedure does not compile, or the compile ran out of time; the message lists the compiler's errors (HTTP 400) |
| `CADB0839` | The body or the signature of an inline function, trigger or procedure uses something that is not allowed there; the message lists all findings (HTTP 400) |
| `CADB0840` | A call of an inline function or procedure, or a fire of an inline trigger, went over its time, memory, array or stack budget (HTTP 400) |
| `CADB0841` | `CREATE FUNCTION` while `inline_functions_enabled` is off, `CREATE TRIGGER ... LANGUAGE csharp` while `inline_triggers_enabled` is off, `CREATE PROCEDURE` while `inline_procedures_enabled` is off, or any of them on a build with no compiler (HTTP 400) |
| `CADB0842` | The function exists, or another function, procedure, aggregate, table function or extension member has the name (HTTP 409) |
| `CADB0843` | `DROP FUNCTION`, `ALTER FUNCTION` or `SHOW CREATE FUNCTION` named a function the database does not have (HTTP 404) |
| `CADB0844` | A view, a materialized view, a CHECK constraint, or the body of an inline trigger or procedure calls the function, or a CHECK constraint calls a function whose body a replace changes; the message lists them (HTTP 409) |
| `CADB0845` | This node could not compile an inline function or procedure that a statement called, or an inline trigger that a statement fired (HTTP 503) |
| `CADB0846` | An inline trigger runs its SQL as its owner, and the owner no longer exists, or the trigger has no owner because it was created while authentication was off (HTTP 403) |
| `CADB0848` | A user ran more `CREATE [OR REPLACE] FUNCTION`, `CREATE [OR REPLACE] PROCEDURE` and `CREATE TRIGGER ... LANGUAGE csharp` statements than `max_inline_definitions_per_user_per_minute` allows; the message says when the next one can run (HTTP 429) |
| `CADB0851` | The procedure exists, or a function, an aggregate, a table function or an extension member has the name (HTTP 409) |
| `CADB0852` | An inline procedure runs its SQL as its owner, and the owner no longer exists, or the procedure has no owner because it was created while authentication was off (HTTP 403) |
| `CADB0856` | A change of an inline procedure, or a `GRANT` or `REVOKE EXECUTE` for `PUBLIC`, while a node runs an older build that cannot apply it; the message names the nodes (HTTP 409) |
