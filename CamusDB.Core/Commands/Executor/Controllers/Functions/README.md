# Functions

Scalar function registry and evaluation engine used during query projection and filtering.

`ScalarFunctionRegistry` holds a case-insensitive map from function name to `ScalarFunctionDescriptor`. `ScalarFunctionEvaluator` resolves a function call AST node against the registry and invokes the matching implementation.

Built-in function groups. Each lowercase name in the second column is a registered name or alias; `TestFunctionsReadme` fails if one of them does not resolve in `ScalarFunctionRegistry.CreateDefault()`.

| File | Functions |
|------|-----------|
| `MathScalarFunctions` | `abs`, `ceil` / `ceiling`, `floor`, `round`, `trunc`, `sqrt`, `pow` / `power`, `mod`, `sign`, `random` |
| `TrigonometricScalarFunctions` | `sin`, `cos`, `tan`, `cot`, `asin`, `acos`, `atan`, `atan2`, `sind`, `cosd`, `tand`, `cotd`, `asind`, `acosd`, `atand`, `atan2d`, `radians`, `degrees`, `pi` — the PostgreSQL forms; the names that end in d take or return degrees and are exact at the common angles; an infinite angle and an inverse sine or cosine argument outside [-1, 1] are errors |
| `StringScalarFunctions` | `length`, `lower`, `upper`, `trim`, `ltrim`, `rtrim`, `substring`, `strpos`, `replace`, `contains`, `starts_with`, `ends_with`, `concat` — `length`, `substring`, the trims, `strpos` and the three predicates also take bytes; `POSITION(x IN y)` parses to `strpos(y, x)` (`PositionCall`) |
| `HashScalarFunctions` | `md5`, `sha1`, `sha256`, `sha512` — lowercase hex digest of a string (UTF-8) or bytes value; not for security. `digest`, `hmac` — the digest or HMAC as bytes; `crc32` |
| `BytesScalarFunctions` | `encode`, `decode`, `hex`, `unhex`, `to_base64`, `from_base64`, `convert_to`, `convert_from`, `get_byte`, `set_byte`, `get_bit`, `set_bit`, `bit_length`, `bit_count`, `gen_random_bytes` — see `docs/bytes-functions.md` |
| `ClockScalarFunctions` | `current_timestamp` / `now` / `localtimestamp` / `transaction_timestamp`, `current_date`, `statement_timestamp`, `clock_timestamp` / `sysdate` — the parser also reads `CURRENT_TIMESTAMP`, `LOCALTIMESTAMP` and `CURRENT_DATE` without parentheses (`ClockCall`) |
| `DateTimeScalarFunctions` | `date_part`, `date_trunc`, `date_add`, `date_diff`, `unix_timestamp`, `unix_timestamp_ms`, `from_unixtime` |
| `IntervalScalarFunctions` | `age`, `make_interval`, `justify_days`, `justify_hours`, `justify_interval`, `date_bin` — the PostgreSQL interval functions; `EXTRACT` from an interval is in `date_part` |
| `DateConstructorScalarFunctions` | `make_date`, `make_timestamp`, `makedate`, `last_day` — build a date or a datetime from its parts; an invalid part is an error that names the part |
| `DateTimeScalarFunctions` (MySQL shortcuts) | `year`, `month`, `day` / `dayofmonth`, `hour`, `minute`, `second`, `quarter`, `week`, `dayofweek`, `weekday`, `dayofyear`, `dayname`, `monthname` |
| `DateTimeScalarFunctions` (SQL standard) | `EXTRACT(field FROM x)` — the parser turns it into a call to `extract`, an alias of `date_part` |
| `DatePatternScalarFunctions` | `to_char`, `to_timestamp`, `date_format`, `str_to_date` — format and strictly parse a date with a pattern (`DatePattern`); the two-argument `to_date(text, pattern)` is registered with the casts |
| `CastScalarFunctions` | `CAST(x AS type)` and `x::type` (grammar forms); `to_string`, `to_int64`, `to_float64`, `to_float32`, `to_bool`, `to_date` (one argument; two arguments parse with a pattern), `to_datetime`, `to_bytes`, `to_id` / `str_id` |
| `IdScalarFunctions` | `gen_id` — generates a new ObjectId |
| `UuidScalarFunctions` | `gen_uuid_v4`, `gen_uuid_v7` |
| `NullScalarFunctions` | `coalesce`, `ifnull` / `nvl`, `nullif` |
| `ExtremumScalarFunctions` | `greatest`, `least` — the largest or smallest argument, with NULL arguments left out (PostgreSQL rule; MySQL returns NULL for any NULL argument); the result has the common type of the arguments, as for `coalesce` |
| `JsonScalarFunctions` | `json_valid`, `json_type`, `json_extract`, `json_value`, `json_contains`, `json_array_length` |
| `RegexScalarFunctions` | `regexp_like`, `regexp_match`, `regexp_matches`, `regexp_replace`, `regexp_count`, `regexp_instr`, `regexp_substr`, `regexp_split_to_array`, `regexp_split_to_table` |
| `VectorScalarFunctions` | `vector_dims`, `octet_length`, `l2_distance`, `inner_product`, `cosine_distance` |
| `SequenceScalarFunctions` | `nextval`, `currval`, `lastval`, `setval` |
| `SessionScalarFunctions` | `current_database`, `current_user`, `current_role`, `is_superuser` — the session the statement runs in |
| `ArrayScalarFunctions` | `cardinality`, `array_length`, `array_contains` — an array read as a whole, for length and membership checks |
| `QuantifierScalarFunctions` | `any`, `some`, `all` — stubs that reject a call; the parser rewrites `x = ANY (a)` and `x <> ALL (a)` before evaluation |

The date units (`'week'`, `'quarter'`, `'dow'`, `'epoch'`, ...) and the functions that accept each one are listed in `docs/data-types.md`, section "Temporal functions". The pattern tokens of `to_char` / `date_format` and the parse rules are in `docs/date-patterns.md`.

## Table functions

A function that returns rows, not one value, is a table function. It is valid only as a relation in `FROM`, and it is not in the scalar registry above: `TableFunctionRegistry` resolves it. `generate_series` (`GenerateSeriesTableFunction`) is one; it hands a call with a datetime, date or interval argument to its timestamp variant (`GenerateSeriesTimestampTableFunction`) through `TableFunction.ForArgumentTypes`, and the binder declares the column with that variant's type. A `TableFunction` yields its output lazily and must be pure, because the join leaf scanner streams it and generates it again when a join reads it again. A scalar name in `FROM`, or a table function in the select list, is an error that says so. See `docs/set-returning-functions.md`.

`ScalarFunctionDescriptor` carries the function name(s), arity constraints, and the delegate that implements the function.
`ScalarFunctionArguments` is the helper that evaluates argument expressions before passing them to the function delegate.

A function whose result comes from the session rather than from its arguments sets `SessionEvaluator` instead of relying on `Evaluator`, and reads the session snapshot the SQL entry points place in the statement's parameters. Such a function is also marked volatile so a query naming it bypasses the shared result cache, and `IsSessionScoped` keeps it from being accepted where a value must be replayed without a session (a column `DEFAULT`, a stored `CHECK`).
