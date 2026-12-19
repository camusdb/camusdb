# Date patterns: `to_char`, `to_timestamp`, `to_date`, `date_format`, `str_to_date`

These functions format a `date` or `datetime` value as text with a pattern, and read text back to a
value with a pattern. A pattern can be written in either of two pattern languages.

- **PostgreSQL template patterns**, for example `'YYYY-MM-DD HH24:MI:SS'`.
- **MySQL `%` specifiers**, for example `'%Y-%m-%d %H:%i:%s'`.

Both languages compile to the same fields. This means that a field formats and parses the same way in both.

| Function | Result | Pattern language |
|----------|--------|------------------|
| `to_char(temporal, pattern [, zone])` | `string` | PostgreSQL |
| `to_timestamp(text, pattern)` | `datetime` | PostgreSQL |
| `to_date(text, pattern)` | `date` | PostgreSQL |
| `date_format(temporal, pattern)` | `string` | MySQL |
| `str_to_date(text, pattern)` | `datetime` | MySQL |

Two one-argument forms have a different meaning from the pattern forms.

- `to_date(x)` is the cast to `date`, the same as `CAST(x AS date)`.
- `to_timestamp(seconds)` is the PostgreSQL spelling of `from_unixtime(seconds)`.

A `temporal` argument is a `date`, a `datetime`, or a string in one of the [datetime text](data-types.md#datetime-text) forms that `CAST` accepts. A string with no zone is UTC. This is the same rule as the other date functions. A `NULL` argument gives `NULL`.

```sql
SELECT to_char(created, 'FMDay, DD Mon YYYY HH12:MI AM') FROM events;
-- Sunday, 16 Jun 2024 10:30 AM

INSERT INTO imports (id, day) VALUES (1, to_date('03/15/2026', 'MM/DD/YYYY'));

SELECT date_format(created, '%W %M %e, %Y') FROM events;
-- Sunday June 16, 2024

SELECT * FROM events WHERE created >= str_to_date('June 17, 2024', '%M %e, %Y');
```

## Rules for all patterns

- **All values are UTC**, except for `to_char` with a zone argument. If no zone is given, the time zone
  fields print `UTC` and `+00`.
- **`to_char` takes an optional time zone.** `to_char(x, pattern, zone)` prints the clock of that
  zone at the instant `x`. `TZ` prints the zone abbreviation in force then, as the IANA database spells
  it (`EST`, `EDT`, `IST`, or `-05` for a zone that lacks a letter abbreviation). `OF` prints the offset
  as PostgreSQL does: the sign and two hour digits, then `:MM` when the offset has minutes (`-05`,
  `+05:30`). `FMOF` drops the zero padding of the hours only (`-5`, `+5:30`, and `+0` for UTC).
  `TZH` prints the sign and two hour digits of the offset, and `TZM` its two minute digits. The zone names and the rules are those of the other date functions; see
  [Time zones](data-types.md#time-zones). `date_format` takes no zone.
- **Names are English only.** Month and day names do not change with the server culture, and there
  is no locale setting. The `TM` prefix prints the English names.
- **The functions are deterministic.** They are not volatile. This means that you can use them in
  a `CHECK` constraint, a column `DEFAULT` or a view body.
- **The year range is 1-9999.** A value outside this range is an error. It does not wrap.
- **The fraction has six digits.** No field prints or reads the seventh fraction digit (100 ns) of a
  `datetime`. `to_char` drops that digit.
- **Each pattern compiles once.** The compiled form of each distinct pattern text is stored in a
  small cache. A literal pattern does not compile again for each row.

## PostgreSQL template patterns

A keyword is case-sensitive, as in PostgreSQL. Each numeric field has an upper-case and a lower-case
spelling (`YYYY` and `yyyy`). Each name field has three spellings, and the spelling sets the case of
the printed name.

| Pattern | Format output | Notes |
|---------|---------------|-------|
| `YYYY` | year, 4 digits (`0099`, `2026`) | |
| `YYY`, `YY`, `Y` | last 3, 2 or 1 digits of the year | Parse: the nearest year to 2020 (see below) |
| `Y,YYY` | year with a comma, `2,026` | Parse: one digit, a comma and three digits |
| `CC` | century, `01`-`100`; century 21 is the years 2001-2100 | Parse: completes a `YY` or `Y` year (see below) |
| `IYYY` | ISO-8601 year, 4 digits | |
| `IYY`, `IY`, `I` | last 3, 2 or 1 digits of the ISO-8601 year | Parse: the nearest year to 2020 |
| `J` | Julian day number; `2451545` is 2000-01-01 | Parse: gives the whole date |
| `MM` | month, `01`-`12` | |
| `RM`, `rm` | month in Roman numerals, `III`, `iii`, padded with blanks to 4 characters | Parse: any case |
| `Mon`, `MON`, `mon` | `Mar`, `MAR`, `mar` | |
| `Month`, `MONTH`, `month` | `March`, `MARCH`, `march`, padded with blanks to 9 characters | |
| `DD` | day of the month, `01`-`31` | |
| `DDD` | day of the year, `001`-`366` | |
| `IDDD` | day of the ISO-8601 year, `001`-`371`; day 1 is the Monday of ISO week 1 | |
| `D` | day of the week, `1` = Sunday ... `7` = Saturday | |
| `ID` | ISO day of the week, `1` = Monday ... `7` = Sunday | |
| `Dy`, `DY`, `dy` | `Sun`, `SUN`, `sun` | |
| `Day`, `DAY`, `day` | `Sunday`, `SUNDAY`, `sunday`, padded with blanks to 9 characters | |
| `WW` | week of the year, `01`-`53`; week 1 is January 1-7 | |
| `W` | week of the month, `1`-`5`; week 1 is days 1-7 | |
| `IW` | ISO-8601 week, `01`-`53` | |
| `Q` | quarter, `1`-`4` | |
| `HH`, `HH12` | hour, `01`-`12` | |
| `HH24` | hour, `00`-`23` | |
| `MI` | minute, `00`-`59` | |
| `SS` | second, `00`-`59` | |
| `SSSS`, `SSSSS` | seconds past midnight, `0`-`86399` | |
| `MS` | fraction of the second in milliseconds, `000`-`999` | |
| `US` | fraction of the second in microseconds, `000000`-`999999` | |
| `FF1` ... `FF6` | the first 1 to 6 digits of the fraction of the second, cut and not rounded | `FF3` prints what `MS` prints, and `FF6` what `US` prints |
| `AM`, `PM`, `am`, `pm` | `AM` or `PM` from the hour; the case follows the pattern | `AM` and `PM` are the same field |
| `A.M.`, `P.M.`, `a.m.`, `p.m.` | `A.M.` or `P.M.` from the hour | `A.M.` and `P.M.` are the same field |
| `AD`, `BC`, `ad`, `bc` | `AD` or `ad`. Every CamusDB year is AD, and both spellings print the era of the date | Parse: a BC era is an error |
| `A.D.`, `B.C.`, `a.d.`, `b.c.` | `A.D.` or `a.d.` | Parse: a BC era is an error |
| `TZ`, `tz` | `UTC`, `utc`; with a zone, the zone abbreviation | Parse: `UTC` only |
| `OF`, `of` | `+00`; with a zone, the offset (`-05`, `+05:30`) | Parse: `+00` only |
| `TZH`, `tzh` | sign and hours of the offset, `+00`; with a zone, `-05` or `+05` | Parse: `+00` only |
| `TZM`, `tzm` | minutes of the offset, `00`; with a zone, `30` for `+05:30` | Parse: `00` only |
| `FX`, `fx` | nothing | Parse: the spaces after it must match exactly (see below) |
| `FM` prefix | turns off the zero and blank padding of the next field only | `FMMM` prints `3`; `FMMonth` prints `March` |
| `TM` prefix | prints the month or day name of the next field with no blank padding | `TMMonth` prints `March`. No effect on other fields: `TMMM` prints `03`. `FM` and `TM` can both prefix one field, in either order |
| `"text"` | the text as written | Use `\"` for a double quote |

`FM` has no effect on `Y,YYY`, `J`, `W`, `SSSS`, `FF1`-`FF6`, `TZH` and `TZM`, as in PostgreSQL.

A prefix with no keyword after it is dropped: `'TM-YYYY'` prints `-2026`. Any other character prints
as written. A letter can start a keyword or a prefix, as in PostgreSQL, so a word in a pattern can
print a field. `'Week W'` prints `3eek 3`, and `'DD of MM'` prints `15 +00 03`. For this reason,
you should put letters in double quotes. For example, write `'"Week" W'`, and
`'YYYY-MM-DD"T"HH24:MI:SS'` for the ISO-8601 form.

`TH`, `th` or `SP` right after a field is an error (`CADB0400`). PostgreSQL reads `TH` and `th` there
as an ordinal suffix (`DDTH` prints `15TH`), and `SP` as spell mode, which it ignores. CamusDB supports
neither suffix. The unquoted ISO-8601 pattern `'YYYY-MM-DDTHH24:MI:SS'` is an error for this reason:
PostgreSQL reads `DDTH` and prints `H24` as text. Put the `T` in double quotes. In other places, such
as after a space, the letters print as written.

## MySQL specifiers

| Specifier | Format output | Notes |
|-----------|---------------|-------|
| `%Y` | year, 4 digits | |
| `%y` | year, 2 digits | Parse: 00-69 is 2000-2069, 70-99 is 1970-1999 |
| `%m` | month, `01`-`12` | |
| `%c` | month, `1`-`12` | |
| `%d` | day of the month, `01`-`31` | |
| `%e` | day of the month, `1`-`31` | |
| `%H` | hour, `00`-`23` | |
| `%h`, `%I` | hour, `01`-`12` | |
| `%i` | minute, `00`-`59` | |
| `%s`, `%S` | second, `00`-`59` | |
| `%f` | fraction of the second in microseconds, `000000`-`999999` | |
| `%p` | `AM` or `PM` | |
| `%M` | month name, `January`-`December` | |
| `%b` | month name, 3 letters, `Jan`-`Dec` | |
| `%W` | day name, `Sunday`-`Saturday` | |
| `%a` | day name, 3 letters, `Sun`-`Sat` | |
| `%j` | day of the year, `001`-`366` | |
| `%u` | week, `00`-`53`; weeks start on Monday, the same as `WEEK(x, 1)` | Days before week 1 are week 0 |
| `%v` | ISO-8601 week, `01`-`53`, the same as `WEEK(x, 3)` | |
| `%%` | `%` | |

Any other specifier is an error. MySQL prints the letter instead, which hides a mistake in the pattern.

## How a parse works

`to_timestamp`, `to_date` and `str_to_date` read the text strictly. Text that does not match the
pattern gives an `InvalidInput` error. The error message quotes the text and the pattern, and it
gives the reason. A date that does not exist, such as February 30, gives this message.

```text
Function 'to_date' could not parse '02/30/2026' with pattern 'MM/DD/YYYY': day 30 is out of range for February 2026, which has 28 days
```

A parse follows these rules.

1. A numeric field reads from 1 digit up to its full width. So `3/5/2026` matches `MM/DD/YYYY`,
   and `20260315` matches `YYYYMMDD`. `Y,YYY` reads one digit, a comma and exactly three digits.
2. A fraction field reads the digits after the decimal point. `MS` reads `5` as 500 ms, and `US`
   or `%f` reads `5` as 500000 µs. `FF1` to `FF6` read up to 1 to 6 digits in the same way.
3. A name field matches English names in any case. `Mar`, `MAR` and `mar` all match `Mon`. `RM`
   matches a Roman numeral month in any case, and `AM`, `A.M.`, `AD` and `A.D.` match their text
   in any case.
4. A run of spaces in the pattern matches a run of one or more spaces in the text. So the blank
   padding that `Month` and `Day` print reads back.
5. Any other character in the pattern, and quoted text, must match the text exactly.
6. All of the text must match. An extra character after the end of the pattern is an error.
7. Each field must be in range. For example, `MM` is 1-12, `HH24` is 0-23, and `SS` is 0-59.
8. The pattern must have a year field. A CamusDB date must have a year.
9. A missing month or day is 1. A missing hour, minute, second or fraction is 0.
10. Two fields that give the same value must agree. For example, `MM` and `Mon` must name the
    same month.

A parse builds the date from one of these sets of fields.

- the year, the month and the day;
- the year and `DDD` or `%j` (day of the year), when the pattern has neither a month nor a day;
- `J` (Julian day), which gives the year, the month and the day;
- the ISO year (`IYYY`, `IYY`, `IY`, `I`), `IW` and `ID` (ISO week and ISO day). A missing `IW` is
  week 1, and a missing `ID` is Monday;
- the ISO year and `IDDD` (day of the ISO year). An `IW` or `ID` in the same pattern must agree.

A pattern with an ISO year must not also have a Gregorian date field (`YYYY`, `MM`, `DD`, `DDD`, `J`).

Some fields only repeat what the date already tells. The parse checks each of these fields against the
result.

- `D`, `ID`, `Dy`, `Day`, `%W`, `%a`, `Q`, `WW`, `W`, `IW`, `%u` and `%v`;
- `DDD` / `%j`, when the pattern also has a month or a day;
- `IDDD`, when the pattern has a Gregorian year;
- `CC`, when the pattern has a 3-digit or 4-digit year field (`YYY`, `YYYY`, `Y,YYY`, `IYY`, `IYYY`)
  or `J`.

A mismatch is an error. The text then names two different dates.

The clock fields have separate rules.

- With a 12-hour field (`HH`, `HH12`, `%h`, `%I`), `AM` / `PM` sets the half of the day. If
  `AM` / `PM` is missing, the hour is AM. This means that `12` is midnight.
- `AM` / `PM` with no 12-hour field is an error.
- When a pattern has both a 12-hour and a 24-hour field, they must give the same hour.
- `A.M.` / `P.M.` follow the same rules as `AM` / `PM`.
- `SSSS` gives the hour, the minute and the second. An `HH`, `MI` or `SS` field in the same pattern
  must agree with it.
- The fraction fields (`MS`, `US`, `FF1`-`FF6`) must agree to the digits they share, and the field
  with the most digits gives the fraction. `to_char` prints `020` and `020000` for 20 ms, and that
  text reads back as 20 ms.
- `TZ` reads `UTC`, `OF` reads `+00`, `TZH` reads `+00` and `TZM` reads `00`. `FMOF` also reads
  `+0`. Any other time zone is an error.
- `AD` and `A.D.` read the era. A BC era is an error, because a CamusDB year is 1-9999.

`to_date` reads and checks the time fields, and then returns the date only.

### Two-digit and three-digit years

`YYY`, `YY` and `Y` (and `%y`) give the nearest year to 2020. This is the PostgreSQL rule.

| Value read | Year |
|------------|------|
| 0-69 | 2000-2069 |
| 70-99 | 1970-1999 |
| 100-519 | 2100-2519 |
| 520-999 | 1520-1999 |

`YYYY` and `%Y` read the year as written. So `26` with `YYYY` is the year 26.

`CC` replaces this rule. A `YY` or `Y` year is then a year of that century, as in PostgreSQL. Century
21 is the years 2001-2100, so `CC` 21 with `YY` 26 is 2026, and with `YY` 00 it is 2100. `CC` 19 with
`YY` 26 is 1826. `CC` with no year field gives the first year of the century: `21` is 2001.

### Fixed format (`FX`)

`FX` prints nothing. In a parse, it makes the fields after it fixed.

- A run of spaces in the pattern matches the same number of spaces. Without `FX`, it matches one or
  more.
- A padded name (`Month`, `Day`) or `RM` must have all of its padding, as `to_char` prints it.
  `'FXFMMonth YYYY'` reads a name with no padding.

```sql
SELECT to_date('2026-03-15', 'FXYYYY-MM-DD');      -- 2026-03-15
SELECT to_date('2026-03-15  08', 'FXYYYY-MM-DD HH24');  -- error: two spaces
```

## Result types

`str_to_date` always returns `datetime`. MySQL returns a `date` or a `datetime`, and the pattern
decides which one. The CamusDB result type comes from the argument types only. The pattern text does not
change it.

A comparison of a `date` with a `datetime` reads the date as midnight UTC (see
[Data Types](data-types.md#comparing-dates-datetimes-and-strings)). To compare the day of the result of
`str_to_date` with a `date` column, cast the result to `date`.

```sql
SELECT * FROM events WHERE day = CAST(str_to_date('June 17, 2024', '%M %e, %Y') AS date);
```

You can also use `to_date(text, pattern)`, which returns `date`.

## Differences from PostgreSQL

- **Separators.** PostgreSQL lets any separator in the pattern match any separator in the text,
  and it skips extra spaces. CamusDB requires the same character. Only a run of spaces matches a
  run of spaces of a different length.
- **Quoted text.** PostgreSQL skips the same number of characters and does not check them. CamusDB requires
  the same text.
- **Extra text.** PostgreSQL ignores some characters after the end of the pattern. CamusDB gives an
  error.
- **Checked fields.** PostgreSQL ignores `D`, `Dy`, `Day` and `Q` in a parse, and it uses `WW` and
  `W` to find a date. CamusDB checks each of these fields against the date. `WW` and `W` do not set
  the date.
- **ISO fields in a Gregorian pattern.** PostgreSQL gives an error for `IW`, `ID` or `IDDD` with
  `YYYY`, `MM` or `DD`. CamusDB checks them against the date.
- **`CC` with a whole year.** PostgreSQL ignores `CC` when the pattern has `YYY`, `YYYY` or
  `Y,YYY`. CamusDB requires it to agree with the year.
- **`J` with other date fields.** PostgreSQL lets `J` replace the year, and `MM` and `DD` replace the
  month and day of `J`. CamusDB requires them to agree.
- **`SSSS` with `HH`, `MI` or `SS`.** PostgreSQL lets these fields replace parts of `SSSS`. CamusDB
  requires them to agree.
- **No year.** PostgreSQL gives a date in the year 1 BC when the pattern lacks a year field.
  CamusDB gives an error. A CamusDB date cannot be in that year.
- **Fraction fields together.** PostgreSQL adds `MS` and `US`. CamusDB requires `MS`, `US` and
  `FF1`-`FF6` to agree. This means that the text that `to_char` prints reads back.
- **`AM` / `PM` with `HH24`.** PostgreSQL ignores the meridian. CamusDB gives an error.
- **Time zone fields in a parse.** PostgreSQL applies the offset that `TZH`, `TZM` and `OF` read.
  CamusDB reads only `UTC`, `+00` and `00`.
- **BC.** PostgreSQL reads a BC era as a year before 1 AD. CamusDB gives an error.
- **`FX`.** After `FX`, PostgreSQL lets a separator match any one character, and it does not require
  the padding of a name. CamusDB requires the same character and all of the padding. Both apply `FX`
  from its position in the pattern, although the PostgreSQL documentation asks for it first.
- **Empty pattern.** PostgreSQL `to_char(x, '')` gives `NULL`. CamusDB gives an empty string.
- **`TM` names.** PostgreSQL's `TM` prints the names of the `lc_time` locale. CamusDB has no locale
  setting, so `TM` prints the English names. The result is the same as PostgreSQL with an English
  `lc_time`.
- **Two prefixes.** PostgreSQL applies one prefix to a field, so `FMTMMonth` does not print a month
  name there. CamusDB applies both prefixes.
- **`TH` and `SP` suffixes.** PostgreSQL prints an ordinal suffix for `TH` or `th` right after a
  field, and it ignores `SP` there. CamusDB gives an error for each.
- **Not supported.** Number formatting (`to_char(123, '999')`).

## Differences from MySQL

- **Unknown specifiers.** MySQL prints the letter. CamusDB gives an error.
- **Strict parse.** MySQL returns a value for some text that does not match the pattern, and it can give a
  zero date (`0000-00-00`). CamusDB gives an error for each mismatch, and it requires a year.
- **Checked fields.** MySQL does not check `%W`, `%a`, `%u` and `%v` against a year-month-day
  date. CamusDB checks each of them against the date.
- **Result type.** `str_to_date` always returns `datetime`.
- **Names do not pad.** `%M` and `%W` print the name with no blank padding, as in MySQL.
- **Not supported.** `%D`, `%k`, `%l`, `%r`, `%T`, `%U`, `%V`, `%w`, `%X`, `%x`.
