/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>a IS DISTINCT FROM b</c> compares with NULL as a value, as in PostgreSQL: two NULLs are not distinct,
/// a NULL and a value are distinct, and two values are distinct when <c>a &lt;&gt; b</c>. The result is never
/// NULL. <c>a IS NOT DISTINCT FROM b</c> is its negation.
///
/// <para>Each case runs the operator through one path of the engine: the row filter, the projection, the
/// grouped and HAVING evaluators, a join condition, a subquery, a CHECK constraint, a stored view, an
/// expression index, UPDATE and DELETE, LATERAL, and EXPLAIN. The table <c>p</c> holds each pair of a NULL and
/// a value, so each case shows the rows where the operator differs from <c>&lt;&gt;</c>. The expected results
/// follow the PostgreSQL rule; they were not measured on PostgreSQL.</para>
/// </summary>
[TestFixture]
public sealed class TestIsDistinctFrom : BaseTest
{
    private sealed record Db(string Name, DatabaseDescriptor Database, CommandExecutor Executor);

    // a IS DISTINCT FROM b, by id: 1 false, 2 true, 3 true, 4 true, 5 false. a <> b: 1 false, 2 true, else NULL.
    private async Task<Db> SetupAsync()
    {
        (string name, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        Db db = new(name, database, executor);

        await Ddl(db, "CREATE TABLE p (id INT64 PRIMARY KEY, a INT64, b INT64, g STRING)");
        await Ddl(db, "CREATE TABLE q (id INT64 PRIMARY KEY, a INT64)");

        await Dml(db, "INSERT INTO p (id, a, b, g) VALUES (1, 10, 10, 'x'), (2, 10, 20, 'x'), (3, NULL, 10, 'y'), (4, 10, NULL, 'y'), (5, NULL, NULL, 'z')");
        await Dml(db, "INSERT INTO q (id, a) VALUES (1, 10), (2, NULL)");

        return db;
    }

    // ─── Values ───────────────────────────────────────────────────────────────

    [Test]
    public async Task LiteralsAndNulls()
    {
        Db db = await SetupAsync();

        await ExpectValues(db,
            "SELECT 1 IS DISTINCT FROM 2, 1 IS DISTINCT FROM 1, NULL IS DISTINCT FROM NULL, 1 IS DISTINCT FROM NULL, NULL IS DISTINCT FROM 1",
            "true|false|false|true|true");

        await ExpectValues(db,
            "SELECT 1 IS NOT DISTINCT FROM 2, 1 IS NOT DISTINCT FROM 1, NULL IS NOT DISTINCT FROM NULL, 1 IS NOT DISTINCT FROM NULL, NULL IS NOT DISTINCT FROM 1",
            "false|true|true|false|false");

        // The cases where a comparison gives NULL.
        await ExpectValues(db, "SELECT NULL <> NULL, 1 <> NULL", "NULL|NULL");
    }

    [Test]
    public async Task DeclaredTypeIsBool_AlsoWithNoRow()
    {
        Db db = await SetupAsync();

        (IReadOnlyList<DerivedColumnSchema> schema, List<string> rows) = await Query(db,
            "SELECT a IS DISTINCT FROM b AS d, a IS NOT DISTINCT FROM b AS n FROM p WHERE FALSE");

        CollectionAssert.AreEqual(new[] { "d", "n" }, schema.Select(column => column.Name).ToArray());
        CollectionAssert.AreEqual(new[] { ColumnType.Bool, ColumnType.Bool }, schema.Select(column => column.Type).ToArray());
        Assert.That(rows, Is.Empty);
    }

    [Test]
    public async Task ProjectionOfEachRow()
    {
        Db db = await SetupAsync();

        await Expect(db, "SELECT id, a IS DISTINCT FROM b AS d, a IS NOT DISTINCT FROM b AS n, a <> b AS ne FROM p ORDER BY id",
            ["id", "d", "n", "ne"],
            "1|false|true|false", "2|true|false|true", "3|true|false|NULL", "4|true|false|NULL", "5|false|true|NULL");
    }

    [Test]
    public async Task ValuesCompareAsNotEqualsDoes()
    {
        Db db = await SetupAsync();

        // An integer and a float compare as numbers; a string against a date compares as a date.
        await ExpectValues(db,
            "SELECT 1 IS DISTINCT FROM 1.0, 2 IS DISTINCT FROM 2.5, CAST('2020-01-01' AS DATE) IS DISTINCT FROM '2020-01-01'",
            "false|true|false");

        await ExpectValues(db, "SELECT 'a' IS DISTINCT FROM 'a', 'a' IS DISTINCT FROM 'b', TRUE IS NOT DISTINCT FROM TRUE", "false|true|true");
        await ExpectValues(db, "SELECT ARRAY[1, 2] IS DISTINCT FROM ARRAY[1, 2], ARRAY[1, 2] IS DISTINCT FROM ARRAY[2, 1]", "false|true");
    }

    [Test]
    public async Task PairWithNoComparisonRule_IsRefusedAsForNotEquals()
    {
        Db db = await SetupAsync();

        string code = await ErrorCode(db, "SELECT 1 <> 'a'");

        await ExpectError(db, "SELECT 1 IS DISTINCT FROM 'a'", code, "IS DISTINCT FROM");
        await ExpectError(db, "SELECT 1 IS NOT DISTINCT FROM 'a'", code, "IS DISTINCT FROM");

        // Refused from the column types, before any row is read.
        Assert.AreEqual(code, await ErrorCode(db, "SELECT id FROM p WHERE FALSE AND a <> 'x'"));
        await ExpectError(db, "SELECT id FROM p WHERE FALSE AND a IS DISTINCT FROM 'x'", code, "IS DISTINCT FROM");

        // A NULL operand fits every type.
        await ExpectValues(db, "SELECT NULL IS DISTINCT FROM 'a', 1 IS DISTINCT FROM NULL", "true|true");
    }

    // ─── Filters ──────────────────────────────────────────────────────────────

    [Test]
    public async Task WhereTreatsNullAsAValue()
    {
        Db db = await SetupAsync();

        await ExpectIds(db, "SELECT id FROM p WHERE a IS DISTINCT FROM b ORDER BY id", "2", "3", "4");
        await ExpectIds(db, "SELECT id FROM p WHERE a IS NOT DISTINCT FROM b ORDER BY id", "1", "5");
        await ExpectIds(db, "SELECT id FROM p WHERE NOT (a IS DISTINCT FROM b) ORDER BY id", "1", "5");
        await ExpectIds(db, "SELECT id FROM p WHERE NOT a IS NOT DISTINCT FROM b ORDER BY id", "2", "3", "4");

        // <> drops each row with a NULL operand.
        await ExpectIds(db, "SELECT id FROM p WHERE a <> b ORDER BY id", "2");
        await ExpectIds(db, "SELECT id FROM p WHERE NOT (a <> b) ORDER BY id", "1");
    }

    [Test]
    public async Task ColumnAgainstNullLiteralAndParameter()
    {
        Db db = await SetupAsync();

        await ExpectIds(db, "SELECT id FROM p WHERE a IS NOT DISTINCT FROM NULL ORDER BY id", "3", "5");
        await ExpectIds(db, "SELECT id FROM p WHERE a IS DISTINCT FROM NULL ORDER BY id", "1", "2", "4");

        foreach ((ColumnValue value, string[] ids) in new[]
                 {
                     (ColumnValue.Null, new[] { "3", "5" }),
                     (new ColumnValue(ColumnType.Integer64, 10L), new[] { "1", "2", "4" }),
                     (new ColumnValue(ColumnType.Integer64, 99L), new string[0]),
                 })
        {
            (_, List<string> rows) = await Query(db, "SELECT id FROM p WHERE a IS NOT DISTINCT FROM @v ORDER BY id",
                new() { { "@v", value } });

            CollectionAssert.AreEqual(ids, rows, value.Type.ToString());
        }
    }

    [Test]
    public async Task UpdateAndDelete()
    {
        Db db = await SetupAsync();

        await Dml(db, "UPDATE p SET g = 'n' WHERE a IS NOT DISTINCT FROM NULL");
        await Dml(db, "DELETE FROM p WHERE a IS DISTINCT FROM b AND g = 'n'");

        // Row 3 (NULL, 10) is distinct and is deleted; row 5 (NULL, NULL) is not.
        await Expect(db, "SELECT id, g FROM p ORDER BY id", ["id", "g"], "1|x", "2|x", "4|y", "5|n");
    }

    // ─── Groups ───────────────────────────────────────────────────────────────

    [Test]
    public async Task OverAggregatesInSelectAndHaving()
    {
        Db db = await SetupAsync();

        // MAX of the group z is NULL on both sides.
        await Expect(db, "SELECT g, MAX(a) IS NOT DISTINCT FROM MAX(b) AS same FROM p GROUP BY g ORDER BY g",
            ["g", "same"], "x|false", "y|true", "z|true");

        await ExpectIds(db, "SELECT g FROM p GROUP BY g HAVING MAX(a) IS DISTINCT FROM NULL ORDER BY g", "x", "y");
        await ExpectIds(db, "SELECT g FROM p GROUP BY g HAVING MIN(b) IS NOT DISTINCT FROM 10 ORDER BY g", "x", "y");
        await ExpectIds(db, "SELECT g FROM p GROUP BY g HAVING NOT (MIN(b) IS NOT DISTINCT FROM 10) ORDER BY g", "z");
    }

    [Test]
    public async Task GroupByTheOperatorAndOverAGroupKey()
    {
        Db db = await SetupAsync();

        await Expect(db, "SELECT a IS DISTINCT FROM b AS d, COUNT(*) AS n FROM p GROUP BY a IS DISTINCT FROM b ORDER BY d",
            ["d", "n"], "false|2", "true|3");

        // An expression over the group key a; the NULL group is distinct from 10.
        await Expect(db, "SELECT a, a IS DISTINCT FROM 10 AS d FROM p GROUP BY a ORDER BY d",
            ["a", "d"], "10|false", "NULL|true");
    }

    // ─── Joins and subqueries ─────────────────────────────────────────────────

    [Test]
    public async Task JoinConditionMatchesNullToNull()
    {
        Db db = await SetupAsync();

        await Expect(db, "SELECT p.id, q.id FROM p JOIN q ON p.a IS NOT DISTINCT FROM q.a ORDER BY p.id, q.id",
            ["id", "id"], "1|1", "2|1", "3|2", "4|1", "5|2");

        await Expect(db, "SELECT p.id, q.id FROM p LEFT JOIN q ON p.a IS NOT DISTINCT FROM q.a AND q.id = 2 ORDER BY p.id",
            ["id", "id"], "1|NULL", "2|NULL", "3|2", "4|NULL", "5|2");

        // = matches no NULL.
        await Expect(db, "SELECT p.id, q.id FROM p JOIN q ON p.a = q.a ORDER BY p.id",
            ["id", "id"], "1|1", "2|1", "4|1");
    }

    [Test]
    public async Task ScalarAndCorrelatedSubqueries()
    {
        Db db = await SetupAsync();

        await ExpectIds(db, "SELECT id FROM p WHERE a IS NOT DISTINCT FROM (SELECT a FROM q WHERE id = 2) ORDER BY id", "3", "5");
        await ExpectIds(db, "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM q WHERE q.a IS NOT DISTINCT FROM p.b) ORDER BY id", "1", "3", "4", "5");
        await ExpectIds(db, "SELECT id FROM p WHERE NOT EXISTS (SELECT 1 FROM q WHERE q.a IS NOT DISTINCT FROM p.b) ORDER BY id", "2");
    }

    [Test]
    public async Task InsideCaseFunctionLateralAndDerivedTable()
    {
        Db db = await SetupAsync();

        await Expect(db, "SELECT id, CASE WHEN a IS DISTINCT FROM b THEN 'changed' ELSE 'same' END AS c FROM p ORDER BY id",
            ["id", "c"], "1|same", "2|changed", "3|changed", "4|changed", "5|same");

        await Expect(db, "SELECT id, COALESCE(a IS NOT DISTINCT FROM b, FALSE) AS c FROM p WHERE id IN (1, 3) ORDER BY id",
            ["id", "c"], "1|true", "3|false");

        await Expect(db, "SELECT p.id, s.d FROM p, LATERAL (SELECT p.a IS DISTINCT FROM p.b AS d) s ORDER BY p.id",
            ["id", "d"], "1|false", "2|true", "3|true", "4|true", "5|false");

        await Expect(db, "SELECT d, COUNT(*) AS n FROM (SELECT a IS DISTINCT FROM b AS d FROM p) s GROUP BY d ORDER BY d",
            ["d", "n"], "false|2", "true|3");
    }

    // ─── Stored definitions ───────────────────────────────────────────────────

    [Test]
    public async Task CheckConstraintRefusesTwoNulls()
    {
        Db db = await SetupAsync();

        await Ddl(db, "CREATE TABLE c (id INT64 PRIMARY KEY, a INT64, b INT64, CHECK (a IS DISTINCT FROM b))");
        await Ddl(db, "CREATE TABLE c2 (id INT64 PRIMARY KEY, a INT64, CHECK (a IS NOT DISTINCT FROM 1))");

        // The condition is never NULL, so two NULLs make it FALSE, and a FALSE condition refuses the row.
        await ExpectDmlError(db, "INSERT INTO c (id, a, b) VALUES (1, NULL, NULL)", CamusDBErrorCodes.CheckConstraintViolation);
        await ExpectDmlError(db, "INSERT INTO c (id, a, b) VALUES (3, 1, 1)", CamusDBErrorCodes.CheckConstraintViolation);
        await Dml(db, "INSERT INTO c (id, a, b) VALUES (2, NULL, 1), (4, 1, 2)");
        await ExpectIds(db, "SELECT id FROM c ORDER BY id", "2", "4");

        await ExpectDmlError(db, "INSERT INTO c2 (id, a) VALUES (1, NULL)", CamusDBErrorCodes.CheckConstraintViolation);
        await Dml(db, "INSERT INTO c2 (id, a) VALUES (2, 1)");
        await ExpectIds(db, "SELECT id FROM c2 ORDER BY id", "2");

        // The stored text writes the operator out; IS NOT DISTINCT FROM is NOT over it.
        StringAssert.Contains("a IS DISTINCT FROM b", await ShowCreateTable(db, "c"));
        StringAssert.Contains("NOT (a IS DISTINCT FROM 1)", await ShowCreateTable(db, "c2"));
    }

    [Test]
    public async Task ViewBodyKeepsTheOperator()
    {
        Db db = await SetupAsync();

        await Ddl(db, "CREATE VIEW same_ab AS SELECT id FROM p WHERE a IS NOT DISTINCT FROM b");
        await Ddl(db, "CREATE VIEW flags AS SELECT id, a IS DISTINCT FROM b AS d FROM p");

        await ExpectIds(db, "SELECT id FROM same_ab ORDER BY id", "1", "5");
        await Expect(db, "SELECT id, d FROM flags WHERE d ORDER BY id", ["id", "d"], "2|true", "3|true", "4|true");
    }

    /// <summary>
    /// The reads go through the index, so each result shows the index entries that the writes left, and
    /// the plan check fails if the planner stops reading the index.
    /// </summary>
    [Test]
    public async Task ExpressionIndexOverTheOperator_StaysCorrectThroughWrites()
    {
        Db db = await SetupAsync();

        await Ddl(db, "CREATE INDEX p_changed ON p ((a IS DISTINCT FROM b))");

        const string Changed = "SELECT id FROM p@{FORCE_INDEX=p_changed} WHERE (a IS DISTINCT FROM b) = TRUE ORDER BY id";
        const string Same = "SELECT id FROM p@{FORCE_INDEX=p_changed} WHERE (a IS DISTINCT FROM b) = FALSE ORDER BY id";

        StringAssert.Contains("p_changed", await ScanDetail(db, Changed));
        await ExpectIds(db, Changed, "2", "3", "4");

        await Dml(db, "UPDATE p SET b = 11 WHERE id = 1");
        await Dml(db, "UPDATE p SET b = NULL WHERE id = 3");
        await Dml(db, "INSERT INTO p (id, a, b, g) VALUES (6, NULL, NULL, 'w')");
        await Dml(db, "DELETE FROM p WHERE id = 2");

        await ExpectIds(db, Changed, "1", "4");
        await ExpectIds(db, Same, "3", "5", "6");
    }

    /// <summary>
    /// A CHECK, a view body and an index key are stored as text and parsed again when the database opens,
    /// so each one must read the same after a close and reopen.
    /// </summary>
    [Test]
    public async Task StoredDefinitionsSurviveAReopen()
    {
        Db db = await SetupAsync();

        await Ddl(db, "CREATE TABLE c (id INT64 PRIMARY KEY, a INT64, b INT64, CHECK (a IS DISTINCT FROM b), CHECK (a IS NOT DISTINCT FROM 1 OR id > 100))");
        await Ddl(db, "CREATE VIEW same_ab AS SELECT id FROM p WHERE a IS NOT DISTINCT FROM b");
        await Ddl(db, "CREATE INDEX p_changed ON p ((a IS DISTINCT FROM b))");

        await db.Executor.CloseDatabase(new CloseDatabaseTicket(db.Name));
        Db reopened = db with { Database = await db.Executor.OpenDatabase(db.Name) };

        await ExpectDmlError(reopened, "INSERT INTO c (id, a, b) VALUES (101, NULL, NULL)", CamusDBErrorCodes.CheckConstraintViolation);
        await ExpectDmlError(reopened, "INSERT INTO c (id, a, b) VALUES (2, NULL, 5)", CamusDBErrorCodes.CheckConstraintViolation);
        await Dml(reopened, "INSERT INTO c (id, a, b) VALUES (1, 1, NULL), (102, NULL, 5)");
        await ExpectIds(reopened, "SELECT id FROM c ORDER BY id", "1", "102");

        await ExpectIds(reopened, "SELECT id FROM same_ab ORDER BY id", "1", "5");

        StringAssert.Contains("p_changed", await ScanDetail(reopened, "SELECT id FROM p WHERE (a IS DISTINCT FROM b) = TRUE"));
        await ExpectIds(reopened, "SELECT id FROM p WHERE (a IS DISTINCT FROM b) = TRUE ORDER BY id", "2", "3", "4");
    }

    [Test]
    public async Task CreateTableAsKeepsTheBoolType()
    {
        Db db = await SetupAsync();

        await Ddl(db, "CREATE TABLE copied AS SELECT id AS pid, a IS DISTINCT FROM b AS d FROM p");

        (IReadOnlyList<DerivedColumnSchema> schema, List<string> rows) = await Query(db, "SELECT pid, d FROM copied ORDER BY pid");

        Assert.AreEqual(ColumnType.Bool, schema[1].Type);
        CollectionAssert.AreEqual(new[] { "1|false", "2|true", "3|true", "4|true", "5|false" }, rows);
    }

    // ─── Grammar ──────────────────────────────────────────────────────────────

    [Test]
    public async Task BindsAsIsDoes()
    {
        Db db = await SetupAsync();

        // Looser than = and +, tighter than NOT and AND.
        await ExpectValues(db, "SELECT NOT 1 IS DISTINCT FROM 1", "true");
        await ExpectValues(db, "SELECT 1 = 1 IS DISTINCT FROM FALSE", "true");
        await ExpectValues(db, "SELECT 1 IS DISTINCT FROM 1 + 1, 2 IS DISTINCT FROM 1 + 1", "true|false");
        await ExpectValues(db, "SELECT 1 IS DISTINCT FROM 2 AND FALSE", "false");

        // IS is non-associative: a chain is a syntax error, and parentheses group it.
        await ExpectError(db, "SELECT 1 IS DISTINCT FROM 2 IS NULL", CamusDBErrorCodes.SqlSyntaxError, null);
        await ExpectValues(db, "SELECT (1 IS DISTINCT FROM 2) IS NULL", "false");
    }

    [Test]
    public async Task ExplainShowsTheOperator()
    {
        Db db = await SetupAsync();

        KvTransaction tx = await db.Database.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await db.Executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, db.Name, "EXPLAIN SELECT id FROM p WHERE a IS DISTINCT FROM b", null));

            List<string> details = (await cursor.ToListAsync())
                .Select(row => row.Row.TryGetValue("detail", out ColumnValue? detail) ? detail.StrValue ?? "" : "")
                .ToList();

            Assert.That(details.Any(detail => detail.Contains("a IS DISTINCT FROM b")), string.Join(" / ", details));
        }
        finally
        {
            await db.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private static async Task Expect(Db db, string sql, string[] names, params string[] rows)
    {
        (IReadOnlyList<DerivedColumnSchema> schema, List<string> actual) = await Query(db, sql);

        CollectionAssert.AreEqual(names, schema.Select(column => column.Name).ToArray(), sql);
        CollectionAssert.AreEqual(rows, actual, sql);
    }

    /// <summary>The cells of a one-row result, in schema order, with no check of the column names.</summary>
    private static async Task ExpectValues(Db db, string sql, string row)
    {
        (_, List<string> actual) = await Query(db, sql);
        CollectionAssert.AreEqual(new[] { row }, actual, sql);
    }

    private static async Task ExpectIds(Db db, string sql, params string[] rows)
    {
        (_, List<string> actual) = await Query(db, sql);
        CollectionAssert.AreEqual(rows, actual, sql);
    }

    private static async Task ExpectError(Db db, string sql, string code, string? message)
    {
        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await Query(db, sql), sql)!;
        Assert.AreEqual(code, ex.Code, $"{sql}: {ex.Message}");

        if (message is not null)
            StringAssert.Contains(message, ex.Message, sql);
    }

    private static async Task<string> ErrorCode(Db db, string sql)
    {
        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await Query(db, sql), sql)!;
        return ex.Code;
    }

    private static async Task ExpectDmlError(Db db, string sql, string code)
    {
        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await Dml(db, sql), sql)!;
        Assert.AreEqual(code, ex.Code, $"{sql}: {ex.Message}");
    }

    /// <summary>The node and detail text of the scan step of a plan, or an empty string when the plan has none.</summary>
    private static async Task<string> ScanDetail(Db db, string sql)
    {
        KvTransaction tx = await db.Database.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await db.Executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, db.Name, "EXPLAIN " + sql, null));

            foreach (QueryResultRow row in await cursor.ToListAsync())
            {
                string node = row.Row["node"].StrValue ?? "";
                if (node.Contains("scan") || node.Contains("index"))
                    return node + " " + (row.Row["detail"].StrValue ?? "");
            }

            return "";
        }
        finally
        {
            await db.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<string> ShowCreateTable(Db db, string table)
    {
        KvTransaction tx = await db.Database.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await db.Executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, db.Name, "SHOW CREATE TABLE " + table, null));
            List<QueryResultRow> rows = await cursor.ToListAsync();
            return rows[0].Row["Create Table"].StrValue!;
        }
        finally
        {
            await db.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>Each row as its cells in schema order, each cell read through the row key of its column.</summary>
    private static async Task<(IReadOnlyList<DerivedColumnSchema> Schema, List<string> Rows)> Query(
        Db db, string sql, Dictionary<string, ColumnValue>? parameters = null)
    {
        QuerySchemaHolder holder = new();
        KvTransaction tx = await db.Database.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await db.Executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, db.Name, sql, parameters), schemaOut: holder);
            List<QueryResultRow> rows = await cursor.ToListAsync();

            List<string> rendered = rows
                .Select(row => string.Join("|", holder.Schema.Select(column => Cell(row.Row[column.RowKey]))))
                .ToList();

            await db.Database.Transactions.CommitAsync(tx);
            return (holder.Schema, rendered);
        }
        finally
        {
            await db.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task Ddl(Db db, string sql)
    {
        KvTransaction tx = await db.Database.Transactions.BeginAsync();

        try
        {
            await db.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db.Name, sql, null));
            await db.Database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await db.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task Dml(Db db, string sql)
    {
        KvTransaction tx = await db.Database.Transactions.BeginAsync();

        try
        {
            await db.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db.Name, sql, null));
            await db.Database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await db.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>A cell as psql prints it, with a Boolean as true or false.</summary>
    private static string Cell(ColumnValue value) => value.Type switch
    {
        ColumnType.Null => "NULL",
        ColumnType.Bool => value.BoolValue ? "true" : "false",
        ColumnType.Integer64 => value.LongValue.ToString(CultureInfo.InvariantCulture),
        ColumnType.Float64 => value.FloatValue.ToString("R", CultureInfo.InvariantCulture),
        ColumnType.Numeric => value.NumericValue!,
        _ => value.StrValue ?? throw new AssertionException($"no text form for a {value.Type} cell"),
    };
}
