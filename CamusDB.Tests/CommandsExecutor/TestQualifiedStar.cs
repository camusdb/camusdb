/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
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
/// <c>t.*</c> in a select list stands for every column of the source <c>t</c>, in the order that <c>t</c>
/// declares them, each with its bare name, as in PostgreSQL. It works over a table, an alias, each side of
/// a join, a derived table, a CTE, a view, a LATERAL subquery, VALUES and a function in FROM, and in every
/// statement that holds a SELECT: a subquery, a set operation, CREATE VIEW, CREATE MATERIALIZED VIEW,
/// CREATE TABLE … AS, INSERT … SELECT, and the subqueries of UPDATE and DELETE. A view stores the columns
/// that the <c>t.*</c> had when it was created.
///
/// <para>Each case checks the name and the value of each column by position; a value is read through the
/// row key of its column, never through its name, because two columns can have one name. The expected
/// results follow the PostgreSQL rule; they were not measured on PostgreSQL.</para>
/// </summary>
[TestFixture]
public sealed class TestQualifiedStar : BaseTest
{
    private sealed record Db(string Name, DatabaseDescriptor Database, CommandExecutor Executor);

    private async Task<Db> SetupAsync()
    {
        (string name, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        Db db = new(name, database, executor);

        await Ddl(db, "CREATE TABLE j1 (id INT64 PRIMARY KEY, a INT64)");
        await Ddl(db, "CREATE TABLE j2 (id INT64 PRIMARY KEY, a INT64)");
        await Ddl(db, "CREATE TABLE k (kid INT64 PRIMARY KEY, b INT64)");
        await Ddl(db, "CREATE TABLE j3 (id INT64 PRIMARY KEY, a INT64)");

        await Dml(db, "INSERT INTO j1 (id, a) VALUES (1, 10), (2, 20), (3, NULL)");
        await Dml(db, "INSERT INTO j2 (id, a) VALUES (1, 100), (2, 10), (4, 20)");
        await Dml(db, "INSERT INTO k (kid, b) VALUES (1, 7), (2, 8)");

        return db;
    }

    // ─── One source ───────────────────────────────────────────────────────────

    [Test]
    public async Task StarOfOneTable_ByNameAliasAndAnyCase()
    {
        Db db = await SetupAsync();

        await Expect(db, "SELECT j1.* FROM j1 ORDER BY id", ["id", "a"], "1|10", "2|20", "3|NULL");
        await Expect(db, "SELECT x.* FROM j1 x ORDER BY x.id", ["id", "a"], "1|10", "2|20", "3|NULL");
        await Expect(db, "SELECT x.* FROM j1 AS x WHERE x.a > 10", ["id", "a"], "2|20");
        await Expect(db, "SELECT J1.* FROM j1 ORDER BY id DESC LIMIT 1", ["id", "a"], "3|NULL");
        await Expect(db, "SELECT j1.*, j1.* FROM j1 WHERE id = 1", ["id", "a", "id", "a"], "1|10|1|10");
        await Expect(db, "SELECT id * 10 AS t, j1.* FROM j1 WHERE id = 2", ["t", "id", "a"], "20|2|20");
    }

    [Test]
    public async Task SameTextAfterAColumnIsAdded_ListsTheNewColumn()
    {
        Db db = await SetupAsync();

        // The parser cache gives both executions one tree; the columns come from the catalog each time.
        await Expect(db, "SELECT k.* FROM k WHERE kid = 1", ["kid", "b"], "1|7");
        await Ddl(db, "ALTER TABLE k ADD COLUMN c INT64");
        await Expect(db, "SELECT k.* FROM k WHERE kid = 1", ["kid", "b", "c"], "1|7|NULL");
    }

    [Test]
    public async Task StarWithAParameter()
    {
        Db db = await SetupAsync();

        foreach ((long id, string row) in new[] { (1L, "1|10"), (2L, "2|20") })
        {
            (IReadOnlyList<DerivedColumnSchema> schema, List<string> rows) = await Query(
                db, "SELECT j1.* FROM j1 WHERE id = @id", new() { { "@id", new ColumnValue(ColumnType.Integer64, id) } });

            CollectionAssert.AreEqual(new[] { "id", "a" }, schema.Select(column => column.Name).ToArray());
            CollectionAssert.AreEqual(new[] { row }, rows);
        }
    }

    [Test]
    public async Task StarNextToDistinctOrderByPositionWindowAndGroupBy()
    {
        Db db = await SetupAsync();

        await Expect(db, "SELECT DISTINCT k.* FROM j1 JOIN k ON k.kid <= j1.id ORDER BY kid", ["kid", "b"], "1|7", "2|8");

        // Positions count the written-out columns: 2 is b.
        await Expect(db, "SELECT k.*, j1.a FROM j1 JOIN k ON k.kid = j1.id ORDER BY 2 DESC",
            ["kid", "b", "a"], "2|8|20", "1|7|10");

        await Expect(db, "SELECT j1.*, row_number() OVER (ORDER BY id) AS rn FROM j1 ORDER BY id",
            ["id", "a", "rn"], "1|10|1", "2|20|2", "3|NULL|3");

        // A GROUP BY position counts the written-out columns too.
        await Expect(db, "SELECT k.*, COUNT(*) AS n FROM k GROUP BY 1, 2 ORDER BY 1", ["kid", "b", "n"], "1|7|1", "2|8|1");

        // Each column of the star is a group key, written as the star writes it.
        await Expect(db,
            "SELECT j2.*, COUNT(*) AS n FROM j2 JOIN j1 ON j1.a = j2.a GROUP BY j2.id, j2.a ORDER BY j2.id",
            ["id", "a", "n"], "2|10|1", "4|20|1");
    }

    // ─── Joins ────────────────────────────────────────────────────────────────

    [Test]
    public async Task StarOfEachSideOfAJoin()
    {
        Db db = await SetupAsync();

        await Expect(db, "SELECT j2.* FROM j1 JOIN j2 ON j1.id = j2.id ORDER BY j2.id", ["id", "a"], "1|100", "2|10");

        await Expect(db, "SELECT j2.*, j1.* FROM j1 JOIN j2 ON j1.id = j2.id ORDER BY j1.id",
            ["id", "a", "id", "a"], "1|100|1|10", "2|10|2|20");

        await Expect(db, "SELECT j1.id + 1 AS n, k.*, j1.a FROM j1 JOIN k ON k.kid = j1.id ORDER BY n",
            ["n", "kid", "b", "a"], "2|1|7|10", "3|2|8|20");

        await Expect(db, "SELECT j1.id, j2.* FROM j1 LEFT JOIN j2 ON j1.id = j2.id ORDER BY j1.id",
            ["id", "id", "a"], "1|1|100", "2|2|10", "3|NULL|NULL");

        await Expect(db, "SELECT b.*, a.id FROM j1 a, j2 b WHERE a.id = b.id ORDER BY a.id",
            ["id", "a", "id"], "1|100|1", "2|10|2");
    }

    // ─── Other sources ────────────────────────────────────────────────────────

    [Test]
    public async Task StarOfADerivedTableCteLateralValuesAndFunction()
    {
        Db db = await SetupAsync();

        await Expect(db, "SELECT s.* FROM (SELECT id, a * 2 AS dbl FROM j1 WHERE a IS NOT NULL) s ORDER BY s.id",
            ["id", "dbl"], "1|20", "2|40");

        // The star inside the derived table is written out before the star around it.
        await Expect(db, "SELECT s.* FROM (SELECT k.*, j1.a FROM j1 JOIN k ON k.kid = j1.id) s ORDER BY s.kid",
            ["kid", "b", "a"], "1|7|10", "2|8|20");

        await Expect(db, "WITH c AS (SELECT j2.* FROM j2 WHERE a >= 20) SELECT c.* FROM c ORDER BY c.id",
            ["id", "a"], "1|100", "4|20");

        // A CTE read two times is computed once.
        await Expect(db, "WITH c AS (SELECT j1.* FROM j1) SELECT x.*, y.a FROM c x JOIN c y ON x.id = y.id ORDER BY x.id",
            ["id", "a", "a"], "1|10|10", "2|20|20", "3|NULL|NULL");

        await Expect(db, "SELECT j1.id, l.* FROM j1, LATERAL (SELECT j1.a * 3 AS t) l ORDER BY j1.id",
            ["id", "t"], "1|30", "2|60", "3|NULL");

        await Expect(db, "SELECT o.* FROM (VALUES (1, 'x'), (2, 'y')) AS o (n, s) ORDER BY n", ["n", "s"], "1|x", "2|y");

        await Expect(db, "SELECT g.* FROM generate_series(1, 3) AS g (n) ORDER BY n", ["n"], "1", "2", "3");
    }

    [Test]
    public async Task StarOfADerivedTableWithExpressionColumns_GivesWhatAStarGives()
    {
        Db db = await SetupAsync();

        // An expression column has the CamusDB name of its position, which this check does not fix; the
        // t.* must give the names and the values that a * over the same source gives.
        foreach (string inner in new[]
                 {
                     "(SELECT j1.a + 1, j1.id FROM j1) s",
                     "(SELECT id, a * 2, -a FROM j1) s",
                     "(SELECT k.kid, (SELECT MAX(a) FROM j2) FROM k) s",
                 })
        {
            (IReadOnlyList<DerivedColumnSchema> starSchema, List<string> starRows) = await Query(db, $"SELECT * FROM {inner} ORDER BY 1");
            (IReadOnlyList<DerivedColumnSchema> schema, List<string> rows) = await Query(db, $"SELECT s.* FROM {inner} ORDER BY 1");

            CollectionAssert.AreEqual(starSchema.Select(column => column.Name).ToArray(), schema.Select(column => column.Name).ToArray(), inner);
            CollectionAssert.AreEqual(starSchema.Select(column => column.Type).ToArray(), schema.Select(column => column.Type).ToArray(), inner);
            CollectionAssert.AreEqual(starRows, rows, inner);
        }
    }

    [Test]
    public async Task StarInSubqueriesAndSetOperations()
    {
        Db db = await SetupAsync();

        await Expect(db, "SELECT id FROM j1 WHERE id IN (SELECT s.* FROM (SELECT kid FROM k) s) ORDER BY id", ["id"], "1", "2");
        await Expect(db, "SELECT (SELECT s.* FROM (SELECT b FROM k WHERE kid = 2) s) AS x", ["x"], "8");
        await Expect(db, "SELECT id FROM j1 WHERE EXISTS (SELECT k.* FROM k WHERE k.kid = j1.id) ORDER BY id", ["id"], "1", "2");
        await Expect(db, "SELECT id FROM j1 WHERE NOT EXISTS (SELECT k.* FROM k WHERE k.kid = j1.id)", ["id"], "3");

        await Expect(db, "SELECT j1.* FROM j1 WHERE id = 1 UNION ALL SELECT j2.* FROM j2 WHERE id = 4 ORDER BY 1",
            ["id", "a"], "1|10", "4|20");
        await Expect(db, "SELECT k.* FROM k EXCEPT SELECT k.* FROM k WHERE kid = 1", ["kid", "b"], "2|8");
        await Expect(db, "SELECT j1.* FROM j1 INTERSECT SELECT x.* FROM (SELECT id, a FROM j1 WHERE id = 2) x", ["id", "a"], "2|20");
    }

    [Test]
    public async Task ExplainOfAStar()
    {
        Db db = await SetupAsync();

        KvTransaction tx = await db.Database.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await db.Executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, db.Name, "EXPLAIN SELECT k.*, j1.a FROM j1 JOIN k ON k.kid = j1.id", null));
            Assert.That(await cursor.ToListAsync(), Is.Not.Empty);
        }
        finally
        {
            await db.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    // ─── Statements around a SELECT ───────────────────────────────────────────

    [Test]
    public async Task ViewStoresTheColumnsOfTheStarAtCreation()
    {
        Db db = await SetupAsync();

        await Ddl(db, "CREATE VIEW vj AS SELECT j1.*, k.b FROM j1 JOIN k ON k.kid = j1.id");
        await Expect(db, "SELECT vj.* FROM vj ORDER BY id", ["id", "a", "b"], "1|10|7", "2|20|8");

        // A view over the view, read through its alias.
        await Ddl(db, "CREATE VIEW vv AS SELECT v.* FROM vj v WHERE v.b = 8");
        await Expect(db, "SELECT * FROM vv", ["id", "a", "b"], "2|20|8");

        // A column added later does not widen the view, as for a *.
        await Ddl(db, "ALTER TABLE j1 ADD COLUMN c INT64");
        await Expect(db, "SELECT * FROM vj ORDER BY id", ["id", "a", "b"], "1|10|7", "2|20|8");
        await Expect(db, "SELECT j1.* FROM j1 WHERE id = 1", ["id", "a", "c"], "1|10|NULL");
    }

    [Test]
    public async Task MaterializedViewCreateTableAsAndInsertSelect()
    {
        Db db = await SetupAsync();

        // Both statements create a table with a synthesized primary key first (id, or id2 when the query
        // has an id), which a * shows too; its values are generated, so only the other columns are compared.
        await Ddl(db, "CREATE MATERIALIZED VIEW mk AS SELECT k.* FROM k");
        await ExpectNames(db, "SELECT mk.* FROM mk", ["id", "kid", "b"]);
        await Expect(db, "SELECT kid, b FROM mk ORDER BY kid", ["kid", "b"], "1|7", "2|8");

        await Ddl(db, "CREATE TABLE copied AS SELECT j2.* FROM j1 JOIN j2 ON j1.id = j2.id");
        await ExpectNames(db, "SELECT copied.* FROM copied", ["id2", "id", "a"]);
        await Expect(db, "SELECT id, a FROM copied ORDER BY id", ["id", "a"], "1|100", "2|10");

        await Dml(db, "INSERT INTO j3 SELECT j2.* FROM j2 WHERE id = 4");
        await Dml(db, "INSERT INTO j3 (id, a) SELECT x.* FROM (SELECT kid + 10 AS id, b FROM k) x");
        await Expect(db, "SELECT * FROM j3 ORDER BY id", ["id", "a"], "4|20", "11|7", "12|8");
    }

    [Test]
    public async Task StarInTheSubqueriesOfUpdateAndDelete()
    {
        Db db = await SetupAsync();

        await Dml(db, "UPDATE j1 SET a = 0 WHERE id IN (SELECT s.* FROM (SELECT kid FROM k WHERE b = 8) s)");
        await Expect(db, "SELECT * FROM j1 ORDER BY id", ["id", "a"], "1|10", "2|0", "3|NULL");

        await Dml(db, "DELETE FROM j2 WHERE EXISTS (SELECT k.* FROM k WHERE k.kid = j2.id)");
        await Expect(db, "SELECT * FROM j2", ["id", "a"], "4|20");
    }

    // ─── Refusals ─────────────────────────────────────────────────────────────

    [Test]
    public async Task QualifierThatNamesNoSource_IsAnUnknownAlias()
    {
        Db db = await SetupAsync();

        await ExpectError(db, "SELECT x.* FROM j1", CamusDBErrorCodes.InvalidInput, "Unknown alias 'x'");

        // An alias hides the table name, as in PostgreSQL.
        await ExpectError(db, "SELECT j1.* FROM j1 x", CamusDBErrorCodes.InvalidInput, "Unknown alias 'j1'");
        await ExpectError(db, "SELECT j1.*", CamusDBErrorCodes.InvalidInput, "Unknown alias 'j1'");

        // A subquery reads the columns of its own FROM.
        await ExpectError(db, "SELECT (SELECT j1.* FROM k LIMIT 1) FROM j1", CamusDBErrorCodes.InvalidInput, "Unknown alias 'j1'");
    }

    [Test]
    public async Task StarOutsideASelectList_IsRefused()
    {
        Db db = await SetupAsync();

        await ExpectError(db, "SELECT COUNT(j1.*) FROM j1", CamusDBErrorCodes.SqlSyntaxError, null);
        await ExpectError(db, "SELECT j1.* AS x FROM j1", CamusDBErrorCodes.SqlSyntaxError, null);

        // A RETURNING list is not a select list yet; the row is not written.
        await ExpectError(db, "INSERT INTO j3 (id, a) VALUES (9, 9) RETURNING j3.*", CamusDBErrorCodes.FeatureNotSupported,
            "'j3.*' is supported only in the select list of a SELECT");
        await Expect(db, "SELECT * FROM j3", ["id", "a"]);
    }

    [Test]
    public async Task StarOfADerivedTableWithTwoColumnsOfOneName_IsRefused()
    {
        Db db = await SetupAsync();

        await ExpectError(db, "SELECT s.* FROM (SELECT * FROM j1 JOIN j2 ON j1.id = j2.id) s",
            CamusDBErrorCodes.FeatureNotSupported, "two of its columns have the name 'id'");

        // A * over the same derived table gives its four columns.
        await Expect(db, "SELECT * FROM (SELECT * FROM j1 JOIN j2 ON j1.id = j2.id) s ORDER BY 1",
            ["id", "a", "id", "a"], "1|10|1|100", "2|20|2|10");
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private static async Task Expect(Db db, string sql, string[] names, params string[] rows)
    {
        (IReadOnlyList<DerivedColumnSchema> schema, List<string> actual) = await Query(db, sql);

        CollectionAssert.AreEqual(names, schema.Select(column => column.Name).ToArray(), sql);
        CollectionAssert.AreEqual(rows, actual, sql);
    }

    private static async Task ExpectNames(Db db, string sql, string[] names)
    {
        (IReadOnlyList<DerivedColumnSchema> schema, _) = await Query(db, sql);
        CollectionAssert.AreEqual(names, schema.Select(column => column.Name).ToArray(), sql);
    }

    private static async Task ExpectError(Db db, string sql, string code, string? message)
    {
        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await Query(db, sql), sql)!;
        Assert.AreEqual(code, ex.Code, $"{sql}: {ex.Message}");

        if (message is not null)
            StringAssert.Contains(message, ex.Message, sql);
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

    /// <summary>A cell as psql prints it.</summary>
    private static string Cell(ColumnValue value) => value.Type switch
    {
        ColumnType.Null => "NULL",
        ColumnType.Integer64 => value.LongValue.ToString(CultureInfo.InvariantCulture),
        ColumnType.Float64 => value.FloatValue.ToString("R", CultureInfo.InvariantCulture),
        ColumnType.Numeric => value.NumericValue!,
        _ => value.StrValue ?? throw new AssertionException($"no text form for a {value.Type} cell"),
    };
}
