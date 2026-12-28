/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using NUnit.Framework;

using CamusDB.App.Controllers;
using CamusDB.App.Grpc;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.Grpc;
using CamusDB.Tests.Grpc;

using ColumnType = CamusDB.Core.Catalogs.Models.ColumnType;
using ProtoColumnType = CamusDB.Grpc.ColumnType;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The type of an expression over an aggregate, such as <c>COALESCE(MAX(d), '2026-02-01')</c>, comes from the
/// statement and not from the group. Two parts must agree: the declared type of the output column, which a
/// client, a derived table and <c>CREATE TABLE AS SELECT</c> read, and the type of the value in each group,
/// also in a group whose aggregate is NULL. Before, the statement check gave no type to an aggregate, the
/// types it recorded were lost when the aggregate calls were replaced with their results, and every node
/// around an aggregate was declared as arithmetic.
/// </summary>
[TestFixture]
internal sealed class TestConditionalAggregateTypes : BaseTest
{
    private static readonly JsonSerializerOptions CamelCase = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    // {0} is the column, {1} the literal. Each form returns MAX of the column, or the literal when it is NULL.
    private static readonly string[] Forms =
    [
        "COALESCE(MAX({0}), '{1}')",
        "COALESCE(NULL, MAX({0}), '{1}')",
        "IFNULL(MAX({0}), '{1}')",
        "NVL(MAX({0}), '{1}')",
        "CASE WHEN MAX({0}) IS NULL THEN '{1}' ELSE MAX({0}) END",
        "CASE WHEN MAX({0}) IS NOT NULL THEN MAX({0}) ELSE '{1}' END",
        "CASE COUNT({0}) WHEN 0 THEN '{1}' ELSE MAX({0}) END",
        "IF(MAX({0}) IS NULL, '{1}', MAX({0}))",
        "GREATEST(MAX({0}), '{1}')",
        "LEAST(MAX({0}), '{2}')",
    ];

    private static readonly (string Column, ColumnType Type, string Literal, string LateLiteral, string Value, string Parsed, string LateParsed)[] Temporal =
    [
        ("d", ColumnType.Date, "2026-01-01", "2026-09-01", "2026-01-05", "2026-01-01", "2026-09-01"),
        ("dt", ColumnType.DateTime, "2026-01-01T08:00:00+02:00", "2026-09-01T08:00:00+02:00",
            "2026-01-05T10:00:00.0000000Z", "2026-01-01T06:00:00.0000000Z", "2026-09-01T06:00:00.0000000Z"),
    ];

    // ─── A string literal beside a date aggregate ─────────────────────────────

    [Test]
    public async Task AStringLiteral_TakesTheTemporalTypeOfAnAggregate_WithAValue_WithNulls_AndWithNoRows()
    {
        (string db, CommandExecutor executor) = await Seed();

        foreach ((string column, ColumnType type, string literal, string late, string value, string parsed, string lateParsed) in Temporal)
        {
            foreach (string template in Forms)
            {
                string form = string.Format(template, column, literal, late);
                string whenNull = template.Contains("{2}") ? lateParsed : parsed;

                foreach ((string where, string expected) in new[] { ("id = 2", value), ("id = 1", whenNull), ("id = 99", whenNull) })
                {
                    foreach (string sql in new[]
                             {
                                 $"SELECT {form} AS v FROM t WHERE {where}",
                                 $"SELECT v FROM (SELECT {form} AS v FROM t WHERE {where}) q",
                             })
                    {
                        (ColumnType declared, List<ColumnValue> values) = await Column(executor, db, sql);

                        Assert.AreEqual(type, declared, sql);
                        Assert.AreEqual(1, values.Count, sql);
                        Assert.AreEqual(type, values[0].Type, sql);
                        Assert.AreEqual(expected, values[0].IsoValue, sql);
                    }
                }

                (ColumnType grouped, List<ColumnValue> groups) = await Column(executor, db, $"SELECT id, {form} AS v FROM t GROUP BY id ORDER BY id");
                Assert.AreEqual(type, grouped, form);
                Assert.AreEqual(new[] { (type, whenNull), (type, value) }, groups.Select(v => (v.Type, v.IsoValue!)).ToArray(), form);
            }
        }
    }

    [Test]
    public async Task AStringLiteral_IsADate_InHaving_AndInTheOrderOfTheGroups()
    {
        (string db, CommandExecutor executor) = await Seed();

        foreach (string template in Forms.Where(f => !f.Contains("{2}")))
        {
            // As text, '2026-01-01T08:00:00+02:00' is not equal to the instant that the comparison names.
            string form = string.Format(template, "dt", "2026-01-01T08:00:00+02:00");

            Assert.AreEqual(new long[] { 1 }, await Ids(executor, db, $"SELECT id FROM t GROUP BY id HAVING {form} = '2026-01-01T06:00:00Z'"), form);
            Assert.AreEqual(new long[] { 2 }, await Ids(executor, db, $"SELECT id FROM t GROUP BY id HAVING {form} > '2026-01-01T06:00:00Z'"), form);
            Assert.AreEqual(new long[] { 2, 1 }, await Ids(executor, db, $"SELECT id, {form} AS v FROM t GROUP BY id ORDER BY v DESC"), form);
        }

        // The literals compare as datetimes in a group that has only them.
        Assert.AreEqual("2026-02-01T00:00:00.0000000Z", (await Column(executor, db,
            "SELECT GREATEST(MAX(dt), '2026-02-01T01:00:00+05:00', '2026-02-01T00:00:00Z') AS v FROM t WHERE id = 1")).Values[0].IsoValue);
    }

    [Test]
    public async Task AGroupKey_AndAJoin_KeepTheirNames_BesideATypedConditional()
    {
        (string db, CommandExecutor executor) = await Seed();

        (ColumnType declared, List<ColumnValue> values) = await Column(executor, db,
            "SELECT a.id, CASE WHEN a.n IS NULL THEN '2026-03-01' ELSE COALESCE(MAX(b.d), a.d) END AS v " +
            "FROM t a INNER JOIN t b ON a.id = b.id GROUP BY a.id, a.n, a.d ORDER BY a.id");

        Assert.AreEqual(ColumnType.Date, declared);
        Assert.AreEqual(new[] { "2026-03-01", "2026-01-05" }, values.Select(v => v.IsoValue).ToArray());
    }

    [Test]
    public async Task AStringParameter_IsParsed_WhereTheAggregateIsNull()
    {
        (string db, CommandExecutor executor) = await Seed();
        Dictionary<string, ColumnValue> good = new() { ["@p"] = new ColumnValue(ColumnType.String, "2026-05-05") };
        Dictionary<string, ColumnValue> bad = new() { ["@p"] = new ColumnValue(ColumnType.String, "not a date") };

        foreach (string form in new[] { "COALESCE(MAX(d), @p)", "IFNULL(MAX(d), @p)", "GREATEST(MAX(d), @p)", "CASE WHEN MAX(d) IS NULL THEN @p ELSE MAX(d) END" })
        {
            (ColumnType declared, List<ColumnValue> values) = await Column(executor, db, $"SELECT {form} AS v FROM t WHERE id = 1", good);
            Assert.AreEqual(ColumnType.Date, declared, form);
            Assert.AreEqual((ColumnType.Date, "2026-05-05"), (values[0].Type, values[0].IsoValue), form);

            StringAssert.StartsWith("Cannot convert 'not a date'", Refused(() => Column(executor, db, $"SELECT {form} AS v FROM t WHERE id = 1", bad), form));
        }
    }

    [Test]
    public async Task AScalarSubqueryOverAnAggregate_HasItsType_WhenItIsNull()
    {
        (string db, CommandExecutor executor) = await Seed();

        foreach (string sql in new[]
                 {
                     "SELECT COALESCE((SELECT MAX(d) FROM t WHERE id = 1), '2026-02-01') AS v",
                     "SELECT COALESCE((SELECT MAX(d) FROM t WHERE id = 1), '2026-02-01') AS v FROM t WHERE id = 1",
                     "SELECT COALESCE((SELECT MAX(u.d) FROM t u WHERE u.id = t.id), '2026-02-01') AS v FROM t WHERE id = 1",
                     "SELECT (SELECT COALESCE(MAX(u.d), '2026-02-01') FROM t u WHERE u.id = t.id) AS v FROM t WHERE id = 1",
                     "SELECT CASE WHEN id = 1 THEN '2026-02-01' ELSE (SELECT MAX(u.d) FROM t u WHERE u.id = t.id) END AS v FROM t WHERE id = 1",
                 })
        {
            (ColumnType declared, List<ColumnValue> values) = await Column(executor, db, sql);
            Assert.AreEqual(ColumnType.Date, declared, sql);
            Assert.AreEqual((ColumnType.Date, "2026-02-01"), (values[0].Type, values[0].IsoValue), sql);
        }
    }

    [TestCase("COALESCE(CAST(NULL AS DATE), '2026-02-01')", ColumnType.Date, "2026-02-01")]
    [TestCase("IFNULL(CAST(NULL AS DATE), '2026-02-01')", ColumnType.Date, "2026-02-01")]
    [TestCase("GREATEST(CAST(NULL AS DATE), '2026-02-01')", ColumnType.Date, "2026-02-01")]
    [TestCase("CASE WHEN true THEN '2026-02-01' ELSE CAST(NULL AS DATE) END", ColumnType.Date, "2026-02-01")]
    [TestCase("GREATEST(CAST(NULL AS DATETIME), '2026-02-01T01:00:00+05:00', '2026-02-01T00:00:00Z')", ColumnType.DateTime, "2026-02-01T00:00:00.0000000Z")]
    public async Task ASelectWithNoFrom_ReadsTheTypeOfACast(string expression, ColumnType type, string expected)
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();

        (ColumnType declared, List<ColumnValue> values) = await Column(executor, db, $"SELECT {expression} AS v");
        Assert.AreEqual(type, declared, expression);
        Assert.AreEqual((type, expected), (values[0].Type, values[0].IsoValue), expression);
    }

    // ─── The declared type of an expression over an aggregate ─────────────────

    [TestCase("COUNT(*) > 0", ColumnType.Bool)]
    [TestCase("MAX(n) IS NULL", ColumnType.Bool)]
    [TestCase("MAX(n) BETWEEN 1 AND 9", ColumnType.Bool)]
    [TestCase("MAX(n) IN (7, 8)", ColumnType.Bool)]
    [TestCase("MAX(s) LIKE 'a%'", ColumnType.Bool)]
    [TestCase("NOT (MAX(n) > 1)", ColumnType.Bool)]
    [TestCase("MAX(n) > 1 AND COUNT(*) > 0", ColumnType.Bool)]
    [TestCase("CAST(MAX(n) AS STRING)", ColumnType.String)]
    [TestCase("CAST(MAX(n) AS FLOAT64)", ColumnType.Float64)]
    [TestCase("MAX(s) || 'x'", ColumnType.String)]
    [TestCase("length(MAX(s))", ColumnType.Integer64)]
    [TestCase("date_trunc('day', MAX(dt))", ColumnType.DateTime)]
    [TestCase("MAX(d) - MIN(d)", ColumnType.Integer64)]
    [TestCase("MAX(d) + 1", ColumnType.Date)]
    [TestCase("MAX(dt) + INTERVAL '1 day'", ColumnType.DateTime)]
    [TestCase("-MAX(n)", ColumnType.Integer64)]
    [TestCase("-MAX(m)", ColumnType.Numeric)]
    [TestCase("MAX(m) * 2", ColumnType.Numeric)]
    [TestCase("SUM(n) / COUNT(*)", ColumnType.Integer64)]
    [TestCase("SUM(n) / 2.0", ColumnType.Float64)]
    [TestCase("AVG(n) + 1", ColumnType.Float64)]
    [TestCase("AVG(m) + 1", ColumnType.Numeric)]
    [TestCase("MAX(n) & 3", ColumnType.Integer64)]
    [TestCase("COALESCE(SUM(m), 0)", ColumnType.Numeric)]
    [TestCase("COALESCE(SUM(n), 0.5)", ColumnType.Float64)]
    [TestCase("COALESCE(MAX(b), false)", ColumnType.Bool)]
    [TestCase("COALESCE(COUNT(n), 0) + 1", ColumnType.Integer64)]
    [TestCase("CASE WHEN MAX(n) > 0 THEN 1 ELSE MAX(f) END", ColumnType.Float64)]
    [TestCase("CASE WHEN MAX(n) > 0 THEN MAX(d) END", ColumnType.Date)]
    [TestCase("CASE WHEN COUNT(*) > 0 THEN 'some' ELSE 'none' END", ColumnType.String)]
    [TestCase("IF(COUNT(*) > 0, MAX(b), false)", ColumnType.Bool)]
    [TestCase("NULLIF(MAX(n), 1)", ColumnType.Integer64)]
    [TestCase("ARRAY[MAX(n), 1]", ColumnType.Array)]
    [TestCase("(ARRAY[MAX(d), '2026-02-01'])[2]", ColumnType.Date)]
    public async Task TheDeclaredType_IsTheTypeOfTheValue(string expression, ColumnType expected)
    {
        (string db, CommandExecutor executor) = await Seed();

        foreach (string sql in new[]
                 {
                     $"SELECT {expression} AS v FROM t WHERE id = 2",
                     $"SELECT v FROM (SELECT {expression} AS v FROM t WHERE id = 2) q",
                 })
        {
            (ColumnType declared, List<ColumnValue> values) = await Column(executor, db, sql);
            Assert.AreEqual(expected, values[0].Type, $"value of {sql}");
            Assert.AreEqual(expected, declared, $"declared type of {sql}");
        }

        // A group with no value has the same type, or NULL.
        (ColumnType empty, List<ColumnValue> none) = await Column(executor, db, $"SELECT {expression} AS v FROM t WHERE id = 1");
        Assert.AreEqual(expected, empty, expression);
        Assert.That(none[0].Type, Is.EqualTo(expected).Or.EqualTo(ColumnType.Null), expression);
    }

    [Test]
    public async Task CreateTableAsSelect_AndAMaterializedView_StoreTheType()
    {
        (string db, CommandExecutor executor) = await Seed();

        const string body = "SELECT id, COALESCE(MAX(d), '2026-02-01') AS a, CASE WHEN MAX(dt) IS NULL THEN '2026-02-01T00:00:00Z' ELSE MAX(dt) END AS b, " +
                            "COUNT(*) > 0 AS c, CASE WHEN COUNT(*) > 0 THEN 'some' ELSE 'none' END AS e, MAX(d) + 1 AS f FROM t GROUP BY id";

        await Ddl(executor, db, $"CREATE TABLE made AS {body}");
        await Ddl(executor, db, $"CREATE MATERIALIZED VIEW kept AS {body}");

        foreach (string relation in new[] { "made", "kept" })
        {
            Dictionary<string, ColumnType> columns = (await executor.OpenDatabase(db)).Schema.Tables[relation].Columns!.ToDictionary(c => c.Name, c => c.Type);

            Assert.AreEqual(ColumnType.Date, columns["a"], relation);
            Assert.AreEqual(ColumnType.DateTime, columns["b"], relation);
            Assert.AreEqual(ColumnType.Bool, columns["c"], relation);
            Assert.AreEqual(ColumnType.String, columns["e"], relation);
            Assert.AreEqual(ColumnType.Date, columns["f"], relation);

            Assert.AreEqual(new[] { "2026-02-01", "2026-01-05" },
                (await Column(executor, db, $"SELECT a AS v FROM {relation} ORDER BY id")).Values.Select(v => v.IsoValue).ToArray(), relation);
            Assert.AreEqual(new[] { "some", "some" },
                (await Column(executor, db, $"SELECT e AS v FROM {relation} ORDER BY id")).Values.Select(v => v.StrValue).ToArray(), relation);
        }
    }

    // ─── What is still refused ────────────────────────────────────────────────

    [TestCase("SELECT COALESCE(MAX(s), d) AS v FROM t GROUP BY d", "COALESCE", "String and Date")]
    [TestCase("SELECT COALESCE(MAX(d), MAX(s)) AS v FROM t", "COALESCE", "Date and String")]
    [TestCase("SELECT IFNULL(MAX(n), 'abc') AS v FROM t", "IFNULL", "Integer64 and String")]
    [TestCase("SELECT NVL(MAX(s), MAX(d)) AS v FROM t", "NVL", "String and Date")]
    [TestCase("SELECT GREATEST(MAX(n), 'abc') AS v FROM t", "GREATEST", "Integer64 and String")]
    [TestCase("SELECT CASE WHEN COUNT(*) > 5 THEN COUNT(*) ELSE 'none' END AS v FROM t", "CASE", "Integer64 and String")]
    [TestCase("SELECT IF(COUNT(*) > 5, MAX(b), 0) AS v FROM t", "IF", "Bool and Integer64")]
    [TestCase("SELECT id FROM t GROUP BY id HAVING COALESCE(MAX(d), MAX(s)) IS NULL", "COALESCE", "Date and String")]
    [TestCase("SELECT COALESCE(MAX(d), CASE WHEN true THEN '2026-01-01' ELSE '2026-01-02' END) AS v FROM t", "COALESCE", "Date and String")]
    public async Task AnAggregateAndAnInputOfNoCommonType_AreRefused_ByTheNameOfTheCall(string sql, string construct, string types)
    {
        // The statement decides, so an empty table refuses it too.
        foreach (bool rows in new[] { true, false })
        {
            (string db, CommandExecutor executor) = await Seed(rows);
            StringAssert.StartsWith($"No common type for the results of {construct}: {types}", Refused(() => Column(executor, db, sql), sql));
        }
    }

    [TestCase("COALESCE(MAX(d), 'abc')")]
    [TestCase("NVL(MAX(d), '2026-13-45')")]
    [TestCase("LEAST(MAX(dt), 'soon')")]
    [TestCase("CASE WHEN COUNT(*) >= 0 THEN MAX(d) ELSE 'abc' END")]
    public async Task AMalformedLiteral_FailsWithTheParseError_AlsoWhenTheAggregateHasAValue(string expression)
    {
        (string db, CommandExecutor executor) = await Seed();

        foreach (string tail in new[] { "WHERE id = 2", "WHERE id = 99" })
            StringAssert.StartsWith("Cannot convert '", Refused(() => Column(executor, db, $"SELECT {expression} AS v FROM t {tail}"), expression));
    }

    // ─── Transports ───────────────────────────────────────────────────────────

    private const string OverTheWire =
        "SELECT id, COALESCE(MAX(d), '2026-02-01') AS a, CASE WHEN MAX(dt) IS NULL THEN '2026-02-01T00:00:00Z' ELSE MAX(dt) END AS b, " +
        "COUNT(*) > 0 AS c, CASE WHEN COUNT(*) > 0 THEN 'some' ELSE 'none' END AS e, MAX(n) + 1 AS f FROM t GROUP BY id ORDER BY id";

    private static readonly (string Name, ColumnType Type)[] WireColumns =
    [
        ("id", ColumnType.Integer64),
        ("a", ColumnType.Date),
        ("b", ColumnType.DateTime),
        ("c", ColumnType.Bool),
        ("e", ColumnType.String),
        ("f", ColumnType.Integer64),
    ];

    [Test]
    public async Task OverHttp_TheColumnsAndTheCells_HaveTheSameTypes()
    {
        (string db, CommandExecutor executor) = await Seed();

        JsonResult result = await Sql(executor, db).ExecuteSQLQuery();
        ExecuteSQLQueryResponse response = (ExecuteSQLQueryResponse)result.Value!;
        Assert.AreEqual("ok", response.Status, response.Message);

        using JsonDocument buffered = JsonDocument.Parse(JsonSerializer.Serialize(response, new JsonSerializerOptions(JsonSerializerDefaults.Web)));
        AssertWireColumns(buffered.RootElement.GetProperty("columns"));

        // A DATE and a DATETIME cell are ticks on the wire. A string here would be the literal that was not parsed.
        long[] days = buffered.RootElement.GetProperty("rows").EnumerateArray().Select(row => row[1].GetInt64()).ToArray();
        Assert.AreEqual(new[] { new DateTime(2026, 2, 1).Ticks, new DateTime(2026, 1, 5).Ticks }, days);
        long[] instants = buffered.RootElement.GetProperty("rows").EnumerateArray().Select(row => row[2].GetInt64()).ToArray();
        Assert.AreEqual(new[] { new DateTime(2026, 2, 1).Ticks, new DateTime(2026, 1, 5, 10, 0, 0).Ticks }, instants);

        ExecuteSQLController streaming = Sql(executor, db);
        await streaming.ExecuteSQLQueryStream();
        streaming.Response.Body.Seek(0, SeekOrigin.Begin);
        using StreamReader reader = new(streaming.Response.Body, Encoding.UTF8, leaveOpen: true);
        using JsonDocument header = JsonDocument.Parse((await reader.ReadLineAsync())!);
        AssertWireColumns(header.RootElement.GetProperty("columns"));
    }

    [Test]
    public async Task OverGrpc_TheColumnsAndTheCells_HaveTheSameTypes()
    {
        (string db, CommandExecutor executor) = await Seed();

        CamusSqlService service = new(executor, new HttpTransactionCoordinator(executor), logger,
            TestHostApplicationLifetime.Instance, new ForegroundRequestGauge(), Options);
        CapturingStreamWriter<QueryStreamMessage> writer = new();
        await service.ExecuteQuery(new SqlRequest { Database = db, Sql = OverTheWire }, writer, new TestServerCallContext());

        ResultSchema schema = writer.Written.Single(m => m.Schema is not null).Schema;
        Assert.AreEqual(
            new[] { ProtoColumnType.Integer64, ProtoColumnType.Date, ProtoColumnType.Datetime, ProtoColumnType.Bool, ProtoColumnType.String, ProtoColumnType.Integer64 },
            schema.Columns.Select(c => c.Type).ToArray());

        (_, List<ColumnValue> direct) = await Column(executor, db, OverTheWire.Replace(" AS a,", " AS v,"), name: "v");
        Assert.AreEqual(new[] { "2026-02-01", "2026-01-05" }, direct.Select(v => v.IsoValue).ToArray());

        List<QueryStreamMessage> rows = writer.Written.Where(m => m.Row is not null).ToList();
        Assert.AreEqual(2, rows.Count);

        foreach (QueryStreamMessage row in rows)
            Assert.AreEqual(rows[1].Row.Values[1].KindCase, row.Row.Values[1].KindCase, "the parsed literal and the aggregate have one wire form");
    }

    private ExecuteSQLController Sql(CommandExecutor executor, string db)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(new { databaseName = db, sql = OverTheWire }, CamelCase));
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();

        return new(executor, new HttpTransactionCoordinator(executor), new PreparedStatementRegistry(Options), logger, Options)
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };
    }

    private static void AssertWireColumns(JsonElement columns) =>
        Assert.AreEqual(WireColumns, columns.EnumerateArray()
            .Select(c => (c.GetProperty("name").GetString()!, (ColumnType)c.GetProperty("type").GetInt32()))
            .ToArray());

    // ─── Harness ──────────────────────────────────────────────────────────────

    /// <summary>
    /// A table <c>t</c> with a row 1 whose columns are all NULL and a row 2 with a value in each:
    /// d = 2026-01-05, dt = 2026-01-05T10:00:00Z, n = 7, f = 1.5, s = 'abc', b = true, m = 2.5.
    /// </summary>
    private async Task<(string Db, CommandExecutor Executor)> Seed(bool rows = true)
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();

        await Ddl(executor, db, "CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL, d DATE NULL, dt DATETIME NULL, n INT64 NULL, f FLOAT64 NULL, s STRING NULL, b BOOL NULL, m NUMERIC NULL)");

        if (!rows)
            return (db, executor);

        DatabaseDescriptor database = await executor.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, "INSERT INTO t (id) VALUES (1)", null));
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db,
            "INSERT INTO t (id, d, dt, n, f, s, b, m) VALUES (2, '2026-01-05', '2026-01-05T10:00:00Z', 7, 1.5, 'abc', true, NUMERIC '2.5')", null));
        await database.Transactions.CommitAsync(tx);

        return (db, executor);
    }

    private static async Task Ddl(CommandExecutor executor, string db, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    /// <summary>The declared type and the values of the output column <paramref name="name"/> of <paramref name="sql"/>.</summary>
    private static async Task<(ColumnType Declared, List<ColumnValue> Values)> Column(
        CommandExecutor executor, string db, string sql, Dictionary<string, ColumnValue>? parameters = null, string name = "v")
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        QuerySchemaHolder schema = new();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, parameters), null, schema);

            List<ColumnValue> values = [];
            await foreach (QueryResultRow row in cursor)
                values.Add(row.Row[name]);

            return (schema.Schema.Single(c => c.Name == name).Type, values);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<long[]> Ids(CommandExecutor executor, string db, string sql) =>
        (await Column(executor, db, sql, name: "id")).Values.Select(v => v.LongValue).ToArray();

    /// <summary>The message of the <see cref="CamusDBErrorCodes.InvalidInput"/> that <paramref name="statement"/> returns.</summary>
    private static string Refused(Func<Task> statement, string label)
    {
        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await statement(), label)!;
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code, $"{label}: {ex.Message}");
        return ex.Message;
    }
}
