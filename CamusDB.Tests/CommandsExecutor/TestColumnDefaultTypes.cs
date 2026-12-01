/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The type of a column <c>DEFAULT</c>, and how <c>SHOW CREATE TABLE</c> and <c>SHOW COLUMNS</c> show it.
///
/// <para>A default follows the type rule of an <c>INSERT</c>: its value converts to the column type by an
/// implicit conversion, or the DDL is refused. Before this rule an <c>INT64</c> column accepted
/// <c>DEFAULT ('abc')</c>, and every <c>INSERT</c> that used the default failed.</para>
///
/// <para>A logical dump re-creates each table from <c>SHOW CREATE TABLE</c>, so the rendered default must
/// read back as the same value. The round-trip tests replay the rendered statement under another table
/// name and compare the default the two tables give.</para>
/// </summary>
public abstract class ColumnDefaultTypeTests : BaseTest
{
    private static async Task Ddl(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task Write(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<IReadOnlyDictionary<string, ColumnValue>>> Rows(
        DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
            List<IReadOnlyDictionary<string, ColumnValue>> rows = (await cursor.ToListAsync()).Select(r => r.Row).ToList();
            await database.Transactions.CommitAsync(tx);
            return rows;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<string> ShowCreateTable(DatabaseDescriptor database, CommandExecutor executor, string dbname, string table) =>
        (await Rows(database, executor, dbname, "SHOW CREATE TABLE " + table)).Single()["Create Table"].StrValue!;

    private static async Task<string> ShowColumnDefault(DatabaseDescriptor database, CommandExecutor executor, string dbname, string table, string column) =>
        (await Rows(database, executor, dbname, "SHOW COLUMNS FROM " + table))
            .Single(r => r["Field"].StrValue == column)["Default"].StrValue!;

    private static void AssertSameValue(ColumnValue expected, ColumnValue actual, string context)
    {
        Assert.AreEqual(expected.Type, actual.Type, context + ": type");

        if (expected.Type == ColumnType.Null)
            return;

        if (expected.Type != ColumnType.Array)
        {
            Assert.AreEqual(0, expected.CompareTo(actual), $"{context}: {expected} vs {actual}");
            return;
        }

        Assert.AreEqual(expected.ArrayElementType, actual.ArrayElementType, context + ": element type");

        IReadOnlyList<ColumnValue> left = expected.ArrayValues ?? [];
        IReadOnlyList<ColumnValue> right = actual.ArrayValues ?? [];
        Assert.AreEqual(left.Count, right.Count, context + ": element count");

        for (int i = 0; i < left.Count; i++)
            AssertSameValue(left[i], right[i], $"{context}[{i}]");
    }

    // ── Type rule ────────────────────────────────────────────────────────────

    private static IEnumerable<TestCaseData> DefaultsTheColumnCannotHold()
    {
        yield return new TestCaseData("w INT64 DEFAULT ('abc')", "String", "Integer64");
        yield return new TestCaseData("w INT64 DEFAULT ('5')", "String", "Integer64");
        yield return new TestCaseData("w INT64 DEFAULT (1.5)", "Float64", "Integer64");
        yield return new TestCaseData("w BOOL DEFAULT (1)", "Integer64", "Bool");
        yield return new TestCaseData("w STRING DEFAULT (1)", "Integer64", "String");
        yield return new TestCaseData("w ARRAY(INT64) DEFAULT (1)", "Integer64", "ARRAY<Integer64>");
        yield return new TestCaseData("w STRING DEFAULT (1 + 2)", "Integer64", "String");
        yield return new TestCaseData("w INT64 DEFAULT (2.5 * 2)", "Float64", "Integer64");
        yield return new TestCaseData("w STRING DEFAULT (INTERVAL '1 day')", "Interval", "String");
        yield return new TestCaseData("w ARRAY(STRING) DEFAULT (ARRAY[1, 2])", "ARRAY<Integer64>", "ARRAY<String>");
        yield return new TestCaseData("w INT64 DEFAULT (ARRAY[1])", "ARRAY<Integer64>", "Integer64");
    }

    private static string NotConvertible(string from, string to) =>
        $"Column 'w' has a DEFAULT of type {from}, which cannot be converted to the column type {to}";

    [TestCaseSource(nameof(DefaultsTheColumnCannotHold))]
    public async Task CreateTableRefusesADefaultTheColumnCannotHold(string definition, string from, string to)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () =>
            await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, " + definition + ")"))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code, ex.Message);
        Assert.AreEqual(NotConvertible(from, to), ex.Message);
    }

    [TestCaseSource(nameof(DefaultsTheColumnCannotHold))]
    public async Task AddColumnRefusesADefaultTheColumnCannotHold(string definition, string from, string to)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(database, executor, dbname, "CREATE TABLE empty (id INT64 PRIMARY KEY)");
        await Ddl(database, executor, dbname, "CREATE TABLE filled (id INT64 PRIMARY KEY)");
        await Write(database, executor, dbname, "INSERT INTO filled (id) VALUES (1), (2)");

        foreach (string table in new[] { "empty", "filled" })
        {
            CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () =>
                await Ddl(database, executor, dbname, $"ALTER TABLE {table} ADD COLUMN {definition}"))!;

            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code, $"{table}: {ex.Message}");
            Assert.AreEqual(NotConvertible(from, to), ex.Message, table);

            List<IReadOnlyDictionary<string, ColumnValue>> columns = await Rows(database, executor, dbname, "SHOW COLUMNS FROM " + table);
            CollectionAssert.AreEqual(new[] { "id" }, columns.Select(c => c["Field"].StrValue), $"{table} has no new column");
        }
    }

    /// <summary>
    /// A default that converts the way a value of an <c>INSERT</c> converts is still accepted, for each pair
    /// of <see cref="CastScalarFunctions.HasImplicitConversion"/>. A pair added to that list without a
    /// sample here fails the test, so the two lists stay equal.
    /// </summary>
    [Test]
    public async Task EveryImplicitConversionIsAcceptedAsADefault()
    {
        Dictionary<(ColumnType From, ColumnType To), string> samples = new()
        {
            [(ColumnType.String, ColumnType.Id)] = "'507f1f77bcf86cd799439011'",
            [(ColumnType.Integer64, ColumnType.Float64)] = "1",
            [(ColumnType.Float64, ColumnType.Float32)] = "1.5",
            [(ColumnType.Integer64, ColumnType.Float32)] = "1",
            [(ColumnType.String, ColumnType.Float64)] = "'1.5'",
            [(ColumnType.String, ColumnType.Float32)] = "'1.5'",
            [(ColumnType.String, ColumnType.Date)] = "'2026-03-15'",
            [(ColumnType.String, ColumnType.DateTime)] = "'2026-03-15T10:20:30Z'",
            [(ColumnType.Date, ColumnType.DateTime)] = "make_date(2026, 3, 15)",
            [(ColumnType.String, ColumnType.Bytes)] = "'0x616263'",
            [(ColumnType.String, ColumnType.Uuid)] = "'0190a3d5-7a1e-7c3a-9f1b-2b3c4d5e6f70'",
            [(ColumnType.Integer64, ColumnType.Numeric)] = "1",
            [(ColumnType.Float64, ColumnType.Numeric)] = "1.5",
            [(ColumnType.Float32, ColumnType.Numeric)] = "CAST(1.5 AS FLOAT32)",
            [(ColumnType.String, ColumnType.Numeric)] = "'1.5'",
            [(ColumnType.Numeric, ColumnType.Float64)] = "NUMERIC '1.5'",
            [(ColumnType.Numeric, ColumnType.Float32)] = "NUMERIC '1.5'",
            [(ColumnType.String, ColumnType.Jsonb)] = "'{\"a\": 1}'",
        };

        Dictionary<ColumnType, string> typeNames = new()
        {
            [ColumnType.Id] = "OID",
            [ColumnType.Float64] = "FLOAT64",
            [ColumnType.Float32] = "FLOAT32",
            [ColumnType.Date] = "DATE",
            [ColumnType.DateTime] = "DATETIME",
            [ColumnType.Bytes] = "BYTES",
            [ColumnType.Uuid] = "UUID",
            [ColumnType.Numeric] = "NUMERIC",
            [ColumnType.Jsonb] = "JSONB",
        };

        ColumnType[] types = Enum.GetValues<ColumnType>();
        List<(ColumnType From, ColumnType To)> pairs = [];

        foreach (ColumnType from in types)
            foreach (ColumnType to in types)
                if (CastScalarFunctions.HasImplicitConversion(from, to))
                    pairs.Add((from, to));

        CollectionAssert.IsSubsetOf(pairs, samples.Keys, "each implicit conversion has a sample default");

        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        string columns = string.Join(", ", pairs.Select((p, i) => $"c{i} {typeNames[p.To]} DEFAULT ({samples[p]})"));
        await Ddl(database, executor, dbname, $"CREATE TABLE t (id INT64 PRIMARY KEY, {columns})");
        await Write(database, executor, dbname, "INSERT INTO t (id) VALUES (1)");

        IReadOnlyDictionary<string, ColumnValue> row = (await Rows(database, executor, dbname, "SELECT * FROM t")).Single();

        for (int i = 0; i < pairs.Count; i++)
            Assert.AreEqual(pairs[i].To, row["c" + i].Type, $"{pairs[i].From} -> {pairs[i].To}: DEFAULT ({samples[pairs[i]]})");
    }

    /// <summary>
    /// An array default converts element by element, as an inserted array does, and the column stores it in
    /// its own element type.
    /// </summary>
    [Test]
    public async Task ArrayDefaultConvertsToTheElementType()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(database, executor, dbname,
            "CREATE TABLE t (id INT64 PRIMARY KEY, " +
            "f ARRAY(FLOAT64) DEFAULT (ARRAY[1, 2]), " +
            "d ARRAY(DATE) DEFAULT (ARRAY['2026-03-15', NULL]), " +
            "e ARRAY(INT64) DEFAULT (ARRAY[]), " +
            "n ARRAY(STRING) DEFAULT (ARRAY[NULL]))");
        await Write(database, executor, dbname, "INSERT INTO t (id) VALUES (1)");

        IReadOnlyDictionary<string, ColumnValue> row = (await Rows(database, executor, dbname, "SELECT f, d, e, n FROM t")).Single();

        Assert.AreEqual(ColumnType.Float64, row["f"].ArrayElementType);
        Assert.AreEqual(ColumnType.Date, row["d"].ArrayElementType);
        Assert.AreEqual(ColumnType.Integer64, row["e"].ArrayElementType);
        Assert.AreEqual(0, row["e"].ArrayValues!.Count);
        Assert.AreEqual(ColumnType.String, row["n"].ArrayElementType);

        // The stored default has the column's element type, so it shows as floats.
        StringAssert.Contains("DEFAULT(ARRAY[1.0, 2.0])", await ShowCreateTable(database, executor, dbname, "t"));
    }

    /// <summary>
    /// The HTTP and gRPC paths build the ticket without SQL. The check runs on the ticket, so it refuses the
    /// same defaults there.
    /// </summary>
    [Test]
    public async Task TicketPathRefusesADefaultTheColumnCannotHold()
    {
        (string dbname, _, CommandExecutor executor) = await CreateDatabase();

        ConstraintInfo[] primaryKey = [new(ConstraintType.PrimaryKey, "~pk", [new ColumnIndexInfo("id", OrderType.Ascending)])];

        CamusDBException scalar = Assert.ThrowsAsync<CamusDBException>(async () => await executor.CreateTable(new CreateTableTicket(
            databaseName: dbname,
            tableName: "t",
            columns: [new("id", ColumnType.Integer64), new("w", ColumnType.Integer64, defaultValue: new ColumnValue(ColumnType.String, "abc"))],
            constraints: primaryKey,
            ifNotExists: false)))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, scalar.Code, scalar.Message);
        Assert.AreEqual(NotConvertible("String", "Integer64"), scalar.Message);

        CamusDBException array = Assert.ThrowsAsync<CamusDBException>(async () => await executor.CreateTable(new CreateTableTicket(
            databaseName: dbname,
            tableName: "t",
            columns:
            [
                new("id", ColumnType.Integer64),
                new("w", ColumnType.Array, arrayElementType: ColumnType.String,
                    defaultValue: ColumnValue.FromArray(ColumnType.Integer64, [new ColumnValue(ColumnType.Integer64, 1)])),
            ],
            constraints: primaryKey,
            ifNotExists: false)))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, array.Code, array.Message);
        Assert.AreEqual(NotConvertible("ARRAY<Integer64>", "ARRAY<String>"), array.Message);
    }

    /// <summary>
    /// A table created before the type rule can hold a default its column cannot hold. It stays readable and
    /// writable with explicit values, and DROP COLUMN removes the column. SHOW CREATE TABLE and SHOW COLUMNS
    /// name the column whose default has no SQL form. The table is built through the unvalidated create of
    /// the materialized-view refresh, the only way to store such a default now.
    /// </summary>
    [Test]
    public async Task TableWithAStoredWrongDefaultStaysUsable()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        ColumnValue interval = (await Rows(database, executor, dbname, "SELECT INTERVAL '1 day' AS i")).Single()["i"];
        Assert.AreEqual(ColumnType.Interval, interval.Type);

        string tableId = await sharedRegistry!.AllocateTableIdAsync();
        await executor.CreateRelationInDdlTransactionAsync(
            database,
            new CreateTableTicket(
                databaseName: dbname,
                tableName: "legacy",
                columns:
                [
                    new("id", ColumnType.Integer64),
                    new("w", ColumnType.Integer64, defaultValue: new ColumnValue(ColumnType.String, "abc")),
                    new("s", ColumnType.String, defaultValue: interval),
                ],
                constraints: [new(ConstraintType.PrimaryKey, "~pk", [new ColumnIndexInfo("id", OrderType.Ascending)])],
                ifNotExists: false),
            tableId,
            validate: false);

        await Write(database, executor, dbname, "INSERT INTO legacy (id, w, s) VALUES (1, 5, 'x')");
        await Write(database, executor, dbname, "UPDATE legacy SET w = 6 WHERE id = 1");

        IReadOnlyDictionary<string, ColumnValue> row = (await Rows(database, executor, dbname, "SELECT w, s FROM legacy")).Single();
        Assert.AreEqual(6L, row["w"].LongValue);
        Assert.AreEqual("x", row["s"].StrValue);

        foreach (string show in new[] { "SHOW CREATE TABLE legacy", "SHOW COLUMNS FROM legacy" })
        {
            CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await Rows(database, executor, dbname, show))!;
            Assert.AreEqual(CamusDBErrorCodes.InvalidInternalOperation, ex.Code, $"{show}: {ex.Message}");
            Assert.AreEqual("Cannot render the DEFAULT of column 's' in table 'legacy': a stored value of type Interval has no SQL literal form", ex.Message, show);
        }

        await Ddl(database, executor, dbname, "ALTER TABLE legacy DROP COLUMN s");
        StringAssert.Contains("`w` INT64 NULL DEFAULT('abc')", await ShowCreateTable(database, executor, dbname, "legacy"));

        await Ddl(database, executor, dbname, "ALTER TABLE legacy DROP COLUMN w");
        CollectionAssert.AreEqual(new[] { "id" }, (await Rows(database, executor, dbname, "SHOW COLUMNS FROM legacy")).Select(c => c["Field"].StrValue));
    }

    // ── Rendering ────────────────────────────────────────────────────────────

    /// <summary>
    /// SHOW CREATE TABLE renders the default, the rendered statement creates a table whose default gives the
    /// same value, and that table renders the same statement. <paramref name="rendered"/>, when given, is the
    /// exact DEFAULT clause.
    /// </summary>
    [TestCase("ARRAY(INT64) DEFAULT (ARRAY[1, NULL, 3])", "DEFAULT(ARRAY[1, NULL, 3])")]
    [TestCase("ARRAY(SMALLINT) DEFAULT (ARRAY[1, -2])", "DEFAULT(ARRAY[1, -2])")]
    [TestCase("ARRAY(STRING) DEFAULT (ARRAY['a''b', NULL, ''])", null)]
    [TestCase("ARRAY(FLOAT64) DEFAULT (ARRAY[1.5, -0.25])", "DEFAULT(ARRAY[1.5, -0.25])")]
    [TestCase("ARRAY(FLOAT64) DEFAULT (ARRAY[1.5, CAST('Infinity' AS FLOAT64), CAST('-Infinity' AS FLOAT64), CAST('NaN' AS FLOAT64)])",
        "DEFAULT(ARRAY[1.5, CAST('Infinity' AS FLOAT64), CAST('-Infinity' AS FLOAT64), CAST('NaN' AS FLOAT64)])")]
    [TestCase("ARRAY(FLOAT32) DEFAULT (ARRAY[1.5, CAST('Infinity' AS FLOAT32)])", "DEFAULT(ARRAY[1.5, CAST('Infinity' AS FLOAT32)])")]
    [TestCase("ARRAY(BOOL) DEFAULT (ARRAY[true, false, NULL])", "DEFAULT(ARRAY[true, false, NULL])")]
    [TestCase("ARRAY(BYTES) DEFAULT (ARRAY[X'00ff', X''])", null)]
    [TestCase("ARRAY(DATE) DEFAULT (ARRAY['2026-03-15', NULL])", null)]
    [TestCase("ARRAY(DATETIME) DEFAULT (ARRAY['2026-03-15T10:20:30.123456Z'])", null)]
    [TestCase("ARRAY(UUID) DEFAULT (ARRAY['0190a3d5-7a1e-7c3a-9f1b-2b3c4d5e6f70'])", null)]
    [TestCase("ARRAY(OID) DEFAULT (ARRAY['507f1f77bcf86cd799439011', NULL])", "DEFAULT(ARRAY['507f1f77bcf86cd799439011', NULL])")]
    [TestCase("ARRAY(INT64) DEFAULT (ARRAY[])", "DEFAULT(ARRAY[])")]
    [TestCase("ARRAY(INT64) DEFAULT (ARRAY[NULL])", "DEFAULT(ARRAY[NULL])")]
    [TestCase("FLOAT64 DEFAULT ('Infinity')", "DEFAULT('Infinity')")]
    [TestCase("FLOAT64 DEFAULT ('-Infinity')", "DEFAULT('-Infinity')")]
    [TestCase("FLOAT64 DEFAULT ('NaN')", "DEFAULT('NaN')")]
    [TestCase("FLOAT32 DEFAULT ('Infinity')", "DEFAULT('Infinity')")]
    public async Task DefaultRoundTripsThroughShowCreateTable(string definition, string? rendered)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(database, executor, dbname, "CREATE TABLE src (id INT64 PRIMARY KEY, w " + definition + ")");
        await Write(database, executor, dbname, "INSERT INTO src (id) VALUES (1)");
        ColumnValue original = (await Rows(database, executor, dbname, "SELECT w FROM src")).Single()["w"];

        string shown = await ShowCreateTable(database, executor, dbname, "src");
        if (rendered is not null)
            StringAssert.Contains(rendered, shown);

        await Ddl(database, executor, dbname, shown.Replace("CREATE TABLE `src`", "CREATE TABLE `dst`", StringComparison.Ordinal));
        await Write(database, executor, dbname, "INSERT INTO dst (id) VALUES (1)");
        ColumnValue replayed = (await Rows(database, executor, dbname, "SELECT w FROM dst")).Single()["w"];

        AssertSameValue(original, replayed, definition);

        string shownAgain = await ShowCreateTable(database, executor, dbname, "dst");
        Assert.AreEqual(shown, shownAgain.Replace("CREATE TABLE `dst`", "CREATE TABLE `src`", StringComparison.Ordinal),
            "the replayed table renders the same statement");
    }

    /// <summary>SHOW COLUMNS shows an array default as the <c>ARRAY[…]</c> literal that SHOW CREATE TABLE prints.</summary>
    [Test]
    public async Task ShowColumnsShowsAnArrayDefault()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(database, executor, dbname,
            "CREATE TABLE t (id INT64 PRIMARY KEY, tags ARRAY(STRING) DEFAULT (regexp_split_to_array('a,b', ',')), n ARRAY(INT64) DEFAULT (ARRAY[1, 2]))");

        Assert.AreEqual("ARRAY['a', 'b']", await ShowColumnDefault(database, executor, dbname, "t", "tags"));
        Assert.AreEqual("ARRAY[1, 2]", await ShowColumnDefault(database, executor, dbname, "t", "n"));
    }
}

/// <summary><see cref="ColumnDefaultTypeTests"/> on a standalone engine.</summary>
[TestFixture]
public sealed class TestColumnDefaultTypes : ColumnDefaultTypeTests;

/// <summary>
/// <see cref="ColumnDefaultTypeTests"/> on a cluster-mode engine, where a default travels in a replicated
/// schema-change entry before any node stores it.
/// </summary>
[TestFixture]
public sealed class TestColumnDefaultTypesCluster : ColumnDefaultTypeTests
{
    private EmbeddedKahuna? node;

    [OneTimeSetUp]
    public async Task ClusterOneTimeSetUp()
    {
        node = new EmbeddedKahuna(new EmbeddedKahunaOptions
        {
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            NodeName = $"test-default-types-{Guid.NewGuid():N}",
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1
        }.WithTestNodeDefaults(), SharedLoggerFactory);

        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync("warmup", CancellationToken.None);
        await node.FlushAsync();
    }

    [OneTimeTearDown]
    public async Task ClusterOneTimeTearDown()
    {
        if (node is not null)
            await node.DisposeAsync();
    }

    protected override bool NeedsPerTestNode => false;

    protected override Task<DatabaseRegistry> CreateRegistryAsync() => DatabaseRegistry.OpenAsync(node!, Options);

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options) =>
        new(new CommandValidator(options), new CatalogsManager(logger), logger, options,
            sharedNode: node!, registry: sharedRegistry!, isClusterMode: true);
}
