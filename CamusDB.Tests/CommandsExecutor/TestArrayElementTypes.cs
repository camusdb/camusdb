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
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The element types an array column can hold. An <c>ARRAY(OID)</c> column stores object ids in the
/// 12-byte form of a scalar id; before, DDL accepted the column and every write of a non-NULL array
/// failed. A create-table or add-column ticket, which the HTTP and gRPC paths build with any element
/// type, is refused when the row codec cannot store that element type.
/// </summary>
public abstract class ArrayElementTypeTests : BaseTest
{
    private const string A = "507f1f77bcf86cd799439011";
    private const string B = "ffffffffffffffffffffffff";
    private const string C = "000000000000000000000000";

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

    private static async Task Write(
        DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql, Dictionary<string, ColumnValue>? parameters = null)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: parameters));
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

    /// <summary>The elements of an id array as text, with null for a NULL element.</summary>
    private static string?[] Ids(ColumnValue array)
    {
        Assert.AreEqual(ColumnType.Array, array.Type);
        Assert.AreEqual(ColumnType.Id, array.ArrayElementType);
        return array.ArrayValues!.Select(v => v.Type == ColumnType.Null ? null : v.StrValue).ToArray();
    }

    private static ColumnValue Id(string text) => new(ColumnType.Id, text);

    private static readonly ConstraintInfo[] PrimaryKey =
        [new(ConstraintType.PrimaryKey, "~pk", [new ColumnIndexInfo("id", OrderType.Ascending)])];

    // ── ARRAY(OID) ───────────────────────────────────────────────────────────

    [Test]
    public async Task ObjectIdArrayStoresAndReadsBack()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, ids ARRAY(OID))");
        await Write(database, executor, dbname, $"INSERT INTO t (id, ids) VALUES (1, ARRAY['{A}', NULL, '{B}']), (2, ARRAY[]), (3, NULL)");
        await Write(database, executor, dbname, "INSERT INTO t (id, ids) VALUES (4, @ids)",
            new() { ["@ids"] = ColumnValue.FromArray(ColumnType.Id, [Id(C), Id(A)]) });

        List<IReadOnlyDictionary<string, ColumnValue>> rows = await Rows(database, executor, dbname, "SELECT id, ids FROM t ORDER BY id");

        Assert.AreEqual(new string?[] { A, null, B }, Ids(rows[0]["ids"]));
        Assert.AreEqual(Array.Empty<string?>(), Ids(rows[1]["ids"]));
        Assert.AreEqual(ColumnType.Null, rows[2]["ids"].Type);
        Assert.AreEqual(new string?[] { C, A }, Ids(rows[3]["ids"]));

        await Write(database, executor, dbname, $"UPDATE t SET ids = ARRAY['{C}'] WHERE id = 2");

        IReadOnlyDictionary<string, ColumnValue> updated = (await Rows(database, executor, dbname,
            "SELECT ids, cardinality(ids) AS n, ids[1] AS first FROM t WHERE id = 2")).Single();
        Assert.AreEqual(new string?[] { C }, Ids(updated["ids"]));
        Assert.AreEqual(1L, updated["n"].LongValue);
        Assert.AreEqual(ColumnType.Id, updated["first"].Type);
        Assert.AreEqual(C, updated["first"].StrValue);

        // An element follows the rule of a scalar id column: 24 lowercase hex characters.
        CamusDBException upper = Assert.ThrowsAsync<CamusDBException>(async () =>
            await Write(database, executor, dbname, $"INSERT INTO t (id, ids) VALUES (5, ARRAY['{A.ToUpperInvariant()}'])"))!;
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, upper.Code, upper.Message);
    }

    [Test]
    public async Task AddColumnFillsExistingRowsWithAnObjectIdArrayDefault()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY)");
        await Write(database, executor, dbname, "INSERT INTO t (id) VALUES (1), (2)");
        await Ddl(database, executor, dbname, $"ALTER TABLE t ADD COLUMN ids ARRAY(OID) NOT NULL DEFAULT (ARRAY['{A}', '{B}'])");
        await Write(database, executor, dbname, "INSERT INTO t (id) VALUES (3)");

        List<IReadOnlyDictionary<string, ColumnValue>> rows = await Rows(database, executor, dbname, "SELECT id, ids FROM t ORDER BY id");

        Assert.AreEqual(3, rows.Count);
        foreach (IReadOnlyDictionary<string, ColumnValue> row in rows)
            Assert.AreEqual(new string?[] { A, B }, Ids(row["ids"]), $"row {row["id"].LongValue}");
    }

    /// <summary>
    /// An INCLUDE column is stored in the index entry through the legacy serializer, and a covered read
    /// takes it from there without fetching the row.
    /// </summary>
    [Test]
    public async Task IncludeColumnReadsBackThroughTheIndex()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, code INT64, ids ARRAY(OID))");
        await Ddl(database, executor, dbname, "CREATE UNIQUE INDEX k ON t (code) INCLUDE (ids)");
        await Write(database, executor, dbname, $"INSERT INTO t (id, code, ids) VALUES (1, 10, ARRAY['{A}']), (2, 20, ARRAY['{B}', NULL, '{C}'])");

        IReadOnlyDictionary<string, ColumnValue> row = (await Rows(database, executor, dbname, "SELECT code, ids FROM t WHERE code = 20")).Single();
        Assert.AreEqual(new string?[] { B, null, C }, Ids(row["ids"]));

        List<IReadOnlyDictionary<string, ColumnValue>> plan = await Rows(database, executor, dbname,
            "EXPLAIN (ANALYZE) SELECT code, ids FROM t WHERE code = 20");
        IReadOnlyDictionary<string, ColumnValue> lookup = plan.Single(r =>
            r.TryGetValue("node", out ColumnValue? node) && node.StrValue is "index-lookup" or "index-range-scan");
        Assert.AreEqual(0L, lookup["rows_read"].LongValue, "the index entry covers the query");
    }

    // ── Element types on the ticket path ────────────────────────────────────

    /// <summary>
    /// For each <see cref="ColumnType"/>, a ticket that declares an array of it is accepted exactly when
    /// the row codec can store it, and the accepted column takes an empty array, a NULL and a value.
    /// </summary>
    [Test]
    public async Task TicketAcceptsAnElementTypeExactlyWhenTheCodecStoresIt()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        foreach (ColumnType element in Enum.GetValues<ColumnType>())
        {
            string table = "t_" + element.ToString().ToLowerInvariant();
            CreateTableTicket ticket = new(dbname, table,
                [new("id", ColumnType.Integer64), new("a", ColumnType.Array, arrayElementType: element)], PrimaryKey, ifNotExists: false);

            if (!CompiledRowCodec.IsStorableArrayElementType(element))
            {
                Assert.ThrowsAsync<CamusDBException>(async () => await executor.CreateTable(ticket), element.ToString());
                continue;
            }

            await executor.CreateTable(ticket);
            await Write(database, executor, dbname, $"INSERT INTO {table} (id, a) VALUES (1, ARRAY[]), (2, NULL)");

            List<IReadOnlyDictionary<string, ColumnValue>> rows = await Rows(database, executor, dbname, $"SELECT id, a FROM {table} ORDER BY id");
            Assert.AreEqual(element, rows[0]["a"].ArrayElementType, element.ToString());
            Assert.AreEqual(0, rows[0]["a"].ArrayValues!.Count, element.ToString());
            Assert.AreEqual(ColumnType.Null, rows[1]["a"].Type, element.ToString());
        }
    }

    [TestCase(ColumnType.Numeric, CamusDBErrorCodes.FeatureNotSupported, "Column 'a' has element type Numeric; array(numeric) is not supported")]
    [TestCase(ColumnType.Jsonb, CamusDBErrorCodes.FeatureNotSupported, "Column 'a' has element type Jsonb; array(jsonb) is not supported")]
    [TestCase(ColumnType.Interval, CamusDBErrorCodes.FeatureNotSupported, "Column 'a' has element type Interval; array(interval) is not supported")]
    [TestCase(ColumnType.Null, CamusDBErrorCodes.InvalidInput, "Column 'a' is an array and has no element type")]
    [TestCase(ColumnType.Array, CamusDBErrorCodes.InvalidInput, "Column 'a' is a nested array; an array element must be a scalar type")]
    [TestCase(null, CamusDBErrorCodes.InvalidInput, "Column 'a' is an array and has no element type")]
    public async Task TicketRefusesAnElementTypeTheCodecCannotStore(ColumnType? element, string code, string message)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        ColumnInfo column = new("a", ColumnType.Array, arrayElementType: element);

        CamusDBException create = Assert.ThrowsAsync<CamusDBException>(async () =>
            await executor.CreateTable(new CreateTableTicket(dbname, "t", [new("id", ColumnType.Integer64), column], PrimaryKey, ifNotExists: false)))!;
        Assert.AreEqual(code, create.Code, create.Message);
        Assert.AreEqual(message, create.Message);

        await Ddl(database, executor, dbname, "CREATE TABLE u (id INT64 PRIMARY KEY)");
        await Write(database, executor, dbname, "INSERT INTO u (id) VALUES (1)");

        CamusDBException add = Assert.ThrowsAsync<CamusDBException>(async () =>
            await executor.AlterTable(new AlterTableTicket(dbname, "u", AlterTableOperation.AddColumn, column)))!;
        Assert.AreEqual(code, add.Code, add.Message);
        Assert.AreEqual(message, add.Message);
    }
}

/// <summary><see cref="ArrayElementTypeTests"/> on a standalone engine.</summary>
[TestFixture]
public sealed class TestArrayElementTypes : ArrayElementTypeTests;

/// <summary>
/// <see cref="ArrayElementTypeTests"/> on a cluster-mode engine, where a write runs through the cluster
/// commit path and the column travels in a replicated schema-change entry.
/// </summary>
[TestFixture]
public sealed class TestArrayElementTypesCluster : ArrayElementTypeTests
{
    private EmbeddedKahuna? node;

    [OneTimeSetUp]
    public async Task ClusterOneTimeSetUp()
    {
        node = new EmbeddedKahuna(new EmbeddedKahunaOptions
        {
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            NodeName = $"test-array-elements-{Guid.NewGuid():N}",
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
