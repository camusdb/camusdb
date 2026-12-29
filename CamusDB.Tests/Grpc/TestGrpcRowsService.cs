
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
using Grpc.Core;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Transactions;
using CamusDB.Grpc;
using CamusDB.App.Grpc;
using CamusDB.App.Services;
using CamusDB.Tests.CommandsExecutor;

namespace CamusDB.Tests.Grpc;

/// <summary>
/// Integration tests for <see cref="CamusRowsService"/>. The service is instantiated with a real
/// embedded Kahuna node (inherited from <see cref="BaseTest"/>) and all RPC methods are invoked
/// directly — no real gRPC transport is needed. The <see cref="TestServerCallContext"/> and
/// <see cref="CapturingStreamWriter{T}"/> stubs provide the gRPC surface.
/// </summary>
[TestFixture]
public class TestGrpcRowsService : BaseTest
{
    private CamusRowsService rowsService = null!;
    private CamusSqlService sqlService = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private CommandExecutor serviceExecutor = null!;

    [SetUp]
    public void SetUpGrpcService()
    {
        CommandValidator validator = new(Options);
        CatalogsManager catalogsManager = new(logger);
        serviceExecutor = new(validator, catalogsManager, logger, Options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
        coordinator = new(serviceExecutor);
        rowsService = new(serviceExecutor, coordinator, logger, Options);
        sqlService   = new(serviceExecutor, coordinator, logger, TestHostApplicationLifetime.Instance, new CamusDB.App.Services.ForegroundRequestGauge(), Options);
    }

    [TearDown]
    public async Task TearDownGrpcService()
    {
        try { await serviceExecutor.DisposeAsync(); } catch { }
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private static TestServerCallContext Ctx(CancellationToken ct = default) => new(ct);

    private async Task<string> CreateTestDatabaseAsync()
    {
        string db = "db" + Guid.NewGuid().ToString("n");
        await sqlService.ExecuteDdl(new SqlRequest { Database = db, Sql = $"CREATE DATABASE {db}" }, Ctx());
        return db;
    }

    private async Task CreateTestTableAsync(string db, string tableName = "users")
    {
        string sql = $"CREATE TABLE {tableName} (id oid PRIMARY KEY, name string(64), age int64, active bool)";
        await sqlService.ExecuteDdl(new SqlRequest { Database = db, Sql = sql }, Ctx());
    }

    private static InsertRowRequest InsertReq(string db, string table,
        Dictionary<string, Value> values) => new()
    {
        Database = db,
        Table    = table,
        Values   = { values },
    };

    private async Task<(List<QueryStreamMessage>, TestServerCallContext)> QueryRowsAsync(
        string db, string table, IEnumerable<QueryFilter>? filters = null)
    {
        RowQueryRequest req = new() { Database = db, Table = table };
        if (filters is not null)
            foreach (QueryFilter f in filters)
                req.Filters.Add(f);

        CapturingStreamWriter<QueryStreamMessage> writer = new();
        TestServerCallContext ctx = Ctx();
        await rowsService.Query(req, writer, ctx);
        return (writer.Written, ctx);
    }

    private async Task<(List<QueryStreamMessage>, TestServerCallContext)> QueryByIdAsync(
        string db, string table, string id)
    {
        RowByIdRequest req = new() { Database = db, Table = table, Id = id };
        CapturingStreamWriter<QueryStreamMessage> writer = new();
        TestServerCallContext ctx = Ctx();
        await rowsService.QueryById(req, writer, ctx);
        return (writer.Written, ctx);
    }

    // Generates a valid 24-lowercase-hex ObjectId string from a GUID (no ObjectId allocator needed).
    private static string NewId() => Guid.NewGuid().ToString("N")[..24];

    private static Value Str(string s) => new() { StringValue = s };
    private static Value Int64(long v) => new() { Int64Value = v };
    private static Value Bool(bool b) => new() { BoolValue = b };
    private static Value Id(string id) => new() { IdValue = id };

    // ─── InsertRow ────────────────────────────────────────────────────────────

    [Test]
    public async Task InsertRow_SingleRow_ReturnsOneAffectedRow()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        NonQueryReply reply = await rowsService.InsertRow(InsertReq(db, "users", new()
        {
            ["id"]     = Id(id),
            ["name"]   = Str("Alice"),
            ["age"]    = Int64(30),
            ["active"] = Bool(true),
        }), Ctx());

        Assert.That(reply.AffectedRows, Is.EqualTo(1));
    }

    [Test]
    public async Task InsertRow_MultipleRows_EachReturnsOneAffectedRow()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        for (int i = 0; i < 5; i++)
        {
            string id = NewId();
            NonQueryReply r = await rowsService.InsertRow(InsertReq(db, "users", new()
            {
                ["id"]     = Id(id),
                ["name"]   = Str($"User{i}"),
                ["age"]    = Int64(20 + i),
                ["active"] = Bool(i % 2 == 0),
            }), Ctx());
            Assert.That(r.AffectedRows, Is.EqualTo(1));
        }
    }

    /// <summary>
    /// A column the request leaves out takes its default, as in SQL <c>INSERT</c>: a constant default
    /// (on a NOT NULL column, which used to be refused as NULL), a <c>nextval</c> default and a
    /// <c>serial</c> column.
    /// </summary>
    [Test]
    public async Task InsertRow_OmittedColumns_TakeTheirDefaults()
    {
        string db = await CreateTestDatabaseAsync();
        await sqlService.ExecuteDdl(new SqlRequest { Database = db, Sql = "CREATE SEQUENCE s1" }, Ctx());
        await sqlService.ExecuteDdl(new SqlRequest
        {
            Database = db,
            Sql = "CREATE TABLE d (id oid PRIMARY KEY, k int64 NOT NULL DEFAULT(7), no int64 DEFAULT(nextval('s1')), n serial)",
        }, Ctx());

        NonQueryReply reply = await rowsService.InsertRow(InsertReq(db, "d", new() { ["id"] = Id(NewId()) }), Ctx());
        Assert.That(reply.AffectedRows, Is.EqualTo(1));

        (List<QueryStreamMessage> msgs, _) = await QueryRowsAsync(db, "d");
        ResultSchema schema = GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1);
        List<string> names = schema.Columns.Select(c => c.Name).ToList();
        ResultRow row = msgs[1].Row;

        Assert.That(row.Values[names.IndexOf("k")].Int64Value, Is.EqualTo(7));
        Assert.That(row.Values[names.IndexOf("no")].Int64Value, Is.EqualTo(1));
        Assert.That(row.Values[names.IndexOf("n")].Int64Value, Is.EqualTo(1));
    }

    /// <summary>
    /// A name of the request matches its column without letter case, in a table that has no default. The
    /// value was lost before, and the reply reported one row.
    /// </summary>
    [Test]
    public async Task InsertRow_AColumnInAnotherLetterCase_KeepsItsValue()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);
        string id = NewId();

        NonQueryReply reply = await rowsService.InsertRow(
            InsertReq(db, "users", new() { ["ID"] = Id(id), ["Name"] = Str("Alice"), ["AGE"] = Int64(30) }), Ctx());
        Assert.That(reply.AffectedRows, Is.EqualTo(1));

        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "users", id);
        List<string> names = GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1).Columns.Select(c => c.Name).ToList();
        ResultRow row = msgs[1].Row;

        Assert.That(row.Values[names.IndexOf("name")].StringValue, Is.EqualTo("Alice"));
        Assert.That(row.Values[names.IndexOf("age")].Int64Value, Is.EqualTo(30));
    }

    /// <summary>
    /// A value of another type is converted to the type of its column, as SQL INSERT converts a parameter. The
    /// integer array was stored as 5E-324 and 1E-323 before, with a reply of one row.
    /// </summary>
    [Test]
    public async Task InsertRow_AValueOfAnotherType_IsConvertedToTheColumn()
    {
        string db = await CreateTestDatabaseAsync();
        await sqlService.ExecuteDdl(new SqlRequest { Database = db, Sql = "CREATE TABLE typed (id oid PRIMARY KEY, f float64, af array(float64))" }, Ctx());
        string id = NewId();
        Value integers = new() { ArrayValue = new ArrayValue { ElementType = CamusDB.Grpc.ColumnType.Integer64, Items = { Int64(1), Int64(2) } } };

        await rowsService.InsertRow(InsertReq(db, "typed", new() { ["id"] = Str(id), ["f"] = Int64(3), ["af"] = integers }), Ctx());

        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "typed", id);
        List<string> names = GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1).Columns.Select(c => c.Name).ToList();
        ResultRow row = msgs[1].Row;

        Assert.That(row.Values[names.IndexOf("f")].Float64Value, Is.EqualTo(3.0));
        Assert.That(row.Values[names.IndexOf("af")].ArrayValue.Items.Select(i => i.Float64Value), Is.EqualTo(new[] { 1.0, 2.0 }));
    }

    [Test]
    public async Task InsertRow_UnknownTable_Throws()
    {
        string db = await CreateTestDatabaseAsync();
        Assert.ThrowsAsync<RpcException>(async () =>
            await rowsService.InsertRow(InsertReq(db, "nonexistent", new()
            {
                ["id"] = Id(NewId()),
            }), Ctx()));
    }

    // ─── Schema editions ──────────────────────────────────────────────────────

    /// <summary>
    /// The calls that open the table before their statement runs, during a migration that renamed the table and a
    /// column. A request reads and writes the names of the edition that it selects, and a request with no edition
    /// those of the previous edition. The fault this test covers: the open took the whole <c>database@edition</c> name
    /// for a database, and read the new edition for a request with no edition.
    /// </summary>
    [Test]
    public async Task RowCalls_DuringAMigration_UseTheEditionOfTheRequest([Values("", "@base", "@v1")] string edition)
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);
        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id), ["name"] = Str("Alice"), ["age"] = Int64(30) }), Ctx());

        CamusDB.Core.CommandsExecutor.Models.DatabaseDescriptor database = await serviceExecutor.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        foreach (string sql in new[] { "BEGIN EDITION 'v1'", "ALTER TABLE users RENAME COLUMN name TO label", "ALTER TABLE users RENAME TO people" })
            await serviceExecutor.ExecuteDDLSQL(new CamusDB.Core.CommandsExecutor.Models.Tickets.ExecuteSQLTicket(tx, db, sql, null));
        await database.Transactions.CommitAsync(tx);

        (string table, string column) = edition == "@v1" ? ("people", "label") : ("users", "name");
        string name = db + edition;

        NonQueryReply updated = await rowsService.UpdateById(
            new UpdateByIdRequest { Database = name, Table = table, Id = id, Values = { [column] = Str("Bob") } }, Ctx());
        Assert.That(updated.AffectedRows, Is.EqualTo(1));

        (List<QueryStreamMessage> all, _) = await QueryRowsAsync(name, table);
        (List<QueryStreamMessage> one, _) = await QueryByIdAsync(name, table, id);

        foreach (List<QueryStreamMessage> answer in new[] { all, one })
        {
            ResultSchema schema = GrpcAssert.AssertSchemaFirst(answer, expectedRowCount: 1);
            List<string> names = schema.Columns.Select(c => c.Name).ToList();
            Assert.That(names, Is.EqualTo(new[] { "id", column, "age", "active" }));
            Assert.That(answer[1].Row.Values[names.IndexOf(column)].StringValue, Is.EqualTo("Bob"));
        }

        NonQueryReply deleted = await rowsService.DeleteById(new RowByIdRequest { Database = name, Table = table, Id = id }, Ctx());
        Assert.That(deleted.AffectedRows, Is.EqualTo(1));
    }

    // ─── Query ────────────────────────────────────────────────────────────────

    [Test]
    public async Task Query_EmptyTable_EmitsSchemaAndZeroRows()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        (List<QueryStreamMessage> msgs, _) = await QueryRowsAsync(db, "users");

        // Empty table: schema-only, but it now carries the FULL column layout (derived from the
        // table definition, not row values) so a schema-before-rows consumer still gets FieldCount.
        Assert.That(msgs.Count, Is.EqualTo(1), "Empty result = one schema message, no rows");
        Assert.That(msgs[0].PayloadCase, Is.EqualTo(QueryStreamMessage.PayloadOneofCase.Schema));
        Assert.That(msgs[0].Schema.Columns.Select(c => c.Name),
            Is.EqualTo(new[] { "id", "name", "age", "active" }));
        Assert.That(msgs[0].Schema.Columns[0].Type, Is.EqualTo(ColumnType.Id));
        Assert.That(msgs[0].Schema.Columns[1].Type, Is.EqualTo(ColumnType.String));
        Assert.That(msgs[0].Schema.Columns[2].Type, Is.EqualTo(ColumnType.Integer64));
        Assert.That(msgs[0].Schema.Columns[3].Type, Is.EqualTo(ColumnType.Bool));
    }

    [Test]
    public async Task Query_InsertedRows_StreamsSchemaFirst()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id1 = NewId();
        string id2 = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id1), ["name"] = Str("Alice"), ["age"] = Int64(30), ["active"] = Bool(true) }), Ctx());
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id2), ["name"] = Str("Bob"),   ["age"] = Int64(25), ["active"] = Bool(false) }), Ctx());

        (List<QueryStreamMessage> msgs, _) = await QueryRowsAsync(db, "users");

        ResultSchema schema = GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 2);
        Assert.That(schema.Columns.Select(c => c.Name), Is.SupersetOf(new[] { "id", "name", "age", "active" }));
    }

    [Test]
    public async Task Query_WithFilter_ReturnsMatchingRows()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id1 = NewId();
        string id2 = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id1), ["name"] = Str("Alice"), ["age"] = Int64(30), ["active"] = Bool(true) }), Ctx());
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id2), ["name"] = Str("Bob"),   ["age"] = Int64(25), ["active"] = Bool(false) }), Ctx());

        (List<QueryStreamMessage> msgs, _) = await QueryRowsAsync(db, "users",
            [new QueryFilter { ColumnName = "name", Op = "=", Value = Str("Alice") }]);

        GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1);
    }

    [TestCase(OrderDirection.OrderAscending, new long[] { 25, 30, 41 })]
    [TestCase(OrderDirection.OrderDescending, new long[] { 41, 30, 25 })]
    public async Task Query_WithOrderBy_StreamsRowsInThatOrder(OrderDirection direction, long[] expected)
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);
        foreach (long age in new long[] { 30, 41, 25 })
            await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(NewId()), ["name"] = Str("n"), ["age"] = Int64(age), ["active"] = Bool(true) }), Ctx());

        RowQueryRequest req = new() { Database = db, Table = "users", OrderBy = { new OrderBy { ColumnName = "age", Direction = direction } } };
        CapturingStreamWriter<QueryStreamMessage> writer = new();
        await rowsService.Query(req, writer, Ctx());

        int ageColumn = writer.Written[0].Schema.Columns.Select(c => c.Name).ToList().IndexOf("age");
        Assert.That(writer.Written.Skip(1).Select(m => m.Row.Values[ageColumn].Int64Value), Is.EqualTo(expected));
    }

    /// <summary>
    /// An order key with no column name, or on a column that the table does not have, is a client error.
    /// The table is empty, so no sort compares two rows: the check runs before the scan.
    /// </summary>
    [TestCase("", CamusDBErrorCodes.InvalidInput)]
    [TestCase("missing", CamusDBErrorCodes.UnknownColumn)]
    public async Task Query_WithAnOrderKeyThatIsNotValid_IsRefused(string column, string code)
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        RowQueryRequest req = new() { Database = db, Table = "users", OrderBy = { new OrderBy { ColumnName = column } } };
        RpcException ex = Assert.ThrowsAsync<RpcException>(async () =>
            await rowsService.Query(req, new CapturingStreamWriter<QueryStreamMessage>(), Ctx()))!;

        Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.InvalidArgument));
        Assert.That(ex.Trailers.GetValue("camus-error-code"), Is.EqualTo(code));
    }

    [Test]
    public async Task Query_SchemaFirst_MessageOrderCorrect()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id), ["name"] = Str("X"), ["age"] = Int64(1), ["active"] = Bool(true) }), Ctx());

        (List<QueryStreamMessage> msgs, _) = await QueryRowsAsync(db, "users");

        Assert.That(msgs[0].PayloadCase, Is.EqualTo(QueryStreamMessage.PayloadOneofCase.Schema));
        for (int i = 1; i < msgs.Count; i++)
            Assert.That(msgs[i].PayloadCase, Is.EqualTo(QueryStreamMessage.PayloadOneofCase.Row));
    }

    // ─── QueryById ────────────────────────────────────────────────────────────

    [Test]
    public async Task QueryById_ExistingRow_ReturnsSchemaAndRow()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new()
        {
            ["id"]     = Id(id),
            ["name"]   = Str("Carol"),
            ["age"]    = Int64(40),
            ["active"] = Bool(true),
        }), Ctx());

        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "users", id);

        ResultSchema schema = GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1);
        Dictionary<string, Value> row = GrpcAssert.RowValues(msgs, schema);
        Assert.That(row["name"].StringValue, Is.EqualTo("Carol"));
        Assert.That(row["age"].Int64Value, Is.EqualTo(40));
    }

    [Test]
    public async Task QueryById_NonExistentId_EmitsSchemaAndZeroRows()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string missingId = NewId();
        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "users", missingId);

        // Must emit the full column schema even when no row matches.
        Assert.That(msgs.Count, Is.EqualTo(1));
        Assert.That(msgs[0].PayloadCase, Is.EqualTo(QueryStreamMessage.PayloadOneofCase.Schema));
        Assert.That(msgs[0].Schema.Columns.Select(c => c.Name),
            Is.EqualTo(new[] { "id", "name", "age", "active" }));
    }

    [Test]
    public async Task QueryById_SchemaAlwaysFirst()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id), ["name"] = Str("Dan"), ["age"] = Int64(22), ["active"] = Bool(false) }), Ctx());

        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "users", id);

        Assert.That(msgs[0].PayloadCase, Is.EqualTo(QueryStreamMessage.PayloadOneofCase.Schema));
        if (msgs.Count > 1)
            Assert.That(msgs[1].PayloadCase, Is.EqualTo(QueryStreamMessage.PayloadOneofCase.Row));
    }

    // ─── UpdateRows ───────────────────────────────────────────────────────────

    [Test]
    public async Task UpdateRows_MatchingFilter_UpdatesRows()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id), ["name"] = Str("Eve"), ["age"] = Int64(28), ["active"] = Bool(true) }), Ctx());

        UpdateRowsRequest req = new()
        {
            Database = db,
            Table    = "users",
            Values   = { { "age", Int64(29) } },
            Filters  = { new QueryFilter { ColumnName = "name", Op = "=", Value = Str("Eve") } },
        };
        NonQueryReply reply = await rowsService.UpdateRows(req, Ctx());
        Assert.That(reply.AffectedRows, Is.EqualTo(1));

        // Verify the value was actually updated.
        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "users", id);
        ResultSchema schema = GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1);
        Assert.That(GrpcAssert.RowValues(msgs, schema)["age"].Int64Value, Is.EqualTo(29));
    }

    [Test]
    public async Task UpdateRows_NoMatchingFilter_ZeroUpdated()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        UpdateRowsRequest req = new()
        {
            Database = db,
            Table    = "users",
            Values   = { { "age", Int64(99) } },
            Filters  = { new QueryFilter { ColumnName = "name", Op = "=", Value = Str("Nobody") } },
        };
        NonQueryReply reply = await rowsService.UpdateRows(req, Ctx());
        Assert.That(reply.AffectedRows, Is.EqualTo(0));
    }

    /// <summary>
    /// A filter message with no value is refused by name. An empty <see cref="Value"/> is a NULL, which
    /// matches no row.
    /// </summary>
    [Test]
    public async Task AFilterWithNoValue_IsRefused_AndAnEmptyValueMatchesNoRow()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);
        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id), ["name"] = Str("Ana") }), Ctx());

        DeleteRowsRequest Delete(Value? value)
        {
            QueryFilter filter = new() { ColumnName = "name", Op = "=" };
            if (value is not null)
                filter.Value = value;
            return new() { Database = db, Table = "users", Filters = { filter } };
        }

        RpcException refused = Assert.ThrowsAsync<RpcException>(() => rowsService.DeleteRows(Delete(null), Ctx()))!;
        Assert.That(refused.StatusCode, Is.EqualTo(StatusCode.InvalidArgument));
        Assert.That(refused.Status.Detail, Is.EqualTo("The filter on column 'name' has no value"));

        Assert.That((await rowsService.DeleteRows(Delete(new Value()), Ctx())).AffectedRows, Is.EqualTo(0));

        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "users", id);
        GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1);
    }

    // ─── UpdateById ───────────────────────────────────────────────────────────

    [Test]
    public async Task UpdateById_ExistingRow_UpdatesRow()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id), ["name"] = Str("Frank"), ["age"] = Int64(35), ["active"] = Bool(true) }), Ctx());

        UpdateByIdRequest req = new()
        {
            Database = db,
            Table    = "users",
            Id       = id,
            Values   = { { "name", Str("Franklin") } },
        };
        NonQueryReply reply = await rowsService.UpdateById(req, Ctx());
        Assert.That(reply.AffectedRows, Is.EqualTo(1));

        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "users", id);
        ResultSchema schema = GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1);
        Assert.That(GrpcAssert.RowValues(msgs, schema)["name"].StringValue, Is.EqualTo("Franklin"));
    }

    [Test]
    public async Task UpdateById_NonExistentId_ZeroUpdated()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        UpdateByIdRequest req = new()
        {
            Database = db,
            Table    = "users",
            Id       = NewId(),
            Values   = { { "name", Str("Ghost") } },
        };
        NonQueryReply reply = await rowsService.UpdateById(req, Ctx());
        Assert.That(reply.AffectedRows, Is.EqualTo(0));
    }

    // ─── DeleteRows ───────────────────────────────────────────────────────────

    [Test]
    public async Task DeleteRows_MatchingFilter_DeletesRows()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id), ["name"] = Str("Grace"), ["age"] = Int64(27), ["active"] = Bool(true) }), Ctx());

        DeleteRowsRequest req = new()
        {
            Database = db,
            Table    = "users",
            Filters  = { new QueryFilter { ColumnName = "name", Op = "=", Value = Str("Grace") } },
        };
        NonQueryReply reply = await rowsService.DeleteRows(req, Ctx());
        Assert.That(reply.AffectedRows, Is.EqualTo(1));

        (List<QueryStreamMessage> msgs, _) = await QueryRowsAsync(db, "users");
        // Empty table after delete: schema + 0 rows.
        Assert.That(msgs.Count, Is.EqualTo(1));
        Assert.That(msgs[0].PayloadCase, Is.EqualTo(QueryStreamMessage.PayloadOneofCase.Schema));
    }

    [Test]
    public async Task DeleteRows_NoMatchingFilter_ZeroDeleted()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        DeleteRowsRequest req = new()
        {
            Database = db,
            Table    = "users",
            Filters  = { new QueryFilter { ColumnName = "name", Op = "=", Value = Str("Nobody") } },
        };
        NonQueryReply reply = await rowsService.DeleteRows(req, Ctx());
        Assert.That(reply.AffectedRows, Is.EqualTo(0));
    }

    // ─── No filter: refused, like SQL UPDATE and DELETE without WHERE ────────

    [Test]
    public async Task UpdateRows_WithoutAFilter_IsRefused_AndTheRowIsUnchanged()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id), ["name"] = Str("Hal"), ["age"] = Int64(40), ["active"] = Bool(true) }), Ctx());

        UpdateRowsRequest req = new()
        {
            Database = db,
            Table    = "users",
            Values   = { { "age", Int64(0) } },
        };
        RpcException ex = Assert.ThrowsAsync<RpcException>(async () => await rowsService.UpdateRows(req, Ctx()))!;
        Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.InvalidArgument));
        Assert.That(ex.Trailers.GetValue("camus-error-code"), Is.EqualTo(CamusDBErrorCodes.InvalidInput));
        StringAssert.StartsWith("UPDATE requires at least one filter", ex.Status.Detail);

        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "users", id);
        ResultSchema schema = GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1);
        Assert.That(GrpcAssert.RowValues(msgs, schema)["age"].Int64Value, Is.EqualTo(40));
    }

    [Test]
    public async Task DeleteRows_WithoutAFilter_IsRefused_AndTheRowRemains()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id), ["name"] = Str("Ida"), ["age"] = Int64(41), ["active"] = Bool(true) }), Ctx());

        DeleteRowsRequest req = new() { Database = db, Table = "users" };
        RpcException ex = Assert.ThrowsAsync<RpcException>(async () => await rowsService.DeleteRows(req, Ctx()))!;
        Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.InvalidArgument));
        Assert.That(ex.Trailers.GetValue("camus-error-code"), Is.EqualTo(CamusDBErrorCodes.InvalidInput));
        StringAssert.StartsWith("DELETE requires at least one filter", ex.Status.Detail);

        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "users", id);
        GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1);
    }

    // ─── DeleteById ───────────────────────────────────────────────────────────

    [Test]
    public async Task DeleteById_ExistingRow_DeletesRow()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new() { ["id"] = Id(id), ["name"] = Str("Heidi"), ["age"] = Int64(31), ["active"] = Bool(false) }), Ctx());

        RowByIdRequest req = new() { Database = db, Table = "users", Id = id };
        NonQueryReply reply = await rowsService.DeleteById(req, Ctx());
        Assert.That(reply.AffectedRows, Is.EqualTo(1));

        // Verify gone.
        (List<QueryStreamMessage> after, _) = await QueryByIdAsync(db, "users", id);
        Assert.That(after.Count, Is.EqualTo(1));  // schema only, no row
        Assert.That(after[0].PayloadCase, Is.EqualTo(QueryStreamMessage.PayloadOneofCase.Schema));
    }

    [Test]
    public async Task DeleteById_NonExistentId_ZeroDeleted()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        RowByIdRequest req = new()
        {
            Database = db,
            Table    = "users",
            Id       = NewId(),
        };
        NonQueryReply reply = await rowsService.DeleteById(req, Ctx());
        Assert.That(reply.AffectedRows, Is.EqualTo(0));
    }

    // ─── Round-trip ───────────────────────────────────────────────────────────

    [Test]
    public async Task RoundTrip_InsertQueryUpdateDelete()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();

        // Insert.
        NonQueryReply ins = await rowsService.InsertRow(InsertReq(db, "users", new()
        {
            ["id"]     = Id(id),
            ["name"]   = Str("Ivan"),
            ["age"]    = Int64(45),
            ["active"] = Bool(true),
        }), Ctx());
        Assert.That(ins.AffectedRows, Is.EqualTo(1));

        // Query by id — verify insert visible.
        (List<QueryStreamMessage> qMsgs, _) = await QueryByIdAsync(db, "users", id);
        ResultSchema schema = GrpcAssert.AssertSchemaFirst(qMsgs, expectedRowCount: 1);
        Assert.That(GrpcAssert.RowValues(qMsgs, schema)["name"].StringValue, Is.EqualTo("Ivan"));

        // Update.
        NonQueryReply upd = await rowsService.UpdateById(new UpdateByIdRequest
        {
            Database = db, Table = "users", Id = id, Values = { { "name", Str("Ivan Updated") } }
        }, Ctx());
        Assert.That(upd.AffectedRows, Is.EqualTo(1));

        // Query again — verify update visible.
        (List<QueryStreamMessage> uMsgs, _) = await QueryByIdAsync(db, "users", id);
        ResultSchema schema2 = GrpcAssert.AssertSchemaFirst(uMsgs, expectedRowCount: 1);
        Assert.That(GrpcAssert.RowValues(uMsgs, schema2)["name"].StringValue, Is.EqualTo("Ivan Updated"));

        // Delete.
        NonQueryReply del = await rowsService.DeleteById(new RowByIdRequest { Database = db, Table = "users", Id = id }, Ctx());
        Assert.That(del.AffectedRows, Is.EqualTo(1));

        // Query — confirm deletion.
        (List<QueryStreamMessage> dMsgs, _) = await QueryByIdAsync(db, "users", id);
        Assert.That(dMsgs.Count, Is.EqualTo(1));
        Assert.That(dMsgs[0].PayloadCase, Is.EqualTo(QueryStreamMessage.PayloadOneofCase.Schema));
    }

    [Test]
    public async Task InsertRow_CausalTokenReturnedOnCommit()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        NonQueryReply reply = await rowsService.InsertRow(InsertReq(db, "users", new()
        {
            ["id"]     = Id(id),
            ["name"]   = Str("Judy"),
            ["age"]    = Int64(50),
            ["active"] = Bool(true),
        }), Ctx());

        Assert.That(reply.AffectedRows, Is.EqualTo(1));
        // Causal token fields should be non-zero after a commit.
        Assert.That(reply.CausalTokenL != 0 || reply.CausalTokenC != 0 || reply.CausalTokenN != 0, Is.True);
    }

    // ─── Primary key not named "id" (UpdateById / DeleteById) ──────────────────

    [Test]
    public async Task UpdateByIdAndDeleteById_ResolveRealPrimaryKeyColumn_NotNamedId()
    {
        // The primary-key column is 'myid', NOT 'id'. UpdateById/DeleteById must resolve the
        // real PK column from the table's index (like QueryById), not filter on a hardcoded "id".
        string db = await CreateTestDatabaseAsync();
        await sqlService.ExecuteDdl(new SqlRequest
        {
            Database = db,
            Sql = "CREATE TABLE things (myid oid PRIMARY KEY, label string(64))",
        }, Ctx());

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "things", new()
        {
            ["myid"] = Id(id),
            ["label"]     = Str("before"),
        }), Ctx());

        NonQueryReply upd = await rowsService.UpdateById(new UpdateByIdRequest
        {
            Database = db, Table = "things", Id = id, Values = { { "label", Str("after") } },
        }, Ctx());
        Assert.That(upd.AffectedRows, Is.EqualTo(1), "UpdateById must match via the real PK column 'myid'");

        (List<QueryStreamMessage> msgs, _) = await QueryByIdAsync(db, "things", id);
        ResultSchema schema = GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1);
        Assert.That(GrpcAssert.RowValues(msgs, schema)["label"].StringValue, Is.EqualTo("after"));

        NonQueryReply del = await rowsService.DeleteById(
            new RowByIdRequest { Database = db, Table = "things", Id = id }, Ctx());
        Assert.That(del.AffectedRows, Is.EqualTo(1), "DeleteById must match via the real PK column 'myid'");
    }

    // ─── Schema type fidelity + error mapping ──────────────────────────────────

    [Test]
    public async Task Query_NullInFirstRow_SchemaTypeComesFromDefinitionNotValue()
    {
        // A NULL cell has ColumnValue.Type == Null; deriving the schema type from the row value would
        // mislabel the column. The schema must come from the table definition (String here).
        string db = await CreateTestDatabaseAsync();
        await sqlService.ExecuteDdl(new SqlRequest
        {
            Database = db,
            Sql = "CREATE TABLE t (id oid PRIMARY KEY, name string(64) NULL)",
        }, Ctx());

        await rowsService.InsertRow(InsertReq(db, "t", new() { ["id"] = Id(NewId()) }), Ctx());  // name = NULL

        (List<QueryStreamMessage> msgs, _) = await QueryRowsAsync(db, "t");
        ResultSchema schema = GrpcAssert.AssertSchemaFirst(msgs, expectedRowCount: 1);

        ColumnSchema nameCol = schema.Columns.Single(c => c.Name == "name");
        Assert.That(nameCol.Type, Is.EqualTo(ColumnType.String),
            "Column type must be String from the definition, not Null from the row value");
    }

    [Test]
    public async Task Query_SchemaColumnTypesMatchTableDefinition()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        (List<QueryStreamMessage> msgs, _) = await QueryRowsAsync(db, "users");

        ResultSchema schema = msgs[0].Schema;
        Assert.That(schema.Columns.Single(c => c.Name == "id").Type, Is.EqualTo(ColumnType.Id));
        Assert.That(schema.Columns.Single(c => c.Name == "name").Type, Is.EqualTo(ColumnType.String));
        Assert.That(schema.Columns.Single(c => c.Name == "age").Type, Is.EqualTo(ColumnType.Integer64));
        Assert.That(schema.Columns.Single(c => c.Name == "active").Type, Is.EqualTo(ColumnType.Bool));
    }

    [Test]
    public void Query_UnknownDatabase_ThrowsNotFound()
    {
        RpcException ex = Assert.ThrowsAsync<RpcException>(async () =>
        {
            CapturingStreamWriter<QueryStreamMessage> writer = new();
            await rowsService.Query(new RowQueryRequest { Database = "nosuchdb", Table = "t" }, writer, Ctx());
        })!;
        Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.NotFound));
    }

    [Test]
    public async Task InsertRow_DuplicatePrimaryKey_ThrowsAlreadyExists()
    {
        string db = await CreateTestDatabaseAsync();
        await CreateTestTableAsync(db);

        string id = NewId();
        await rowsService.InsertRow(InsertReq(db, "users", new()
        {
            ["id"] = Id(id), ["name"] = Str("A"), ["age"] = Int64(1), ["active"] = Bool(true),
        }), Ctx());

        RpcException ex = Assert.ThrowsAsync<RpcException>(async () =>
            await rowsService.InsertRow(InsertReq(db, "users", new()
            {
                ["id"] = Id(id), ["name"] = Str("B"), ["age"] = Int64(2), ["active"] = Bool(false),
            }), Ctx()))!;

        Assert.That(ex.StatusCode, Is.EqualTo(StatusCode.AlreadyExists));
        Assert.That(ex.Trailers.GetValue("camus-error-code"),
            Is.EqualTo(CamusDBErrorCodes.DuplicatePrimaryKey)
              .Or.EqualTo(CamusDBErrorCodes.DuplicateUniqueKeyValue));
    }
}
