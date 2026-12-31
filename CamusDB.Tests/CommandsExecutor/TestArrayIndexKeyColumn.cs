/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// An array has no index key form, so DDL refuses an array key column by its declared type. A NULL
/// array encodes, so a check that waited for a value let an index on an empty or all-NULL column
/// through, and every later write of a non-NULL array to that column failed. These tests cover what
/// the refusal leaves behind: the column stays writable and readable, an array INCLUDE column works,
/// the create-table ticket of the HTTP endpoint refuses an array key, and an index on an array column
/// that an older version made can still be dropped. The refusal codes and messages, in both modes and
/// inside a transaction, are in <see cref="TransactionalDdlTableRefusalScenarios"/>.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestArrayIndexKeyColumn : BaseTest
{
    private const string Table = "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64, name STRING, tags ARRAY(STRING))";

    private const string ArrayKeyRefusal = "Column 'tags' has type Array which cannot be used in an index or primary key";

    private static async Task Ddl(CommandExecutor executor, DatabaseDescriptor database, string db, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task Exec(CommandExecutor executor, DatabaseDescriptor database, string db, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<Dictionary<string, ColumnValue>>> Select(CommandExecutor executor, DatabaseDescriptor database, string db, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));

            List<Dictionary<string, ColumnValue>> rows = [];
            await foreach (QueryResultRow row in cursor)
                rows.Add(new Dictionary<string, ColumnValue>(row.Row));

            return rows;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<long[]> Ids(CommandExecutor executor, DatabaseDescriptor database, string db, string sql) =>
        (await Select(executor, database, db, sql)).Select(r => r["id"].LongValue).OrderBy(id => id).ToArray();

    private static string?[] Strings(ColumnValue value) =>
        value.ArrayValues is { } elements ? elements.Select(e => e.StrValue).ToArray() : [];

    [Test]
    public async Task ARefusedIndexOnAnEmptyTable_LeavesTheArrayColumnWritableAndReadable()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, db, Table);

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => Ddl(executor, database, db, "CREATE INDEX t_tags ON t (tags)"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused!.Code, refused.Message);
        StringAssert.Contains(ArrayKeyRefusal, refused.Message);

        Assert.IsFalse(database.Schema.Tables["t"].Indexes?.Exists(ix => ix.Name == "t_tags") ?? false, "the refused index is not in the schema");
        List<Dictionary<string, ColumnValue>> shown = await Select(executor, database, db, "SHOW INDEXES FROM t");
        Assert.IsFalse(shown.Exists(r => r["Key_name"].StrValue == "t_tags"), "SHOW INDEXES does not list the refused index");

        // These are the writes and the read that an index on the column made fail.
        await Exec(executor, database, db, "INSERT INTO t (id, name) VALUES (1, 'b')");
        await Exec(executor, database, db, "INSERT INTO t (id, name, tags) VALUES (4, 'd', ARRAY['x', 'y'])");
        await Exec(executor, database, db, "UPDATE t SET tags = ARRAY['z'] WHERE id = 1");

        CollectionAssert.AreEqual(new long[] { 4 }, await Ids(executor, database, db, "SELECT id FROM t WHERE tags = ARRAY['x', 'y']"));
        CollectionAssert.AreEqual(new long[] { 1 }, await Ids(executor, database, db, "SELECT id FROM t WHERE tags = ARRAY['z']"));
    }

    [Test]
    public async Task AnArrayIncludeColumn_IsStoredAndReadThroughTheIndex()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, db, Table);
        await Exec(executor, database, db, "INSERT INTO t (id, name, tags) VALUES (1, 'a', ARRAY['p'])");

        await Ddl(executor, database, db, "CREATE INDEX k ON t (name) INCLUDE (tags)");

        await Exec(executor, database, db, "INSERT INTO t (id, name, tags) VALUES (2, 'b', ARRAY['x', 'y'])");
        await Exec(executor, database, db, "INSERT INTO t (id, name) VALUES (3, 'c')");
        await Exec(executor, database, db, "UPDATE t SET tags = ARRAY['q', 'r'] WHERE id = 1");

        List<Dictionary<string, ColumnValue>> a = await Select(executor, database, db, "SELECT name, tags FROM t WHERE name = 'a'");
        List<Dictionary<string, ColumnValue>> b = await Select(executor, database, db, "SELECT name, tags FROM t WHERE name = 'b'");
        List<Dictionary<string, ColumnValue>> c = await Select(executor, database, db, "SELECT name, tags FROM t WHERE name = 'c'");

        Assert.AreEqual(1, a.Count);
        CollectionAssert.AreEqual(new[] { "q", "r" }, Strings(a[0]["tags"]), "the update reaches the INCLUDE copy");
        Assert.AreEqual(1, b.Count);
        CollectionAssert.AreEqual(new[] { "x", "y" }, Strings(b[0]["tags"]));
        Assert.AreEqual(1, c.Count);
        Assert.AreEqual(ColumnType.Null, c[0]["tags"].Type);
    }

    /// <summary>
    /// An index entry whose array count is damaged fails the query with a corruption error, both when the
    /// query reads the array and when it skips it to reach the next INCLUDE column. A query that does not
    /// use the index still returns the row, and a rebuild of the index repairs the entry.
    /// </summary>
    [Test]
    public async Task ADamagedArrayIncludeColumn_FailsTheCoveredReadAsCorruption([Values(-1, 0x0200_0000, int.MaxValue)] int storedCount)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, db, Table);
        await Ddl(executor, database, db, "CREATE INDEX k ON t (name) INCLUDE (tags, v)");
        await Exec(executor, database, db, "INSERT INTO t (id, v, name, tags) VALUES (1, 7, 'a', ARRAY['p', 'q'])");

        const string readArray = "SELECT name, tags FROM t WHERE name = 'a'";
        const string skipArray = "SELECT name, v FROM t WHERE name = 'a'";
        CollectionAssert.AreEqual(new[] { "p", "q" }, Strings((await Select(executor, database, db, readArray)).Single()["tags"]));
        Assert.AreEqual(7, (await Select(executor, database, db, skipArray)).Single()["v"].LongValue);

        TableDescriptor table = await executor.OpenTable(new OpenTableTicket(db, "t"));
        string indexId = database.Schema.Tables["t"].Indexes!.Single(ix => ix.Name == "k").Id!;
        CompositeColumnValue key = new(new ColumnValue(ColumnType.String, "a"));

        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (ObjectIdValue rowId, ReadOnlyMemory<byte> includeTuple) = await table.Store
                .ScanIndexEquality(tx, indexId, [ColumnType.String], key, 100).SingleAsync();

            // The count is the four bytes after the type marker of the array, the first INCLUDE column.
            byte[] damaged = includeTuple.ToArray();
            BinaryPrimitives.WriteInt32LittleEndian(damaged.AsSpan(1), storedCount);
            await table.Store.PutIndexEntry(tx, indexId, key, rowId, unique: false, includeTuple: damaged);
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        foreach (string sql in new[] { readArray, skipArray })
        {
            CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => Select(executor, database, db, sql), sql);
            Assert.AreEqual(CamusDBErrorCodes.SystemSpaceCorrupt, refused!.Code, refused.Message);
        }

        CollectionAssert.AreEqual(new long[] { 1 }, await Ids(executor, database, db, "SELECT id FROM t WHERE id = 1"));

        await Ddl(executor, database, db, "DROP INDEX k ON t");
        await Ddl(executor, database, db, "CREATE INDEX k ON t (name) INCLUDE (tags, v)");
        CollectionAssert.AreEqual(new[] { "p", "q" }, Strings((await Select(executor, database, db, readArray)).Single()["tags"]));
        Assert.AreEqual(7, (await Select(executor, database, db, skipArray)).Single()["v"].LongValue);
    }

    [Test]
    public async Task AddPrimaryKey_RefusesAnArrayColumn()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, db, Table);
        await Ddl(executor, database, db, "ALTER TABLE t DROP PRIMARY KEY");

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => Ddl(executor, database, db, "ALTER TABLE t ADD PRIMARY KEY (tags)"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused!.Code, refused.Message);
        StringAssert.Contains(ArrayKeyRefusal, refused.Message);

        // The refusal leaves no half-made key, so a valid key is accepted next.
        await Ddl(executor, database, db, "ALTER TABLE t ADD PRIMARY KEY (id)");
        await Exec(executor, database, db, "INSERT INTO t (id, name, tags) VALUES (1, 'a', ARRAY['x'])");
        CollectionAssert.AreEqual(new long[] { 1 }, await Ids(executor, database, db, "SELECT id FROM t WHERE tags = ARRAY['x']"));
    }

    /// <summary>
    /// The HTTP <c>/create-table</c> endpoint builds its ticket without the SQL builder, so the validator
    /// must refuse an array primary key by itself.
    /// </summary>
    [Test]
    public async Task ACreateTableTicket_RefusesAnArrayPrimaryKey()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        CreateTableTicket ticket = new(
            databaseName: db,
            tableName: "t",
            columns: [new ColumnInfo("tags", ColumnType.Array, arrayElementType: ColumnType.Integer64)],
            constraints: [new ConstraintInfo(ConstraintType.PrimaryKey, CamusDBConstants.PrimaryKeyInternalName, [new ColumnIndexInfo("tags", OrderType.Ascending)])],
            ifNotExists: false);

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => executor.CreateTable(ticket));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused!.Code, refused.Message);
        StringAssert.Contains(ArrayKeyRefusal, refused.Message);
        Assert.IsFalse(database.Schema.Tables.ContainsKey("t"));
    }

    /// <summary>
    /// An older version accepted an index on an array column of an empty or all-NULL table. The test
    /// plants that state in the stored schema: it builds an index on an all-NULL INT64 column, points
    /// the stored index at the array column, and reopens the database. A NULL of either type encodes as
    /// the same NULL marker, so the index entries on disk are the ones that older index has.
    /// </summary>
    [Test]
    public async Task AnIndexOnAnArrayColumnFromAnOlderVersion_CanBeDropped()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, db, Table);
        await Exec(executor, database, db, "INSERT INTO t (id, name) VALUES (1, 'a')");
        await Ddl(executor, database, db, "CREATE INDEX k ON t (v)");

        TableSchema schema = database.Schema.Tables["t"];
        string tagsId = schema.Columns!.Find(c => c.Name == "tags")!.Id!;

        schema.ReplaceIndexes(
            ix => ix.Name == "k",
            index => new TableIndexSchema(index.Id, index.Name, [tagsId], index.Type, index.State, index.StartOffset));
        await executor.Catalogs.PersistFullSchemaCheckpointAsync(database);

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        database = await executor.OpenDatabase(db);

        // The planted state has the defect: a write of a non-NULL array fails in the index encoder.
        CamusDBException? encoder = Assert.ThrowsAsync<CamusDBException>(() =>
            Exec(executor, database, db, "INSERT INTO t (id, name, tags) VALUES (2, 'b', ARRAY['x'])"));
        StringAssert.Contains("Array columns are not indexable", encoder!.Message);

        await Ddl(executor, database, db, "DROP INDEX k ON t");

        Assert.IsFalse(database.Schema.Tables["t"].Indexes?.Exists(ix => ix.Name == "k") ?? false);
        await Exec(executor, database, db, "INSERT INTO t (id, name, tags) VALUES (2, 'b', ARRAY['x'])");
        await Exec(executor, database, db, "UPDATE t SET tags = ARRAY['y'] WHERE id = 1");
        CollectionAssert.AreEqual(new long[] { 2 }, await Ids(executor, database, db, "SELECT id FROM t WHERE tags = ARRAY['x']"));
        CollectionAssert.AreEqual(new long[] { 1 }, await Ids(executor, database, db, "SELECT id FROM t WHERE tags = ARRAY['y']"));
    }
}
