/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The names of an index and of its key columns ignore letter case, and a key names each column once. The
/// SQL statements, in both modes and inside a transaction, are in <see cref="TransactionalDdlTableRefusalScenarios"/>.
/// These tests cover the tickets of the HTTP endpoints, which the SQL builders do not build, and two stored
/// states that an earlier version made and that the statements refuse today: an index key with a repeated
/// column, and two indexes whose names differ only in letter case.
/// </summary>
internal abstract class IndexKeyColumnNameScenarios : SharedNodeBaseTest
{
    protected abstract bool ClusterMode { get; }

    /// <summary>The warnings of the last engine this fixture built.</summary>
    private WarningRecorder? warnings;

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        warnings = new WarningRecorder(logger);
        return new(new CommandValidator(options), new CatalogsManager(logger), warnings, options,
            sharedNode: SharedNode, registry: sharedRegistry!, isClusterMode: ClusterMode);
    }

    /// <summary>
    /// Keeps the text of each warning that the engine logs, and passes every entry on to the test logger.
    /// The console output of a test run does not keep the warnings, so a test reads them here.
    /// </summary>
    private sealed class WarningRecorder(ILogger<ICamusDB> inner) : ILogger<ICamusDB>
    {
        public ConcurrentQueue<string> Texts { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => inner.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning || inner.IsEnabled(logLevel);

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel >= LogLevel.Warning)
                Texts.Enqueue(formatter(state, exception));

            inner.Log(logLevel, eventId, state, exception, formatter);
        }
    }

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

    private static async Task<string> ShowCreateTable(CommandExecutor executor, DatabaseDescriptor database, string db) =>
        (await Select(executor, database, db, "SHOW CREATE TABLE t")).Single()["Create Table"].StrValue!;

    private static string[] IndexNames(DatabaseDescriptor database) =>
        [.. (database.Schema.Tables["t"].Indexes ?? []).Select(ix => ix.Name)];

    private static async Task<int> CountKeysAsync(DatabaseDescriptor database, string keySpace)
    {
        int count = 0;
        await foreach ((string _, ReadOnlyKeyValueEntry entry) in database.Kahuna.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, keySpace, null, true, null, true, 256, HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None))
        {
            if (entry.Value is not null)
                count++;
        }

        return count;
    }

    /// <summary>
    /// Writes <paramref name="change"/> into the stored schema of table t and reopens the database, so the
    /// schema loads from the checkpoint as it does after an upgrade.
    /// </summary>
    private static async Task<DatabaseDescriptor> PlantAndReopenAsync(CommandExecutor executor, DatabaseDescriptor database, string db, Predicate<TableIndexSchema> match, Func<TableIndexSchema, TableIndexSchema> change)
    {
        Assert.IsTrue(database.Schema.Tables["t"].ReplaceIndexes(match, change), "the planted index exists");
        await executor.Catalogs.PersistFullSchemaCheckpointAsync(database);

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        return await executor.OpenDatabase(db);
    }

    /// <summary>
    /// Writes the stored definition of table t with <paramref name="change"/> applied, as an earlier version
    /// wrote it, and reopens the database. A checkpoint write cannot plant an index list that today's rule
    /// refuses, because it stores a copy built through the <see cref="TableSchema.Indexes"/> setter. So the
    /// test applies the change to that copy, which bypasses the setter, and writes the table key itself.
    /// </summary>
    private static async Task<DatabaseDescriptor> PlantStoredListAndReopenAsync(CommandExecutor executor, DatabaseDescriptor database, string db, Predicate<TableIndexSchema> match, Func<TableIndexSchema, TableIndexSchema> change)
    {
        TableSchema stored = SchemaMetaStore.WithoutHistory(database.Schema.Tables["t"]);
        Assert.IsTrue(stored.ReplaceIndexes(match, change), "the planted index exists");
        byte[] bytes = MetaJsonSerializer.Serialize(stored, MetaJsonContext.Default.TableSchema);

        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await MetaKeyWriter.WriteMetaKey(database.Kahuna.Kahuna, tx, MetaKeys.TableKey(database.Id, stored.Id!), bytes);
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        return await executor.OpenDatabase(db);
    }

    private static ColumnInfo[] Columns() =>
    [
        new ColumnInfo("id", ColumnType.Integer64),
        new ColumnInfo("v", ColumnType.Integer64),
        new ColumnInfo("w", ColumnType.Integer64),
    ];

    private static ConstraintInfo PrimaryKey(params string[] columns) =>
        new(ConstraintType.PrimaryKey, CamusDBConstants.PrimaryKeyInternalName, [.. columns.Select(c => new ColumnIndexInfo(c, OrderType.Ascending))]);

    private static ConstraintInfo Key(string name, params string[] columns) =>
        new(ConstraintType.IndexMulti, name, [.. columns.Select(c => new ColumnIndexInfo(c, OrderType.Ascending))]);

    private static CreateTableTicket CreateTicket(string db, params ConstraintInfo[] constraints) =>
        new(databaseName: db, tableName: "t", columns: Columns(), constraints: constraints, ifNotExists: false);

    [Test]
    public async Task ACreateTableTicket_ResolvesKeyColumnsInAnotherCase()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await executor.CreateTable(CreateTicket(db, PrimaryKey("ID"), Key("k", "V")));
        await Exec(executor, database, db, "INSERT INTO t (id, v, w) VALUES (1, 5, 7), (2, 6, 8)");

        CollectionAssert.AreEqual(new long[] { 2 }, await Ids(executor, database, db, "SELECT id FROM t@{FORCE_INDEX=k} WHERE v = 6"));
        string ddl = await ShowCreateTable(executor, database, db);
        StringAssert.Contains("PRIMARY KEY (`id`)", ddl);
        StringAssert.Contains("KEY `k` (`v`)", ddl);
    }

    [TestCase("v", "V", "Index 'k' names column 'V' more than once")]
    [TestCase("v", "v", "Index 'k' names column 'v' more than once")]
    public async Task ACreateTableTicket_RefusesARepeatedKeyColumn(string first, string second, string reason)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => executor.CreateTable(CreateTicket(db, PrimaryKey("id"), Key("k", first, second))));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused!.Code, refused.Message);
        StringAssert.Contains(reason, refused.Message);

        refused = Assert.ThrowsAsync<CamusDBException>(() => executor.CreateTable(CreateTicket(db, PrimaryKey(first, second))));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused!.Code, refused.Message);
        StringAssert.Contains($"Primary key names column '{second}' more than once", refused.Message);

        Assert.IsFalse(database.Schema.Tables.ContainsKey("t"));
    }

    [Test]
    public async Task AnAlterIndexTicket_RefusesARepeatedKeyColumnAndAnIncludeColumnInAnotherCase()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await executor.CreateTable(CreateTicket(db, PrimaryKey("id")));

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => executor.AlterIndex(new AlterIndexTicket(
            db, "t", "k", [new ColumnIndexInfo("v", OrderType.Ascending), new ColumnIndexInfo("V", OrderType.Descending)], AlterIndexOperation.AddIndex)));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused!.Code, refused.Message);
        StringAssert.Contains("Index 'k' names column 'V' more than once", refused.Message);

        refused = Assert.ThrowsAsync<CamusDBException>(() => executor.AlterIndex(new AlterIndexTicket(
            db, "t", "k", [new ColumnIndexInfo("v", OrderType.Ascending)], AlterIndexOperation.AddUniqueIndex, includeColumns: ["w", "W"])));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused!.Code, refused.Message);
        StringAssert.Contains("Duplicate INCLUDE column 'W' on index 'k'", refused.Message);

        Assert.IsFalse(database.Schema.Tables["t"].Indexes?.Exists(ix => ix.Name == "k") ?? false, "no refused index is in the schema");

        // A key and an INCLUDE column in another letter case resolve to the declared columns.
        await executor.AlterIndex(new AlterIndexTicket(
            db, "t", "k", [new ColumnIndexInfo("V", OrderType.Ascending)], AlterIndexOperation.AddUniqueIndex, includeColumns: ["W"]));
        await Exec(executor, database, db, "INSERT INTO t (id, v, w) VALUES (1, 5, 7)");

        List<Dictionary<string, ColumnValue>> found = await Select(executor, database, db, "SELECT w FROM t@{FORCE_INDEX=k} WHERE v = 5");
        Assert.AreEqual(7, found.Single()["w"].LongValue);
        StringAssert.Contains("UNIQUE KEY `k` (`v`) INCLUDE (`w`)", await ShowCreateTable(executor, database, db));
    }

    /// <summary>
    /// An earlier version accepted a key that names one column twice. The test plants that state in the
    /// stored schema: it builds an index on (v, w) over rows where v equals w, points the second key column
    /// of the stored index at v, and reopens the database. The two keys encode the same values, so the
    /// index entries on disk are the ones that the older index has.
    /// </summary>
    [Test]
    public async Task AnIndexWithARepeatedKeyColumnFromAnEarlierVersion_StaysUsableAndCanBeDropped()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, db, "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64, w INT64)");
        await Exec(executor, database, db, "INSERT INTO t (id, v, w) VALUES (1, 5, 5), (2, 6, 6)");
        await Ddl(executor, database, db, "CREATE INDEX k ON t (v, w)");

        string vId = database.Schema.Tables["t"].Columns!.Find(c => c.Name == "v")!.Id!;
        database = await PlantAndReopenAsync(executor, database, db,
            ix => ix.Name == "k",
            index => new TableIndexSchema(index.Id, index.Name, [vId, vId], index.Type, index.State, index.StartOffset));

        StringAssert.Contains("KEY `k` (`v`, `v`)", await ShowCreateTable(executor, database, db), "the stored index loads");

        await Exec(executor, database, db, "INSERT INTO t (id, v, w) VALUES (3, 9, 1)");
        await Exec(executor, database, db, "UPDATE t SET v = 7 WHERE id = 2");

        CollectionAssert.AreEqual(new long[] { 1 }, await Ids(executor, database, db, "SELECT id FROM t@{FORCE_INDEX=k} WHERE v = 5"));
        CollectionAssert.AreEqual(new long[] { 2 }, await Ids(executor, database, db, "SELECT id FROM t@{FORCE_INDEX=k} WHERE v = 7"));
        CollectionAssert.AreEqual(new long[] { 3 }, await Ids(executor, database, db, "SELECT id FROM t@{FORCE_INDEX=k} WHERE v = 9"));
        CollectionAssert.IsEmpty(await Ids(executor, database, db, "SELECT id FROM t@{FORCE_INDEX=k} WHERE v = 6"), "the update moved the entry");

        await Ddl(executor, database, db, "DROP INDEX k ON t");

        Assert.IsFalse(database.Schema.Tables["t"].Indexes?.Exists(ix => ix.Name == "k") ?? false);
        CollectionAssert.AreEqual(new long[] { 1, 2, 3 }, await Ids(executor, database, db, "SELECT id FROM t"));
    }

    /// <summary>
    /// An earlier version accepted <c>UNIQUE KEY k (v), KEY K (w)</c> in CREATE TABLE. The table descriptor
    /// kept only K, so writes never reached k. The test plants that state: it creates the table with
    /// <c>UNIQUE KEY k (v), KEY k2 (w)</c>, writes the stored table key with k2 renamed to K before a row is
    /// written, and reopens.
    /// The load removes the definition of k. Before this rule, a statement that named k or K reached the
    /// stored k, which has no entries: a RENAME then made that empty index visible, and a DROP removed both
    /// definitions and purged only the key space of K.
    /// </summary>
    [Test]
    public async Task TwoStoredIndexesWhoseNamesDifferOnlyInCase_LoadAsTheLaterOne()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, db, "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64, w INT64, UNIQUE KEY k (v), KEY k2 (w))");

        TableIndexSchema removed = database.Schema.Tables["t"].Indexes!.Single(ix => ix.Name == "k");
        TableDescriptor before = await executor.OpenTable(new OpenTableTicket(db, "t"));
        string removedKeySpace = before.Store.IndexKeySpace(removed.KvId);

        database = await PlantStoredListAndReopenAsync(executor, database, db,
            ix => ix.Name == "k2",
            index => new TableIndexSchema(index.Id, "K", index.ColumnIds, index.Type, index.State, index.StartOffset));

        CollectionAssert.AreEqual(new[] { CamusDBConstants.PrimaryKeyInternalName, "K" }, IndexNames(database), "the load keeps the later definition only");
        string ddl = await ShowCreateTable(executor, database, db);
        StringAssert.Contains("KEY `K` (`w`)", ddl);
        StringAssert.DoesNotContain("(`v`)", ddl);

        // The table open logs the removed definition one time, with its columns, for the operator.
        string[] logged = [.. warnings!.Texts.Where(text => text.Contains("differs only in letter case", StringComparison.Ordinal))];
        Assert.AreEqual(1, logged.Length, string.Join(" | ", logged));
        StringAssert.Contains("Table t stored index k (v) next to index K", logged[0]);

        // The unique rule of the removed index is gone, as SHOW CREATE TABLE says.
        await Exec(executor, database, db, "INSERT INTO t (id, v, w) VALUES (1, 5, 7), (2, 5, 8)");
        CollectionAssert.AreEqual(new long[] { 2 }, await Ids(executor, database, db, "SELECT id FROM t@{FORCE_INDEX=k} WHERE w = 8"));

        // A name in any letter case reaches K. Before the rule, this RENAME reached the empty k.
        await Ddl(executor, database, db, "ALTER TABLE t RENAME INDEX k TO kw");
        CollectionAssert.AreEqual(new[] { CamusDBConstants.PrimaryKeyInternalName, "kw" }, IndexNames(database));

        // The checkpoint of the RENAME holds the clean list, so a second load finds nothing to remove.
        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        database = await executor.OpenDatabase(db);
        CollectionAssert.AreEqual(new[] { CamusDBConstants.PrimaryKeyInternalName, "kw" }, IndexNames(database));
        Assert.IsNull(database.Schema.Tables["t"].TakeRemovedIndexNameCollisions(), "the stored list has no collision");

        await Exec(executor, database, db, "INSERT INTO t (id, v, w) VALUES (3, 6, 9)");
        CollectionAssert.AreEqual(new long[] { 1 }, await Ids(executor, database, db, "SELECT id FROM t@{FORCE_INDEX=kw} WHERE w = 7"));
        CollectionAssert.AreEqual(new long[] { 3 }, await Ids(executor, database, db, "SELECT id FROM t@{FORCE_INDEX=kw} WHERE w = 9"));
        Assert.AreEqual(0, await CountKeysAsync(database, removedKeySpace), "no write reached the removed index");

        // The operator creates the removed index again under its name, and the build covers every row.
        await Ddl(executor, database, db, "CREATE INDEX k ON t (v)");
        CollectionAssert.AreEqual(new long[] { 1, 2 }, await Ids(executor, database, db, "SELECT id FROM t@{FORCE_INDEX=k} WHERE v = 5"));

        await Ddl(executor, database, db, "DROP INDEX kw ON t");
        await Ddl(executor, database, db, "DROP INDEX k ON t");
        CollectionAssert.AreEqual(new[] { CamusDBConstants.PrimaryKeyInternalName }, IndexNames(database));
    }

    [Test]
    public void TheIndexListSetter_KeepsTheLaterOfTwoNamesThatDifferOnlyInCase()
    {
        TableIndexSchema pk = new("1", CamusDBConstants.PrimaryKeyInternalName, ["c1"], IndexType.Unique, SchemaElementState.Public);
        TableIndexSchema first = new("2", "k", ["c2"], IndexType.Unique, SchemaElementState.Public);
        TableIndexSchema other = new("3", "x", ["c3"], IndexType.Multi, SchemaElementState.Public);
        TableIndexSchema second = new("4", "K", ["c3"], IndexType.Multi, SchemaElementState.Public);
        TableIndexSchema third = new("5", "k", ["c1"], IndexType.Multi, SchemaElementState.Public);

        TableSchema clean = new() { Name = "t" };
        List<TableIndexSchema> cleanList = [pk, first, other];
        clean.Indexes = cleanList;
        Assert.AreSame(cleanList, clean.Indexes, "a list with no collision is kept as it is");
        Assert.IsNull(clean.TakeRemovedIndexNameCollisions());

        TableSchema collided = new() { Name = "t" };
        collided.Indexes = [pk, first, other, second, third];
        CollectionAssert.AreEqual(new[] { pk, other, third }, collided.Indexes, "the last of the names is kept, in list order");
        CollectionAssert.AreEqual(new[] { first, second }, collided.TakeRemovedIndexNameCollisions());
        Assert.IsNull(collided.TakeRemovedIndexNameCollisions(), "the record is taken one time");
    }
}

/// <summary><see cref="IndexKeyColumnNameScenarios"/> on a standalone engine.</summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestIndexKeyColumnNamesStandalone : IndexKeyColumnNameScenarios
{
    protected override bool ClusterMode => false;
}

/// <summary><see cref="IndexKeyColumnNameScenarios"/> on an engine in cluster mode.</summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestIndexKeyColumnNamesCluster : IndexKeyColumnNameScenarios
{
    protected override bool ClusterMode => true;
}
