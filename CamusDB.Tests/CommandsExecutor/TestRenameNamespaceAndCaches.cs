/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Statistics.Models;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A rename of a table, a materialized view, a view, a sequence or a column must respect the one
/// relation namespace, accept a change of letter case only, and leave no stale entry in a cache of
/// another node. Cluster mode; each case runs on one node of the shared Kahuna store.
/// </summary>
[NonParallelizable]
public class TestRenameNamespaceAndCaches : SetOperationsTestBase
{
    private static async Task<List<string>> Names(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql, string column)
    {
        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, sql);
        return rows.Select(r => r.Row[column].StrValue!).ToList();
    }

    private static async Task<CamusDBException> DdlFails(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql, string code)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(
            async () => await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null)), sql);
        await database.Transactions.RollbackIfNotCompletedAsync(tx);

        Assert.AreEqual(code, ex!.Code, sql + ": " + ex.Message);
        return ex;
    }

    [Test]
    public async Task ATableRename_OntoTheNameOfAView_IsRefused()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL, x INT64 NULL)");
        await ExecDdl(executor, database, dbname, "CREATE TABLE src (id INT64 PRIMARY KEY NOT NULL, z INT64 NULL)");
        await ExecDdl(executor, database, dbname, "CREATE VIEW w AS SELECT id, z FROM src");

        CamusDBException ex = await DdlFails(executor, database, dbname, "ALTER TABLE t RENAME TO w", CamusDBErrorCodes.ViewAlreadyExists);
        StringAssert.Contains("'w'", ex.Message);

        // Both names still answer for their own relation.
        Assert.AreEqual(0, (await ExecQuery(executor, database, dbname, "SELECT x FROM t")).Count);
        Assert.AreEqual(0, (await ExecQuery(executor, database, dbname, "SELECT z FROM w")).Count);
    }

    [Test]
    public async Task ATableRename_OntoTheNameOfASequence_IsRefused()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL, x INT64 NULL)");
        await ExecDdl(executor, database, dbname, "CREATE SEQUENCE s");

        await DdlFails(executor, database, dbname, "ALTER TABLE t RENAME TO s", CamusDBErrorCodes.SequenceAlreadyExists);

        Assert.IsTrue(database.Schema.Tables.ContainsKey("t"));
        Assert.IsTrue(database.Schema.Sequences.ContainsKey("s"));
    }

    [Test]
    public async Task AMaterializedViewRename_OntoTheNameOfAViewOrASequence_IsRefused()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE src (id INT64 PRIMARY KEY NOT NULL, z INT64 NULL)");
        await ExecDdl(executor, database, dbname, "CREATE MATERIALIZED VIEW mv AS SELECT id, z FROM src");
        await ExecDdl(executor, database, dbname, "CREATE VIEW w AS SELECT id FROM src");
        await ExecDdl(executor, database, dbname, "CREATE SEQUENCE s");

        await DdlFails(executor, database, dbname, "ALTER MATERIALIZED VIEW mv RENAME TO w", CamusDBErrorCodes.ViewAlreadyExists);
        await DdlFails(executor, database, dbname, "ALTER MATERIALIZED VIEW mv RENAME TO s", CamusDBErrorCodes.SequenceAlreadyExists);

        Assert.IsTrue(database.Schema.Tables.ContainsKey("mv"));
    }

    [Test]
    public async Task ATableRename_ThatChangesOnlyTheLetterCase_TakesTheNewSpelling()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE orders (id INT64 PRIMARY KEY NOT NULL, x INT64 NULL)");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO orders (id, x) VALUES (1, 10)");

        await ExecDdl(executor, database, dbname, "ALTER TABLE orders RENAME TO Orders");

        Assert.AreEqual("Orders", database.Schema.Tables["orders"].Name);
        CollectionAssert.Contains(await Names(executor, database, dbname, "SHOW TABLES", "tables"), "Orders");
        CollectionAssert.AreEqual(new long?[] { 10 }, await Longs(executor, database, dbname, "SELECT x FROM orders", "x"));
        CollectionAssert.AreEqual(new long?[] { 10 }, await Longs(executor, database, dbname, "SELECT x FROM ORDERS", "x"));

        // The same spelling is still the same name.
        await DdlFails(executor, database, dbname, "ALTER TABLE orders RENAME TO Orders", CamusDBErrorCodes.InvalidInput);
    }

    [Test]
    public async Task AColumnRename_ThatChangesOnlyTheLetterCase_TakesTheNewSpelling()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL, total INT64 NULL)");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO t (id, total) VALUES (1, 7)");

        await ExecDdl(executor, database, dbname, "ALTER TABLE t RENAME COLUMN total TO Total");

        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, "SELECT * FROM t");
        CollectionAssert.Contains(rows[0].Row.Keys, "Total");
        CollectionAssert.AreEqual(new long?[] { 7 }, await Longs(executor, database, dbname, "SELECT total FROM t", "total"));
    }

    [Test]
    public async Task AViewAndASequenceRename_ThatChangeOnlyTheLetterCase_TakeTheNewSpelling()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE src (id INT64 PRIMARY KEY NOT NULL, z INT64 NULL)");
        await ExecDdl(executor, database, dbname, "CREATE VIEW v AS SELECT id, z FROM src");
        await ExecDdl(executor, database, dbname, "CREATE SEQUENCE s");

        await ExecDdl(executor, database, dbname, "ALTER VIEW v RENAME TO V");
        await ExecDdl(executor, database, dbname, "ALTER SEQUENCE s RENAME TO S");

        Assert.AreEqual("V", database.Schema.Views["v"].Name);
        Assert.AreEqual("S", database.Schema.Sequences["s"].Name);
        Assert.AreEqual(0, (await ExecQuery(executor, database, dbname, "SELECT z FROM v")).Count);
    }

    [Test]
    public async Task AColumnRename_KeepsTheStatisticsOfTheColumn()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE st (id INT64 PRIMARY KEY NOT NULL, year INT64 NOT NULL)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX st_year ON st (year)");
        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO st (id, year) VALUES (1, 2001), (2, 2002), (3, 2003), (4, 2003), (5, 2005)");
        await ExecQuery(executor, database, dbname, "ANALYZE st");

        TableDescriptor before = await executor.OpenTable(new OpenTableTicket(dbname, "st"));
        Assert.IsNotNull(executor.Statistics.GetColumnHistogram(database, before, "year"));
        Assert.IsNotNull(executor.Statistics.GetColumnNdv(database, before, "year"));

        await ExecDdl(executor, database, dbname, "ALTER TABLE st RENAME COLUMN year TO yr");
        TableDescriptor after = await executor.OpenTable(new OpenTableTicket(dbname, "st"));

        Assert.IsNotNull(executor.Statistics.GetColumnHistogram(database, after, "yr"), "the histogram follows the column");
        Assert.IsNotNull(executor.Statistics.GetColumnNdv(database, after, "yr"), "the NDV follows the column");
        Assert.IsNull(executor.Statistics.GetColumnNdv(database, after, "year"));

        // A new column under the old name has no statistics of its own yet.
        await ExecDdl(executor, database, dbname, "ALTER TABLE st ADD COLUMN year INT64 NULL");
        TableDescriptor added = await executor.OpenTable(new OpenTableTicket(dbname, "st"));
        Assert.IsNull(executor.Statistics.GetColumnHistogram(database, added, "year"), "a new column must not take the statistics of a renamed one");
        Assert.IsNull(executor.Statistics.GetColumnNdv(database, added, "year"));
    }

    [Test]
    public async Task AColumnRename_KeepsTheStatisticsOfTheColumn_AfterAReloadFromStorage()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE sr (id INT64 PRIMARY KEY NOT NULL, a INT64 NOT NULL, b INT64 NOT NULL)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX sr_ab ON sr (a, b)");
        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO sr (id, a, b) VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30), (4, 3, 40)");
        await ExecQuery(executor, database, dbname, "ANALYZE sr");

        await ExecDdl(executor, database, dbname, "ALTER TABLE sr RENAME COLUMN a TO a2");
        TableDescriptor table = await executor.OpenTable(new OpenTableTicket(dbname, "sr"));
        await executor.Statistics.FlushAsync(database, table);

        executor.Statistics.EvictForTesting(database, table);
        await executor.Statistics.LoadByIdAsync(database, table.Id);

        Assert.IsNotNull(executor.Statistics.GetColumnHistogram(database, table, "a2"), "the stored histogram follows the column");
        Assert.IsNotNull(executor.Statistics.GetColumnNdv(database, table, "a2"));
        Assert.IsNotNull(executor.Statistics.GetColumnMinMax(database, table, "a2"), "the stored bounds follow the column");
        Assert.IsNotNull(executor.Statistics.GetKeyNdv(database, table, ["a2", "b"]), "the key-tuple NDV follows the column");
        Assert.IsNull(executor.Statistics.GetColumnNdv(database, table, "a"));
    }

    [Test]
    public async Task AColumnRename_ShowsTheStatisticsUnderTheNewName()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE ss (id INT64 PRIMARY KEY NOT NULL, a INT64 NOT NULL, b INT64 NOT NULL)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX ss_ab ON ss (a, b)");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO ss (id, a, b) VALUES (1, 1, 10), (2, 2, 20), (3, 3, 30)");
        await ExecQuery(executor, database, dbname, "ANALYZE ss");
        await ExecDdl(executor, database, dbname, "ALTER TABLE ss RENAME COLUMN a TO a2");

        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, "SHOW STATISTICS FOR ss");

        QueryResultRow? column = rows.FirstOrDefault(r => r.Row["kind"].StrValue == "column" && r.Row["target"].StrValue == "a2");
        Assert.IsNotNull(column, "the renamed column shows its statistics");
        Assert.IsFalse(rows.Any(r => r.Row["target"].StrValue == "a"), "the old name is gone");
        Assert.IsTrue(rows.Any(r => r.Row["kind"].StrValue == "key" && r.Row["target"].StrValue == "a2,b"),
            "a key tuple shows the current column names");
    }

    [Test]
    public void AStatisticsBlobKeyedByName_IsReadWithTheColumnIds()
    {
        List<TableColumnSchema> columns =
        [
            new("1", "id", ColumnType.Integer64, notNull: true, defaultValue: null),
            new("2", "yr", ColumnType.Integer64, notNull: true, defaultValue: null),
        ];

        TableStatistics legacy = new()
        {
            ColumnNdv = new Dictionary<string, long> { ["yr"] = 4, ["gone"] = 9 },
            ColumnNullFraction = new Dictionary<string, double> { ["YR"] = 0.25 },
            KeyNdv = new Dictionary<string, long> { ["yr,id"] = 5, ["gone,id"] = 7 },
            // A node that predates id keys writes back the id keys it read, without the marker.
            ColumnStats = new Dictionary<string, ColumnMinMax> { ["#2"] = new ColumnMinMax(), ["#9"] = new ColumnMinMax() },
        };

        TableStatistics read = Core.Statistics.StatisticsColumnKeys.Normalize(legacy, columns);

        Assert.AreEqual(TableStatistics.ColumnIdKeys, read.ColumnKeyForm);
        CollectionAssert.AreEquivalent(new[] { "#2" }, read.ColumnNdv!.Keys, "a name no column holds is dropped");
        Assert.AreEqual(4, read.ColumnNdv["#2"]);
        Assert.AreEqual(0.25, read.ColumnNullFraction!["#2"], "names match without regard to letter case");
        CollectionAssert.AreEquivalent(new[] { "#2,#1" }, read.KeyNdv!.Keys);
        CollectionAssert.AreEquivalent(new[] { "#2" }, read.ColumnStats!.Keys, "an id key of a live column stays; one of a dropped column goes");

        // A blob already keyed by id is read as it is.
        Assert.AreSame(read, Core.Statistics.StatisticsColumnKeys.Normalize(read, columns));
    }

    [Test]
    public async Task ARenameOfTheSourceTable_ConvertsATextBoundMaterializedViewBody()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE src (id INT64 PRIMARY KEY NOT NULL, z INT64 NULL)");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO src (id, z) VALUES (1, 5)");
        await ExecDdl(executor, database, dbname, "CREATE MATERIALIZED VIEW mv AS SELECT id, z FROM src");

        // A body written before bodies were bound to relation ids names its source in text.
        TableSchema mv = database.Schema.Tables["mv"];
        mv.ViewDefinition!.Sql = "SELECT id, z FROM src";

        await ExecDdl(executor, database, dbname, "ALTER TABLE src RENAME TO src2");

        StringAssert.DoesNotContain("FROM src ", database.Schema.Tables["mv"].ViewDefinition!.Sql + " ");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO src2 (id, z) VALUES (2, 6)");
        await ExecDdl(executor, database, dbname, "REFRESH MATERIALIZED VIEW mv");
        CollectionAssert.AreEqual(new long?[] { 5, 6 }, await SortedLongs(executor, database, dbname, "SELECT z FROM mv", "z"));
    }

    [Test]
    public void AnIndexRename_OfAnIndexWithNoId_IsRefused()
    {
        Schema schema = new();
        TableSchema table = new()
        {
            Id = "T1",
            Name = "t",
            Columns = [new TableColumnSchema("c1", "id", ColumnType.Integer64, notNull: true, defaultValue: null)],
        };
        table.Indexes = [new TableIndexSchema(id: null, "legacy", ["c1"], IndexType.Multi, SchemaElementState.Public)];
        schema.Tables.Add("t", table);

        CamusDBException ex = Assert.Throws<CamusDBException>(() => IndexDeltaApplier.ApplyRenameIndex(schema, new SchemaRenamePayload
        {
            Kind = SchemaRenameKind.Index,
            TableName = "t",
            ElementName = "legacy",
            NewName = "renamed",
        }))!;

        StringAssert.Contains("legacy", ex.Message);
        Assert.AreEqual("legacy", table.Indexes![0].Name, "the index keeps its name and with it its key space");
    }
}

/// <summary>
/// The rename cases on two engines over one shared Kahuna store: node A renames and node B, which read
/// through the old name first, must stop answering to it. Each engine keeps its own descriptor cache,
/// bound-query cache and query result cache, so only the replicated apply can reach B.
/// </summary>
[NonParallelizable]
public class TestRenameSeenByAnotherNode : SetOperationsTestBase
{
    private async Task<CommandExecutor> OpenSecondNodeAsync()
    {
        DatabaseRegistry registry = await DatabaseRegistry.OpenAsync(SharedNode, Options, isClusterMode: true);
        return new CommandExecutor(new CommandValidator(Options), new CatalogsManager(logger), logger, Options,
            sharedNode: SharedNode, registry: registry, isClusterMode: true,
            cache: new QueryResultCache(Options, sweepIntervalMs: -1));
    }

    private static async Task<int> CachedCount(CommandExecutor executor, string dbname, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        return (await ExecQuery(executor, database, dbname, sql)).Count;
    }

    private static async Task Fails(CommandExecutor executor, string dbname, string sql, string code)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        await AssertFails(executor, database, dbname, sql, code);
    }

    [Test]
    public async Task ATableRename_OnOneNode_RetiresTheOldNameOnTheOther()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor nodeA) = await CreateDatabase();
        await ExecDdl(nodeA, database, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL, x INT64 NULL)");
        await ExecNonQuery(nodeA, database, dbname, "INSERT INTO t (id, x) VALUES (1, 1)");

        await using CommandExecutor nodeB = await OpenSecondNodeAsync();
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT * FROM t"));
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT * FROM t {cache=rename_t}"));

        await ExecDdl(nodeA, database, dbname, "ALTER TABLE t RENAME TO u");

        await Fails(nodeB, dbname, "SELECT * FROM t", CamusDBErrorCodes.TableDoesntExist);
        await Fails(nodeB, dbname, "SELECT * FROM t {cache=rename_t}", CamusDBErrorCodes.TableDoesntExist);
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT * FROM u"));
    }

    [Test]
    public async Task AColumnRename_OnOneNode_RetiresTheOldNameOnTheOther()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor nodeA) = await CreateDatabase();
        await ExecDdl(nodeA, database, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL, x INT64 NULL)");
        await ExecNonQuery(nodeA, database, dbname, "INSERT INTO t (id, x) VALUES (1, 1)");

        await using CommandExecutor nodeB = await OpenSecondNodeAsync();
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT x FROM t"));
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT x FROM t {cache=rename_c}"));

        await ExecDdl(nodeA, database, dbname, "ALTER TABLE t RENAME COLUMN x TO y");

        await Fails(nodeB, dbname, "SELECT x FROM t", CamusDBErrorCodes.UnknownColumn);
        await Fails(nodeB, dbname, "SELECT x FROM t {cache=rename_c}", CamusDBErrorCodes.UnknownColumn);
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT y FROM t"));
    }

    [Test]
    public async Task AViewRename_OnOneNode_RetiresTheOldNameOnTheOther()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor nodeA) = await CreateDatabase();
        await ExecDdl(nodeA, database, dbname, "CREATE TABLE src (id INT64 PRIMARY KEY NOT NULL, z INT64 NULL)");
        await ExecNonQuery(nodeA, database, dbname, "INSERT INTO src (id, z) VALUES (1, 1)");
        await ExecDdl(nodeA, database, dbname, "CREATE VIEW v AS SELECT id, z FROM src");

        await using CommandExecutor nodeB = await OpenSecondNodeAsync();
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT * FROM v"));
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT * FROM v {cache=rename_v}"));

        await ExecDdl(nodeA, database, dbname, "ALTER VIEW v RENAME TO w");

        await Fails(nodeB, dbname, "SELECT * FROM v", CamusDBErrorCodes.TableDoesntExist);
        await Fails(nodeB, dbname, "SELECT * FROM v {cache=rename_v}", CamusDBErrorCodes.TableDoesntExist);
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT * FROM w"));
    }

    [Test]
    public async Task ASequenceRename_OnOneNode_RetiresTheOldNameOnTheOther()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor nodeA) = await CreateDatabase();
        await ExecDdl(nodeA, database, dbname, "CREATE SEQUENCE s");

        await using CommandExecutor nodeB = await OpenSecondNodeAsync();
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT nextval('s') AS n"));

        await ExecDdl(nodeA, database, dbname, "ALTER SEQUENCE s RENAME TO s2");

        await Fails(nodeB, dbname, "SELECT nextval('s') AS n", CamusDBErrorCodes.SequenceDoesntExist);
        Assert.AreEqual(1, await CachedCount(nodeB, dbname, "SELECT nextval('s2') AS n"));
    }
}
