/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A <c>REFRESH</c> of a materialized view whose storage id is the view's own id. That is the case for a
/// view created <c>WITH NO DATA</c>, and for a view that a <c>RELINK</c> of replaced contents brought back.
/// The refresh files the contents it replaced like the contents a <c>TRUNCATE</c> retires: the record has
/// the storage id with the <c>~retired</c> suffix. The orphan collector then purges those rows and keeps
/// the live view, a deferred drop of the view keeps both records, and a relink publishes the replaced
/// contents as a new view.
/// </summary>
[NonParallelizable]
internal sealed class TestRefreshOfAViewOnItsOwnId : SharedNodeBaseTest
{
    private async Task<int> CountKeysAsync(string keySpace)
    {
        int count = 0;
        await foreach ((string key, ReadOnlyKeyValueEntry _) in SharedKahuna.LocateAndScanRange(
            HLCTimestamp.Zero, keySpace, null, true, null, true, 1000,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None))
        {
            if (key.StartsWith(keySpace + "/", StringComparison.Ordinal))
                count++;
        }
        return count;
    }

    private async Task<bool> MetaKeyExistsAsync(string key)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await SharedKahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1, HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None);
        return type == KeyValueResponseType.Get && entry?.Value is { Length: > 0 };
    }

    private static async Task Ddl(string dbName, DatabaseDescriptor db, CommandExecutor executor, string sql)
    {
        KvTransaction tx = await db.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbName, sql, null));
        await db.Transactions.CommitAsync(tx);
    }

    private static async Task RunNonQuery(string dbName, DatabaseDescriptor db, CommandExecutor executor, string sql)
    {
        KvTransaction tx = await db.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbName, sql, null));
        await db.Transactions.CommitAsync(tx);
    }

    private static async Task<List<long>> Ids(string dbName, DatabaseDescriptor db, CommandExecutor executor, string relation)
    {
        KvTransaction tx = await db.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbName, $"SELECT id FROM {relation} ORDER BY id", null));

        List<QueryResultRow> rows = await cursor.ToListAsync();
        await db.Transactions.CommitAsync(tx);
        return [.. rows.Select(row => row.Row["id"].LongValue)];
    }

    private static async Task<List<string>> ListedOrphanIds(string dbName, DatabaseDescriptor db, CommandExecutor executor)
    {
        KvTransaction tx = await db.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbName, "SHOW ORPHAN TABLES", null));

        List<QueryResultRow> rows = await cursor.ToListAsync();
        await db.Transactions.CommitAsync(tx);
        return [.. rows.Select(row => row.Row["id"].StrValue!)];
    }

    /// <summary>Creates orders with 3 open rows (ids 1 to 3) and a populated view over them.</summary>
    private async Task<(string dbName, DatabaseDescriptor db, CommandExecutor executor)> SetupOrders(CamusDBOptions? options = null)
    {
        string dbName = "db_" + Guid.NewGuid().ToString("n");
        CommandExecutor executor = CreateCommandExecutor(options ?? Options);
        TrackDatabase(dbName, executor);

        DatabaseDescriptor db = await executor.CreateDatabase(new CreateDatabaseTicket(dbName, ifNotExists: false));

        await Ddl(dbName, db, executor,
            "CREATE TABLE orders (id int64 PRIMARY KEY, customer string(64), total int64, status string(16))");
        await RunNonQuery(dbName, db, executor,
            "INSERT INTO orders (id, customer, total, status) VALUES " +
            "(1, 'acme', 10, 'open'), (2, 'acme', 20, 'open'), (3, 'globex', 30, 'open'), (9, 'initech', 90, 'closed')");

        return (dbName, db, executor);
    }

    /// <summary>
    /// Creates open_orders, refreshes it, and relinks the contents that the refresh replaced as the view
    /// snapshot. snapshot then holds ids 1 to 3 in the storage whose id is its own id. Returns that id.
    /// </summary>
    private static async Task<string> RelinkReplacedContentsAsync(string dbName, DatabaseDescriptor db, CommandExecutor executor)
    {
        await Ddl(dbName, db, executor,
            "CREATE MATERIALIZED VIEW open_orders AS SELECT id, total FROM orders WHERE status = 'open'");
        string firstStorageId = db.Schema.Tables["open_orders"].EffectiveStorageId;

        await RunNonQuery(dbName, db, executor, "INSERT INTO orders (id, customer, total, status) VALUES (4, 'hooli', 40, 'open')");
        await RunNonQuery(dbName, db, executor, "REFRESH MATERIALIZED VIEW open_orders");

        await Ddl(dbName, db, executor, $"CREATE TABLE snapshot RELINK TO '{firstStorageId}'");

        TableSchema snapshot = db.Schema.Tables["snapshot"];
        Assert.AreEqual(firstStorageId, snapshot.Id, "the relink publishes the replaced contents under their storage id");
        Assert.AreEqual(firstStorageId, snapshot.EffectiveStorageId);
        Assert.IsTrue(snapshot.IsMaterializedView);
        CollectionAssert.AreEqual(new List<long> { 1, 2, 3 }, await Ids(dbName, db, executor, "snapshot"));

        return firstStorageId;
    }

    [Test]
    public async Task ARefreshOfARelinkedView_FilesTheReplacedContentsUnderTheirOwnId_AndRelinksThemAsANewView()
    {
        (string dbName, DatabaseDescriptor db, CommandExecutor executor) = await SetupOrders();
        CatalogsManager catalogs = executor.GetCatalogsManagerForTesting();

        string viewId = await RelinkReplacedContentsAsync(dbName, db, executor);

        await RunNonQuery(dbName, db, executor, "INSERT INTO orders (id, customer, total, status) VALUES (5, 'hooli', 50, 'open')");
        await RunNonQuery(dbName, db, executor, "REFRESH MATERIALIZED VIEW snapshot");

        Assert.AreNotEqual(viewId, db.Schema.Tables["snapshot"].EffectiveStorageId, "the refresh adopts a new storage");
        CollectionAssert.AreEqual(new List<long> { 1, 2, 3, 4, 5 }, await Ids(dbName, db, executor, "snapshot"));

        Assert.IsNull(await catalogs.TryGetTableOrphanAsync(db, viewId),
            "no record is at the id of the live view");

        string recordId = OrphanTableRecord.RetiredContentsId(viewId);
        OrphanTableRecord? record = await catalogs.TryGetTableOrphanAsync(db, recordId);
        Assert.IsNotNull(record, "the refresh files the replaced contents under the suffixed storage id");
        Assert.AreEqual(OrphanKind.RetiredContents, record!.Kind);
        Assert.AreEqual(recordId, record.TableId);
        Assert.AreEqual(viewId, record.RetiredStorageId);
        Assert.AreEqual(viewId, record.SourceTableId);
        Assert.IsTrue(record.ReplacedMaterializedViewContents);
        Assert.AreEqual("snapshot", record.FormerName);

        Assert.AreEqual(3, await CountKeysAsync(KvKeyBuilder.RowSpaceOf(db.Id, viewId)), "the replaced rows stay on disk");
        CollectionAssert.DoesNotContain(await ListedOrphanIds(dbName, db, executor), recordId,
            "SHOW ORPHAN TABLES does not list the contents that a refresh replaced");

        await Ddl(dbName, db, executor, $"CREATE TABLE snapshot_before RELINK TO '{recordId}'");

        TableSchema recovered = db.Schema.Tables["snapshot_before"];
        Assert.AreNotEqual(viewId, recovered.Id, "the recovered view gets a new id, because the live view uses the storage id");
        Assert.AreEqual(viewId, recovered.EffectiveStorageId, "and reads the replaced storage");
        Assert.IsTrue(recovered.IsMaterializedView);
        Assert.IsNotNull(recovered.ViewDefinition);

        CollectionAssert.AreEqual(new List<long> { 1, 2, 3 }, await Ids(dbName, db, executor, "snapshot_before"),
            "the recovered view holds the rows that the refresh replaced");
        CollectionAssert.AreEqual(new List<long> { 1, 2, 3, 4, 5 }, await Ids(dbName, db, executor, "snapshot"),
            "the live view keeps its own rows");
        Assert.IsNull(await catalogs.TryGetTableOrphanAsync(db, recordId), "the relink consumes the record");

        // A refresh of the recovered view retires a storage id that is not its own id.
        await RunNonQuery(dbName, db, executor, "REFRESH MATERIALIZED VIEW snapshot_before");
        CollectionAssert.AreEqual(new List<long> { 1, 2, 3, 4, 5 }, await Ids(dbName, db, executor, "snapshot_before"));

        OrphanTableRecord? replacedAgain = await catalogs.TryGetTableOrphanAsync(db, viewId);
        Assert.AreEqual(OrphanKind.DroppedTable, replacedAgain?.Kind);
        Assert.IsTrue(replacedAgain!.ReplacedMaterializedViewContents);
    }

    [Test]
    public async Task ARefreshOfARelinkedView_TheCollectorPurgesTheReplacedRows_AndKeepsTheView()
    {
        CamusDBOptions options = Options with { OrphanRetentionMs = 3_000 };

        (string dbName, DatabaseDescriptor db, CommandExecutor executor) = await SetupOrders(options);
        CatalogsManager catalogs = executor.GetCatalogsManagerForTesting();

        string viewId = await RelinkReplacedContentsAsync(dbName, db, executor);

        await RunNonQuery(dbName, db, executor, "REFRESH MATERIALIZED VIEW snapshot");
        string liveStorageId = db.Schema.Tables["snapshot"].EffectiveStorageId;
        Assert.AreNotEqual(viewId, liveStorageId);

        string replacedRows = KvKeyBuilder.RowSpaceOf(db.Id, viewId);
        Assert.AreEqual(3, await CountKeysAsync(replacedRows));

        await Task.Delay(3_200);
        await executor.RunOrphanReclaimForTestsAsync();

        Assert.AreEqual(0, await CountKeysAsync(replacedRows), "the collector purges the rows that the refresh replaced");
        Assert.IsEmpty(await catalogs.LoadTableOrphansAsync(db), "and deletes their record");

        Assert.IsTrue(await MetaKeyExistsAsync(MetaKeys.TableKey(db.Id, viewId)), "the live view keeps its meta key");
        Assert.AreEqual(4, await CountKeysAsync(KvKeyBuilder.RowSpaceOf(db.Id, liveStorageId)), "and its rows");
        CollectionAssert.AreEqual(new List<long> { 1, 2, 3, 4 }, await Ids(dbName, db, executor, "snapshot"));
    }

    [Test]
    public async Task ADeferredDropOfARefreshedRelinkedView_KeepsBothRecords_AndEachRelinksItsOwnRows()
    {
        (string dbName, DatabaseDescriptor db, CommandExecutor executor) = await SetupOrders();
        CatalogsManager catalogs = executor.GetCatalogsManagerForTesting();

        string viewId = await RelinkReplacedContentsAsync(dbName, db, executor);

        await RunNonQuery(dbName, db, executor, "REFRESH MATERIALIZED VIEW snapshot");
        await Ddl(dbName, db, executor, "DROP MATERIALIZED VIEW snapshot");

        string recordId = OrphanTableRecord.RetiredContentsId(viewId);

        List<OrphanTableRecord> orphans = await catalogs.LoadTableOrphansAsync(db);
        CollectionAssert.AreEquivalent(new[] { viewId, recordId }, orphans.Select(o => o.TableId).ToArray(),
            "the drop must not write over the record of the contents that the refresh replaced");

        await Ddl(dbName, db, executor, $"CREATE TABLE snapshot_again RELINK TO '{viewId}'");
        await Ddl(dbName, db, executor, $"CREATE TABLE snapshot_before RELINK TO '{recordId}'");

        CollectionAssert.AreEqual(new List<long> { 1, 2, 3, 4 }, await Ids(dbName, db, executor, "snapshot_again"),
            "the dropped view comes back with its refreshed rows");
        CollectionAssert.AreEqual(new List<long> { 1, 2, 3 }, await Ids(dbName, db, executor, "snapshot_before"),
            "the replaced contents come back as a separate view");
        Assert.IsEmpty(await catalogs.LoadTableOrphansAsync(db));
    }

    [Test]
    public async Task ARefreshOfAViewCreatedWithNoData_FilesItsFirstContentsUnderTheirOwnId_AndTheCollectorPurgesThem()
    {
        CamusDBOptions options = Options with { OrphanRetentionMs = 3_000 };

        (string dbName, DatabaseDescriptor db, CommandExecutor executor) = await SetupOrders(options);
        CatalogsManager catalogs = executor.GetCatalogsManagerForTesting();

        await Ddl(dbName, db, executor,
            "CREATE MATERIALIZED VIEW late_orders AS SELECT id, total FROM orders WHERE status = 'open' WITH NO DATA");

        string viewId = db.Schema.Tables["late_orders"].Id!;
        Assert.AreEqual(viewId, db.Schema.Tables["late_orders"].EffectiveStorageId);

        await RunNonQuery(dbName, db, executor, "REFRESH MATERIALIZED VIEW late_orders");
        CollectionAssert.AreEqual(new List<long> { 1, 2, 3 }, await Ids(dbName, db, executor, "late_orders"));

        Assert.IsNull(await catalogs.TryGetTableOrphanAsync(db, viewId), "no record is at the id of the live view");

        OrphanTableRecord? record = await catalogs.TryGetTableOrphanAsync(db, OrphanTableRecord.RetiredContentsId(viewId));
        Assert.AreEqual(OrphanKind.RetiredContents, record?.Kind, "the first contents have their own record");
        Assert.AreEqual(viewId, record!.RetiredStorageId);

        string firstCatalog = MetaKeys.KeyspaceCatalogKey(db.Id, viewId);
        Assert.IsTrue(await MetaKeyExistsAsync(firstCatalog), "the first contents have a key-space catalog");

        await Task.Delay(3_200);
        await executor.RunOrphanReclaimForTestsAsync();

        Assert.IsEmpty(await catalogs.LoadTableOrphansAsync(db));
        Assert.IsFalse(await MetaKeyExistsAsync(firstCatalog), "the collector purges the key-space of the first contents");
        Assert.IsTrue(await MetaKeyExistsAsync(MetaKeys.TableKey(db.Id, viewId)), "and keeps the live view");

        await RunNonQuery(dbName, db, executor, "INSERT INTO orders (id, customer, total, status) VALUES (4, 'hooli', 40, 'open')");
        await RunNonQuery(dbName, db, executor, "REFRESH MATERIALIZED VIEW late_orders");
        CollectionAssert.AreEqual(new List<long> { 1, 2, 3, 4 }, await Ids(dbName, db, executor, "late_orders"));
    }
}
