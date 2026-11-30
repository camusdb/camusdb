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
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A deferred <c>DROP TABLE</c> of a table that a <c>TRUNCATE</c> emptied. The first truncate retires the
/// storage whose id is the table's own id, and the drop writes the dropped table's record at that id. The
/// record of the retired contents has its own id, the storage id with the <c>~retired</c> suffix, so both
/// records stay, and each one is relinked and reclaimed by itself.
///
/// <para>A record of retired contents that an older version wrote has the storage id with no suffix. The
/// drop moves it to the suffixed id, and a relink or a reclaim that read it at the old key leaves the
/// dropped table's record alone.</para>
/// </summary>
[NonParallelizable]
internal sealed class TestTruncatedTableDrop : SharedNodeBaseTest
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

    private static async Task Ddl(string dbName, CommandExecutor executor, string sql) =>
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: dbName, sql: sql, parameters: null));

    private static async Task RunNonQuery(string dbName, DatabaseDescriptor db, CommandExecutor executor, string sql)
    {
        KvTransaction tx = await db.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbName, sql, null));
        await db.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> RunSelect(string dbName, DatabaseDescriptor db, CommandExecutor executor, string sql)
    {
        KvTransaction tx = await db.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbName, sql, null));

        List<QueryResultRow> rows = await cursor.ToListAsync();
        await db.Transactions.CommitAsync(tx);
        return rows;
    }

    private async Task<(string dbName, DatabaseDescriptor db, CommandExecutor executor, string tableId)>
        SetupRobots(int rows, CamusDBOptions? options = null)
    {
        string dbName = "db_" + Guid.NewGuid().ToString("n");
        CommandExecutor executor = CreateCommandExecutor(options ?? Options);
        TrackDatabase(dbName, executor);

        DatabaseDescriptor db = await executor.CreateDatabase(new CreateDatabaseTicket(dbName, ifNotExists: false));

        await Ddl(dbName, executor, "CREATE TABLE robots (id OBJECT_ID PRIMARY KEY, name STRING, year INT64)");
        await Ddl(dbName, executor, "CREATE INDEX year_idx ON robots (year)");

        for (int i = 0; i < rows; i++)
            await RunNonQuery(dbName, db, executor,
                $"INSERT INTO robots (id, name, year) VALUES (gen_id(), \"r{i}\", {2000 + i})");

        return (dbName, db, executor, db.Schema.Tables["robots"].Id!);
    }

    /// <summary>Truncates robots, then inserts the rows that the live generation holds.</summary>
    private static async Task TruncateAndRefillAsync(string dbName, DatabaseDescriptor db, CommandExecutor executor, int rows)
    {
        await Ddl(dbName, executor, "TRUNCATE TABLE robots");

        for (int i = 0; i < rows; i++)
            await RunNonQuery(dbName, db, executor,
                $"INSERT INTO robots (id, name, year) VALUES (gen_id(), \"after{i}\", {2100 + i})");
    }

    /// <summary>
    /// Puts the record of the retired contents of <paramref name="tableId"/> at the key an older version
    /// used: the storage id with no suffix, which on a first truncate is the table id. Returns the record
    /// as it now is on disk.
    /// </summary>
    private static async Task<OrphanTableRecord> RewriteAsOldKeyAsync(DatabaseDescriptor db, CatalogsManager catalogs, string tableId)
    {
        string recordId = OrphanTableRecord.RetiredContentsId(tableId);

        OrphanTableRecord? record = await catalogs.TryGetTableOrphanAsync(db, recordId);
        Assert.IsNotNull(record, "the truncate files its record under the suffixed id");
        record!.TableId = tableId;

        KvTransaction tx = await db.Transactions.BeginAsync();
        await catalogs.DeleteTableOrphanAsync(db, recordId, tx);
        await MetaKeyWriter.WriteMetaKey(
            db.Kahuna.Kahuna, tx, MetaKeys.OrphanKey(db.Id, tableId),
            MetaJsonSerializer.Serialize(record, MetaJsonContext.Default.OrphanTableRecord));
        await db.Transactions.CommitAsync(tx);

        return record;
    }

    private static List<string> Names(List<QueryResultRow> rows) =>
        [.. rows.Select(row => row.Row["name"].StrValue!).OrderBy(name => name, StringComparer.Ordinal)];

    [Test]
    public async Task ADeferredDropAfterATruncate_KeepsBothRecords_AndEachRelinksItsOwnRows()
    {
        (string dbName, DatabaseDescriptor db, CommandExecutor executor, string tableId) = await SetupRobots(5);
        CatalogsManager catalogs = executor.GetCatalogsManagerForTesting();

        await TruncateAndRefillAsync(dbName, db, executor, 2);
        await Ddl(dbName, executor, "DROP TABLE robots");

        List<OrphanTableRecord> orphans = await catalogs.LoadTableOrphansAsync(db);
        Assert.AreEqual(2, orphans.Count, "the drop must not write over the record of the retired contents");

        OrphanTableRecord retired = orphans.Single(o => o.Kind == OrphanKind.RetiredContents);
        Assert.AreEqual(OrphanTableRecord.RetiredContentsId(tableId), retired.TableId);
        Assert.AreEqual(tableId, retired.RetiredStorageId);

        OrphanTableRecord dropped = orphans.Single(o => o.Kind == OrphanKind.DroppedTable);
        Assert.AreEqual(tableId, dropped.TableId);

        List<QueryResultRow> listed = await RunSelect(dbName, db, executor, "SHOW ORPHAN TABLES");
        CollectionAssert.AreEquivalent(
            new[] { $"{tableId}~retired|retired contents", $"{tableId}|dropped table" },
            listed.Select(row => row.Row["id"].StrValue + "|" + row.Row["kind"].StrValue).ToArray(),
            "SHOW ORPHAN TABLES lists each record under the id that RELINK TO takes");

        await Ddl(dbName, executor, $"CREATE TABLE robots_before RELINK TO '{tableId}~retired'");
        await Ddl(dbName, executor, $"CREATE TABLE robots_after RELINK TO '{tableId}'");

        CollectionAssert.AreEqual(
            new[] { "r0", "r1", "r2", "r3", "r4" },
            Names(await RunSelect(dbName, db, executor, "SELECT name FROM robots_before")),
            "the retired contents come back with the rows of the truncated generation");
        Assert.AreEqual(1, (await RunSelect(dbName, db, executor, "SELECT name FROM robots_before WHERE year = 2003")).Count,
            "and with their index entries");

        CollectionAssert.AreEqual(
            new[] { "after0", "after1" },
            Names(await RunSelect(dbName, db, executor, "SELECT name FROM robots_after")),
            "the dropped table comes back with the rows written after the truncate");

        Assert.IsEmpty(await catalogs.LoadTableOrphansAsync(db), "each relink consumes its own record");
    }

    [Test]
    public async Task ADeferredDropAfterATruncate_ReclaimsEachGenerationFromItsOwnRecord()
    {
        // The retired contents expire before the drop runs, and the dropped table only later.
        CamusDBOptions options = Options with { OrphanRetentionMs = 3_000 };

        (string dbName, DatabaseDescriptor db, CommandExecutor executor, string tableId) = await SetupRobots(5, options);
        CatalogsManager catalogs = executor.GetCatalogsManagerForTesting();

        await TruncateAndRefillAsync(dbName, db, executor, 2);
        string liveStorageId = db.Schema.Tables["robots"].EffectiveStorageId;
        Assert.AreNotEqual(tableId, liveStorageId);

        string retiredRows = KvKeyBuilder.RowSpaceOf(db.Id, tableId);
        string liveRows = KvKeyBuilder.RowSpaceOf(db.Id, liveStorageId);

        await Task.Delay(3_200);
        await Ddl(dbName, executor, "DROP TABLE robots");

        await executor.RunOrphanReclaimForTestsAsync();

        Assert.AreEqual(0, await CountKeysAsync(retiredRows), "the expired record of the retired contents purges its rows");
        Assert.AreEqual(2, await CountKeysAsync(liveRows), "and leaves the rows of the dropped table");

        List<OrphanTableRecord> orphans = await catalogs.LoadTableOrphansAsync(db);
        Assert.AreEqual(1, orphans.Count);
        Assert.AreEqual(OrphanKind.DroppedTable, orphans[0].Kind);
        Assert.AreEqual(tableId, orphans[0].TableId, "the dropped table's record stays until its own retention ends");

        await Task.Delay(3_200);
        await executor.RunOrphanReclaimForTestsAsync();

        Assert.AreEqual(0, await CountKeysAsync(liveRows), "the record of the dropped table purges its own rows");
        Assert.IsEmpty(await catalogs.LoadTableOrphansAsync(db));
    }

    [Test]
    public async Task ADeferredDrop_MovesARecordThatAnOlderVersionWroteAtTheTableId()
    {
        (string dbName, DatabaseDescriptor db, CommandExecutor executor, string tableId) = await SetupRobots(5);
        CatalogsManager catalogs = executor.GetCatalogsManagerForTesting();

        await TruncateAndRefillAsync(dbName, db, executor, 2);
        OrphanTableRecord oldKeyRecord = await RewriteAsOldKeyAsync(db, catalogs, tableId);

        await Ddl(dbName, executor, "DROP TABLE robots");

        OrphanTableRecord? atTableId = await catalogs.TryGetTableOrphanAsync(db, tableId);
        Assert.AreEqual(OrphanKind.DroppedTable, atTableId?.Kind, "the drop writes its record at the table id");

        OrphanTableRecord? moved = await catalogs.TryGetTableOrphanAsync(db, OrphanTableRecord.RetiredContentsId(tableId));
        Assert.IsNotNull(moved, "the drop moved the record of the retired contents to the suffixed id");
        Assert.AreEqual(OrphanKind.RetiredContents, moved!.Kind);
        Assert.AreEqual(OrphanTableRecord.RetiredContentsId(tableId), moved.TableId);
        Assert.AreEqual(tableId, moved.RetiredStorageId);
        Assert.AreEqual(oldKeyRecord.DroppedAt, moved.DroppedAt, "the move keeps the retention clock");
        Assert.AreEqual("robots", moved.FormerName);

        // A relink that read the record at the old key before the drop stops, and leaves the drop's record.
        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () =>
            await catalogs.RecordRelinkTargetAsync(db, oldKeyRecord, "zz"));
        Assert.AreEqual(CamusDBErrorCodes.ConcurrentSchemaChange, refused!.Code);

        // So does the record delete of a relink that read the record before the drop.
        KvTransaction tx = await db.Transactions.BeginAsync();
        await catalogs.DeleteRetiredContentsRecordAsync(db, oldKeyRecord, tx);
        await db.Transactions.CommitAsync(tx);

        atTableId = await catalogs.TryGetTableOrphanAsync(db, tableId);
        Assert.AreEqual(OrphanKind.DroppedTable, atTableId?.Kind, "the dropped table's record is still there");
        Assert.IsNull(atTableId!.RelinkTargetId);

        await Ddl(dbName, executor, $"CREATE TABLE robots_before RELINK TO '{tableId}~retired'");
        await Ddl(dbName, executor, $"CREATE TABLE robots_after RELINK TO '{tableId}'");

        Assert.AreEqual(5, (await RunSelect(dbName, db, executor, "SELECT name FROM robots_before")).Count);
        Assert.AreEqual(2, (await RunSelect(dbName, db, executor, "SELECT name FROM robots_after")).Count);
        Assert.IsEmpty(await catalogs.LoadTableOrphansAsync(db));
    }

    [Test]
    public async Task ARecordThatAnOlderVersionWrote_IsRelinkedByTheTableId()
    {
        (string dbName, DatabaseDescriptor db, CommandExecutor executor, string tableId) = await SetupRobots(5);
        CatalogsManager catalogs = executor.GetCatalogsManagerForTesting();

        await TruncateAndRefillAsync(dbName, db, executor, 0);
        await RewriteAsOldKeyAsync(db, catalogs, tableId);

        List<QueryResultRow> listed = await RunSelect(dbName, db, executor, "SHOW ORPHAN TABLES");
        Assert.AreEqual(1, listed.Count);
        Assert.AreEqual(tableId, listed[0].Row["id"].StrValue, "an old record is listed under its old id");

        await Ddl(dbName, executor, $"CREATE TABLE robots_before RELINK TO '{tableId}'");

        Assert.AreEqual(5, (await RunSelect(dbName, db, executor, "SELECT name FROM robots_before")).Count);
        Assert.AreEqual(tableId, db.Schema.Tables["robots_before"].EffectiveStorageId);
        Assert.AreEqual(tableId, db.Schema.Tables["robots"].Id, "the source relation keeps its id");
        Assert.IsEmpty(await catalogs.LoadTableOrphansAsync(db), "the relink deletes the record at its old key");
    }

    [Test]
    public async Task ARecordThatAnOlderVersionWrote_IsReclaimedByTheTableId()
    {
        CamusDBOptions options = Options with { OrphanRetentionMs = 1 };

        (string dbName, DatabaseDescriptor db, CommandExecutor executor, string tableId) = await SetupRobots(5, options);
        CatalogsManager catalogs = executor.GetCatalogsManagerForTesting();

        await TruncateAndRefillAsync(dbName, db, executor, 1);
        await RewriteAsOldKeyAsync(db, catalogs, tableId);

        await Task.Delay(50);
        await executor.RunOrphanReclaimForTestsAsync();

        Assert.AreEqual(0, await CountKeysAsync(KvKeyBuilder.RowSpaceOf(db.Id, tableId)), "the retired rows are purged");
        Assert.IsEmpty(await catalogs.LoadTableOrphansAsync(db), "and the record at its old key is deleted");
        CollectionAssert.AreEqual(
            new[] { "after0" }, Names(await RunSelect(dbName, db, executor, "SELECT name FROM robots")),
            "the live relation keeps its rows");
    }

    [Test]
    public async Task TheReclaimOfARecordWithTheOldKey_KeepsTheRecordThatADropWritesThereDuringThePurge()
    {
        CamusDBOptions options = Options with { OrphanRetentionMs = 3_000 };

        (string dbName, DatabaseDescriptor db, CommandExecutor executor, string tableId) = await SetupRobots(5, options);
        CatalogsManager catalogs = executor.GetCatalogsManagerForTesting();

        await TruncateAndRefillAsync(dbName, db, executor, 2);
        string liveRows = KvKeyBuilder.RowSpaceOf(db.Id, db.Schema.Tables["robots"].EffectiveStorageId);
        string retiredRows = KvKeyBuilder.RowSpaceOf(db.Id, tableId);

        await RewriteAsOldKeyAsync(db, catalogs, tableId);
        await Task.Delay(3_200);

        // The drop runs after the first batch of the retired rows is purged, so the record that the sweep
        // read is gone from its key when the purge ends.
        Task? drop = null;
        DatabaseDropper.TestInterceptAfterPurgeBatch = async bucket =>
        {
            if (drop is null && string.Equals(bucket, retiredRows, StringComparison.Ordinal))
            {
                drop = Ddl(dbName, executor, "DROP TABLE robots");
                await drop;
            }
        };

        try
        {
            await executor.RunOrphanReclaimForTestsAsync();
        }
        finally
        {
            DatabaseDropper.TestInterceptAfterPurgeBatch = null;
        }

        Assert.IsNotNull(drop, "the drop ran during the purge");
        Assert.AreEqual(0, await CountKeysAsync(retiredRows), "the purge finished");

        OrphanTableRecord? atTableId = await catalogs.TryGetTableOrphanAsync(db, tableId);
        Assert.AreEqual(OrphanKind.DroppedTable, atTableId?.Kind,
            "the purge must not delete the record that the drop wrote at the key it read");
        Assert.AreEqual(2, await CountKeysAsync(liveRows), "the dropped table keeps its rows");

        // The moved record names storage that is empty now; the next sweep deletes it.
        await executor.RunOrphanReclaimForTestsAsync();

        List<OrphanTableRecord> orphans = await catalogs.LoadTableOrphansAsync(db);
        Assert.AreEqual(1, orphans.Count);
        Assert.AreEqual(OrphanKind.DroppedTable, orphans[0].Kind);

        await Ddl(dbName, executor, $"CREATE TABLE robots_after RELINK TO '{tableId}'");
        Assert.AreEqual(2, (await RunSelect(dbName, db, executor, "SELECT name FROM robots_after")).Count);
    }

    [TestCase("~retired", CamusDBErrorCodes.OrphanNotFound)]
    [TestCase("~other", CamusDBErrorCodes.InvalidInput)]
    [TestCase("~retired~retired", CamusDBErrorCodes.InvalidInput)]
    public async Task RelinkTo_AcceptsTheRetiredSuffixOnly(string suffix, string expectedCode)
    {
        (string dbName, DatabaseDescriptor _, CommandExecutor executor, _) = await SetupRobots(0);

        CamusDBException? exception = Assert.ThrowsAsync<CamusDBException>(async () =>
            await Ddl(dbName, executor, $"CREATE TABLE back RELINK TO 'zz{suffix}'"));

        Assert.AreEqual(expectedCode, exception!.Code);
    }
}
