/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;

using Kommander.Time;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Config;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Which statements the free-disk gate refuses. Every write of a row or of an index entry is refused below the
/// watermark, whatever the transaction's mutation limit is: the build of an index runs without a limit, and an
/// operator can turn the limit off for all transactions. The statements that free space, and those that write
/// only schema keys, run below the watermark.
///
/// <para>Each test prepares its data above the watermark and then publishes a watermark that no disk satisfies,
/// as <c>SET CLUSTER SETTING min_free_disk_bytes</c> does. Runs on a standalone engine and in cluster mode.</para>
/// </summary>
[TestFixture(false)]
[TestFixture(true)]
[NonParallelizable]
internal sealed class TestDiskGateCoverage : BaseTest
{
    /// <summary>A watermark no physical volume satisfies.</summary>
    private const long AboveAnyDisk = long.MaxValue;

    private static readonly TimeSpan PurgeDeadline = TimeSpan.FromSeconds(20);

    private readonly bool clusterMode;

    private CamusDBOptionsHolder? holder;

    private CatalogsManager? catalogs;

    public TestDiskGateCoverage(bool clusterMode) => this.clusterMode = clusterMode;

    protected override int NodeInitialPartitions => clusterMode ? 4 : 1;

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
        => new(new CommandValidator(options), catalogs = new CatalogsManager(logger), logger, options,
               sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: clusterMode, optionsHolder: holder);

    [TearDown]
    public void ClearSeams() => IndexBackfiller.TestInterceptBeforeBatchLock = null;

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    /// <summary>An engine whose options the test can publish again, with a table <c>t</c> of <paramref name="rows"/> rows.</summary>
    private async Task<(string db, DatabaseDescriptor database, CommandExecutor executor)> Setup(CamusDBOptions options, int rows)
    {
        holder = new(options);
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabaseWith(CreateCommandExecutor(options));

        await Ddl(executor, db, "CREATE TABLE t (id int64 PRIMARY KEY, v int64)");
        if (rows > 0)
            await Dml(executor, db, $"INSERT INTO t (id, v) SELECT g, g FROM generate_series(1, {rows}) AS s(g)");

        return (db, database, executor);
    }

    private void FillDisk() => holder!.Publish(holder.Current with { MinFreeDiskBytes = AboveAnyDisk });

    private void FreeDisk() => holder!.Publish(holder.Current with { MinFreeDiskBytes = Options.MinFreeDiskBytes });

    private static async Task Ddl(CommandExecutor executor, string db, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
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

    private static async Task Dml(CommandExecutor executor, string db, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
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

    private static async Task<List<long>> Longs(CommandExecutor executor, string db, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));

            List<long> values = [];
            await foreach (QueryResultRow row in cursor)
                values.Add(row.Row.Values.Single().LongValue);

            return values;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static void AssertRefused(Func<Task> statement, string sql)
    {
        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await statement(), sql);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientDiskSpace, refused!.Code, $"{sql}: {refused.Message}");
    }

    /// <summary>
    /// The stored entries of every index that <c>t</c> ever had, except the primary key. The index catalog of the
    /// table only grows, so it also names an index whose build failed.
    /// </summary>
    private async Task<int> CountSecondaryEntries(DatabaseDescriptor database)
    {
        TableSchema table = database.Schema.Tables["t"];
        string primaryKeyId = table.Indexes!.Single(index => index.Name == CamusDBConstants.PrimaryKeyInternalName).Id!;

        int count = 0;
        foreach (string indexId in await catalogs!.ReadStorageIndexCatalogAsync(database, table))
        {
            if (indexId != primaryKeyId)
                count += await CountKeys(database, KvKeyBuilder.IndexSpaceOf(database.Id, table.EffectiveStorageId, indexId));
        }

        return count;
    }

    private static async Task<int> CountKeys(DatabaseDescriptor database, string keySpace)
    {
        int count = 0;

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in database.Kahuna.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, keySpace, null, true, null, true, 1000,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None))
        {
            if (key.StartsWith(keySpace + "/", StringComparison.Ordinal) && entry.Value is not null)
                count++;
        }

        return count;
    }

    private static async Task WaitUntilEmpty(Func<Task<int>> count, string what)
    {
        Stopwatch elapsed = Stopwatch.StartNew();
        while (await count() is > 0 and int left)
        {
            if (elapsed.Elapsed > PurgeDeadline)
                Assert.Fail($"{left} {what} are left after {PurgeDeadline.TotalSeconds} s");

            await Task.Delay(50);
        }
    }

    private static bool HasIndex(DatabaseDescriptor database, string name)
        => database.Schema.Tables["t"].Indexes!.Any(index => index.Name == name);

    // -----------------------------------------------------------------------
    // The build of an index
    // -----------------------------------------------------------------------

    /// <summary>
    /// The build writes one entry for each row, so it is refused, and the index is gone from the schema with its
    /// job and its entries. The same statement succeeds once the disk has space again.
    /// </summary>
    [TestCase("CREATE INDEX t_v ON t (v)")]
    [TestCase("CREATE UNIQUE INDEX t_v ON t (v)")]
    public async Task AnIndexBuild_IsRefused_AndLeavesNothingBehind(string sql)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Setup(Options, rows: 3);

        FillDisk();
        AssertRefused(() => Ddl(executor, db, sql), sql);

        Assert.IsFalse(HasIndex(database, "t_v"));
        Assert.IsNull(await catalogs!.TryLoadCoordinatorJobAsync(database, database.Schema.Tables["t"].Id!, "t_v"), "no job is left to resume the build");
        Assert.AreEqual(0, await CountSecondaryEntries(database));

        FreeDisk();
        await Ddl(executor, db, sql);

        Assert.IsTrue(HasIndex(database, "t_v"));
        Assert.AreEqual(3, await CountSecondaryEntries(database));
        CollectionAssert.AreEqual(new long[] { 2 }, await Longs(executor, db, "SELECT id FROM t WHERE v = 2"));
    }

    /// <summary>
    /// The disk passes the watermark after the first batch of the build has committed. The next batch is refused,
    /// and the entries of the first one are removed below the watermark.
    /// </summary>
    [Test]
    public async Task ADiskThatFillsDuringAnIndexBuild_StopsTheBuild_AndItsEntriesAreRemoved()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Setup(Options, rows: IndexBackfiller.BatchRows + 1);

        int batches = 0, entriesWhenFull = 0;
        IndexBackfiller.TestInterceptBeforeBatchLock = async () =>
        {
            if (++batches != 2)
                return;

            entriesWhenFull = await CountSecondaryEntries(database);
            FillDisk();
        };

        AssertRefused(() => Ddl(executor, db, "CREATE INDEX t_v ON t (v)"), "CREATE INDEX");

        Assert.AreEqual(IndexBackfiller.BatchRows, entriesWhenFull, "the first batch had committed its entries");
        Assert.AreEqual(2, batches, "a refused batch is not retried");
        Assert.IsFalse(HasIndex(database, "t_v"));
        await WaitUntilEmpty(() => CountSecondaryEntries(database), "index entries of the refused build");
    }

    /// <summary>An index that an explicit transaction builds on an existing table is refused too, and the rollback removes it.</summary>
    [Test]
    public async Task AnIndexBuildInATransaction_IsRefused_AndTheRollbackRemovesTheIndex()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await Setup(Options, rows: 3);

        FillDisk();
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        AssertRefused(() => executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "CREATE INDEX t_v ON t (v)", null)), "CREATE INDEX");
        await database.Transactions.RollbackIfNotCompletedAsync(tx);

        Assert.IsFalse(HasIndex(database, "t_v"));
        await WaitUntilEmpty(() => CountSecondaryEntries(database), "index entries of the refused build");
    }

    // -----------------------------------------------------------------------
    // The mutation limit does not decide what the gate covers
    // -----------------------------------------------------------------------

    [TestCase(0)]
    [TestCase(20_000)]
    public async Task EveryStatementThatWritesRows_IsRefused_WhateverTheMutationLimit(int mutationLimit)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) =
            await Setup(Options with { MaxMutationsPerTransaction = mutationLimit }, rows: 3);
        await Ddl(executor, db, "CREATE MATERIALIZED VIEW m AS SELECT id, v FROM t");
        await Dml(executor, db, "UPDATE t SET v = 30 WHERE id = 3");

        FillDisk();

        foreach (string sql in new[]
        {
            "INSERT INTO t (id, v) VALUES (4, 4)",
            "INSERT INTO t (id, v) SELECT id + 10, v FROM t",
            "UPDATE t SET v = 0 WHERE id = 1",
            "DELETE FROM t WHERE id = 1",
        })
            AssertRefused(() => Dml(executor, db, sql), sql);

        foreach (string sql in new[]
        {
            "CREATE TABLE t_copy AS SELECT id, v FROM t",
            "ALTER TABLE t ADD COLUMN w int64 DEFAULT (7)",
            "REFRESH MATERIALIZED VIEW m",
        })
            AssertRefused(() => Ddl(executor, db, sql), sql);

        CollectionAssert.AreEqual(new long[] { 1, 2, 30 }, await Longs(executor, db, "SELECT v FROM t ORDER BY id"), "no refused statement changed a row");
        CollectionAssert.AreEqual(new long[] { 1, 2, 3 }, await Longs(executor, db, "SELECT v FROM m ORDER BY id"), "the view keeps its contents");
        Assert.IsFalse(database.Schema.Tables.ContainsKey("t_copy"), "a refused CREATE TABLE AS leaves no table");
        CollectionAssert.AreEqual(new[] { "id", "v" }, database.Schema.Tables["t"].Columns!.Select(c => c.Name), "a refused ADD COLUMN leaves no column");
    }

    /// <summary>
    /// A storage rewrite runs a batch of one row without a mutation limit, because a smaller batch does not exist.
    /// </summary>
    [TestCase(1)]
    [TestCase(200)]
    public async Task AStorageRewrite_IsRefused_WhateverItsBatchSize(int batchRows)
    {
        (string db, _, CommandExecutor executor) = await Setup(Options with { LargeValueRewriteBatchRows = batchRows }, rows: 0);
        await Ddl(executor, db, "CREATE TABLE docs (id int64 PRIMARY KEY, body string)");
        await Ddl(executor, db, "ALTER TABLE docs ALTER COLUMN body SET STORAGE PLAIN");
        string body = string.Concat(Enumerable.Repeat("the same words again ", 1000));
        await Dml(executor, db, $"INSERT INTO docs (id, body) VALUES (1, '{body}'), (2, '{body}')");
        await Ddl(executor, db, "ALTER TABLE docs ALTER COLUMN body SET STORAGE EXTENDED");

        FillDisk();
        AssertRefused(() => Ddl(executor, db, "ALTER TABLE docs REWRITE STORAGE"), "REWRITE STORAGE");

        FreeDisk();
        await Ddl(executor, db, "ALTER TABLE docs REWRITE STORAGE");
        CollectionAssert.AreEqual(new long[] { 1, 2 }, await Longs(executor, db, "SELECT id FROM docs ORDER BY id"));
    }

    // -----------------------------------------------------------------------
    // What still runs below the watermark
    // -----------------------------------------------------------------------

    /// <summary>
    /// The statements that an operator frees space with, and those that write only schema keys. The forced drop
    /// removes its rows below the watermark.
    /// </summary>
    [TestCase(0)]
    [TestCase(20_000)]
    public async Task StatementsThatFreeSpaceOrWriteOnlySchemaKeys_RunBelowTheWatermark(int mutationLimit)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) =
            await Setup(Options with { MaxMutationsPerTransaction = mutationLimit }, rows: 3);
        await Ddl(executor, db, "CREATE INDEX t_v ON t (v)");
        await Ddl(executor, db, "ALTER TABLE t ADD COLUMN w int64 DEFAULT (7)");
        await Ddl(executor, db, "CREATE TABLE kept AS SELECT id, v FROM t");
        await Ddl(executor, db, "CREATE TABLE emptied AS SELECT id, v FROM t");

        FillDisk();

        await Ddl(executor, db, "CREATE TABLE empty (id int64 PRIMARY KEY, v int64)");
        await Ddl(executor, db, "CREATE INDEX empty_v ON empty (v)");
        await Ddl(executor, db, "TRUNCATE TABLE emptied");
        CollectionAssert.IsEmpty(await Longs(executor, db, "SELECT id FROM emptied"));

        await Ddl(executor, db, "DROP INDEX t_v ON t");
        await WaitUntilEmpty(() => CountSecondaryEntries(database), "entries of the dropped index");
        await Ddl(executor, db, "ALTER TABLE t DROP COLUMN w");

        string rows = KvKeyBuilder.RowSpaceOf(database.Id, database.Schema.Tables["t"].EffectiveStorageId);
        Assert.AreEqual(3, await CountKeys(database, rows));
        await Ddl(executor, db, "DROP TABLE t FORCE");
        await WaitUntilEmpty(() => CountKeys(database, rows), "rows of the dropped table");

        await Ddl(executor, db, "DROP TABLE kept");
        CollectionAssert.AreEquivalent(new[] { "empty", "emptied" }, database.Schema.Tables.Keys);
    }

    /// <summary>The gate refuses new writes. A transaction that wrote before the disk filled can still end either way.</summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task ATransactionThatWroteBeforeTheDiskFilled_CanStillEnd(bool commit)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) =
            await Setup(Options with { MaxMutationsPerTransaction = 0 }, rows: 1);

        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, "INSERT INTO t (id, v) VALUES (2, 2)", null));

        FillDisk();
        if (commit)
            await database.Transactions.CommitAsync(tx);
        else
            await database.Transactions.RollbackIfNotCompletedAsync(tx);

        CollectionAssert.AreEqual(commit ? new long[] { 1, 2 } : new long[] { 1 }, await Longs(executor, db, "SELECT id FROM t ORDER BY id"));
    }
}
