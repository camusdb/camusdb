/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using Kahuna.Shared.KeyValue;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A full table scan that reads several ranges of the table at the same time
/// (<see cref="CamusDBOptions.MaxQueryParallelism"/> above 1) returns the rows of the scan that reads the table
/// from start to end: the same rows, cells and order. The table has more rows than two ranges
/// (<see cref="RowRangeMarks.RowsPerRange"/>), and the store learns where to divide it from the first full
/// scan, so each test reads the table once before the scan it checks and asserts that this scan was divided.
/// The setting is fixed per engine, so the comparison uses a second engine over the same database.
/// </summary>
[NonParallelizable]
internal sealed class TestParallelTableScan : BaseTest
{
    private const int Rows = 2 * RowRangeMarks.RowsPerRange + 1_500;

    private const int Ranges = 3;

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults)
        => defaults with { MaxQueryParallelism = 4 };

    private static async Task<List<QueryResultRow>> QueryAsync(
        CommandExecutor executor, string db, KvTransaction tx, string sql, Dictionary<string, ColumnValue>? parameters = null)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, parameters));
        return await cursor.ToListAsync();
    }

    /// <summary>Runs <paramref name="work"/> in a transaction that commits, or rolls back when it throws.</summary>
    private static async Task<T> InTransactionAsync<T>(DatabaseDescriptor database, Func<KvTransaction, Task<T>> work, CamusIsolationLevel? isolation = null)
    {
        KvTransaction tx = await database.Transactions.BeginAsync(isolation);
        try
        {
            T result = await work(tx);
            await database.Transactions.CommitAsync(tx);
            return result;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static Task<List<QueryResultRow>> SelectAsync(
        CommandExecutor executor, DatabaseDescriptor database, string db, string sql,
        Dictionary<string, ColumnValue>? parameters = null, CamusIsolationLevel? isolation = null) =>
        InTransactionAsync(database, tx => QueryAsync(executor, db, tx, sql, parameters), isolation);

    private static Task<int> WriteAsync(
        CommandExecutor executor, DatabaseDescriptor database, string db, string sql, CamusIsolationLevel? isolation = null) =>
        InTransactionAsync(database, async tx => (await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null))).ModifiedRows, isolation);

    private static Task DdlAsync(CommandExecutor executor, string db, string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db, sql, null));

    private async Task<(string db, DatabaseDescriptor database, CommandExecutor executor)> CreateReadingsAsync()
    {
        CommandExecutor executor = CreateCommandExecutor();

        // The branch test writes the name into a statement, so it must start with a letter.
        string db = "r" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, executor);

        await DdlAsync(executor, db, "CREATE TABLE readings (id INT64 PRIMARY KEY, name STRING, num INT64, grp INT64, note STRING NULL)");
        await DdlAsync(executor, db, "CREATE TABLE tags (id INT64 PRIMARY KEY, label STRING)");

        const int step = 2_000;
        for (int from = 0; from < Rows; from += step)
            await WriteAsync(executor, database, db, InsertSql(from, Math.Min(from + step, Rows)));

        await WriteAsync(executor, database, db, "INSERT INTO tags (id, label) SELECT g, 'tag' || CAST(g AS STRING) FROM generate_series(0, 6) g");
        return (db, database, executor);
    }

    /// <summary>Rows <paramref name="from"/> to <paramref name="until"/> (exclusive); each third note is NULL.</summary>
    private static string InsertSql(int from, int until) =>
        "INSERT INTO readings (id, name, num, grp, note) "
        + "SELECT g, 'n' || CAST(g AS STRING), g, g % 7, CASE WHEN g % 3 = 0 THEN NULL ELSE 'note' || CAST(g % 11 AS STRING) END "
        + $"FROM generate_series({from}, {until - 1}) g";

    /// <summary>Reads the whole table once, so the store knows where to divide it.</summary>
    private static Task LearnRangesAsync(CommandExecutor executor, DatabaseDescriptor database, string db) =>
        SelectAsync(executor, database, db, "SELECT COUNT(*) AS c FROM readings");

    private static long RangesRead(CommandExecutor executor) => executor.QueryExecutorForTests.TableScanner.RangesRead;

    private async Task<(CommandExecutor executor, DatabaseDescriptor database)> OpenSequentialAsync(string db)
    {
        CommandExecutor executor = CreateCommandExecutor(Options with { MaxQueryParallelism = 1 });
        DatabaseDescriptor database = await executor.OpenDatabase(db);
        TrackDatabase(db, executor);
        return (executor, database);
    }

    private static List<string> Text(List<QueryResultRow> rows) =>
        rows.ConvertAll(row => string.Join('|', row.Row.OrderBy(cell => cell.Key, StringComparer.Ordinal).Select(cell => $"{cell.Key}={cell.Value.Type}:{cell.Value}")));

    [Test]
    public async Task EveryShape_ReturnsTheRowsOfTheSequentialScan()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        (CommandExecutor sequential, DatabaseDescriptor sequentialDatabase) = await OpenSequentialAsync(db);
        await LearnRangesAsync(executor, database, db);

        Dictionary<string, ColumnValue> parameters = new() { ["@low"] = new ColumnValue(ColumnType.Integer64, 3_000L) };

        string[] shapes =
        [
            "SELECT * FROM readings",
            "SELECT id, note FROM readings WHERE num >= 100 AND num < 9000",
            "SELECT name FROM readings WHERE num % 97 = 0",
            "SELECT id FROM readings WHERE num > @low",
            "SELECT id, name FROM readings WHERE note IS NULL",
            "SELECT id, name FROM readings WHERE name LIKE '%99' OR note = 'note3'",
            "SELECT id FROM readings WHERE grp IN (1, 2, 3) AND CASE WHEN num > 5000 THEN name ELSE note END <> 'note1'",
            "SELECT id, num FROM readings WHERE num < 0",
            "SELECT COUNT(*) AS c FROM readings",
            "SELECT COUNT(*) AS c, SUM(num) AS s, MIN(name) AS lo, MAX(note) AS hi FROM readings WHERE num > 10",
            "SELECT grp, COUNT(*) AS c, SUM(num) AS s FROM readings GROUP BY grp ORDER BY grp",
            "SELECT DISTINCT note FROM readings ORDER BY note",
            "SELECT id, name FROM readings ORDER BY num DESC LIMIT 20",
            // The consumer runs these filters: they need a query for each row, or read the clock.
            "SELECT id FROM readings r WHERE EXISTS (SELECT 1 FROM tags t WHERE t.id = r.num - 9000)",
            "SELECT id FROM readings WHERE num < 9500 AND now() > '2020-01-01'",
            // A join reads its leaves through the same scanner.
            "SELECT r.id, t.label FROM readings r JOIN tags t ON r.grp = t.id WHERE r.num > 4000 AND t.label <> 'tag3'",
            "SELECT r.id, t.label FROM readings r LEFT JOIN tags t ON t.id = r.num WHERE r.num % 5 = 0",
            "SELECT id FROM readings WHERE num IN (SELECT id + 9000 FROM tags)",
        ];

        List<string> whole = [];

        foreach (CamusIsolationLevel isolation in new[] { CamusIsolationLevel.Serializable, CamusIsolationLevel.ReadCommitted })
        {
            foreach (string sql in shapes)
            {
                long before = RangesRead(executor);
                List<QueryResultRow> actual = await SelectAsync(executor, database, db, sql, parameters, isolation);

                if (RangesRead(executor) - before < Ranges)
                    whole.Add($"{isolation}: {sql}");

                List<QueryResultRow> expected = await SelectAsync(sequential, sequentialDatabase, db, sql, parameters, isolation);

                Assert.That(Text(actual), Is.EqualTo(Text(expected)), $"{isolation}: {sql}");
                Assert.That(actual.ConvertAll(row => row.RowId), Is.EqualTo(expected.ConvertAll(row => row.RowId)), $"{isolation}, row ids: {sql}");
            }
        }

        Assert.That(whole, Is.Empty, "scans that read the table as a whole");
        Assert.That(RangesRead(sequential), Is.Zero, "the engine with parallelism 1 divides nothing");
        Assert.That(FreeSlots(executor), Is.EqualTo(Slots), "every reader gave its slot back");
    }

    /// <summary>The reader slots of an engine: one for every two cores.</summary>
    private static int Slots => Math.Max(1, Environment.ProcessorCount / 2);

    private static int FreeSlots(CommandExecutor executor) => executor.QueryExecutorForTests.TableScanner.Budget.Free;

    [Test]
    public async Task FirstFullScan_ReadsTheTableWhole_AndTeachesTheNextOne()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();

        // A scan that stops early has not seen the whole table, so it teaches nothing.
        await SelectAsync(executor, database, db, "SELECT id FROM readings WHERE num >= 0 LIMIT 3");
        await LearnRangesAsync(executor, database, db);
        Assert.That(RangesRead(executor), Is.Zero, "nothing was known before the first full scan");

        await LearnRangesAsync(executor, database, db);
        Assert.That(RangesRead(executor), Is.EqualTo(Ranges));

        // The table grows by two ranges. The next scan still uses the old cuts and then replaces them.
        for (int from = Rows; from < Rows + 2 * RowRangeMarks.RowsPerRange; from += 2_048)
            await WriteAsync(executor, database, db, InsertSql(from, from + 2_048));

        const int grown = Rows + 2 * RowRangeMarks.RowsPerRange;

        foreach (int ranges in new[] { Ranges, Ranges + 2 })
        {
            long before = RangesRead(executor);
            List<QueryResultRow> count = await SelectAsync(executor, database, db, "SELECT COUNT(*) AS c, SUM(num) AS s FROM readings");

            Assert.That(count[0].Row["c"].LongValue, Is.EqualTo(grown));
            Assert.That(count[0].Row["s"].LongValue, Is.EqualTo((long)grown * (grown - 1) / 2));
            Assert.That(RangesRead(executor) - before, Is.EqualTo(ranges));
        }
    }

    /// <summary>The row a cut names, and the rows beside it, are gone. The cut still divides the table.</summary>
    [Test]
    public async Task DeletedRowsAtTheCuts_LeaveNoGapAndNoDuplicate()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        await LearnRangesAsync(executor, database, db);

        const int cut = RowRangeMarks.RowsPerRange;
        await WriteAsync(executor, database, db, $"DELETE FROM readings WHERE num >= {cut - 5} AND num <= {cut + 5}");
        await WriteAsync(executor, database, db, $"DELETE FROM readings WHERE num >= {2 * cut} AND num < {2 * cut + 100}");

        long before = RangesRead(executor);
        List<QueryResultRow> rows = await SelectAsync(executor, database, db, "SELECT num FROM readings");

        Assert.That(RangesRead(executor) - before, Is.EqualTo(Ranges));
        Assert.That(
            rows.ConvertAll(row => row.Row["num"].LongValue),
            Is.EqualTo(Enumerable.Range(0, Rows).Where(n => n is not (>= cut - 5 and <= cut + 5) and not (>= 2 * cut and < 2 * cut + 100)).Select(n => (long)n)));
    }

    [Test]
    public async Task ScanThatStopsEarly_ReadsOneRange_AndGivesTheSlotsBack()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        await LearnRangesAsync(executor, database, db);

        long before = RangesRead(executor);
        List<QueryResultRow> first = await SelectAsync(executor, database, db, "SELECT num FROM readings WHERE num >= 10 LIMIT 5");

        Assert.That(first.ConvertAll(row => row.Row["num"].LongValue), Is.EqualTo(new long[] { 10, 11, 12, 13, 14 }));
        Assert.That(RangesRead(executor) - before, Is.EqualTo(1), "one range until the consumer finished one");

        // Stops inside the second range, while the third one is read.
        await SelectAsync(executor, database, db, $"SELECT num FROM readings WHERE num >= 10 LIMIT {RowRangeMarks.RowsPerRange + 10}");
        Assert.That(FreeSlots(executor), Is.EqualTo(Slots));
    }

    /// <summary>
    /// The filter fails on one row of the last range. The rows before that row arrive first, and a limit that
    /// stops before it returns no error, as in a scan of the whole table.
    /// </summary>
    [Test]
    public async Task ErrorInALaterRange_ComesAfterTheRowsBeforeIt()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        (CommandExecutor sequential, DatabaseDescriptor sequentialDatabase) = await OpenSequentialAsync(db);
        await LearnRangesAsync(executor, database, db);

        const int badRow = 2 * RowRangeMarks.RowsPerRange + 700;
        string sql = $"SELECT num FROM readings WHERE 100000 / (num - {badRow}) < 100000000";

        long before = RangesRead(executor);
        (int rows, string error) = await DrainUntilErrorAsync(executor, database, db, sql);
        Assert.That(RangesRead(executor) - before, Is.EqualTo(Ranges));

        Assert.That((rows, error), Is.EqualTo(await DrainUntilErrorAsync(sequential, sequentialDatabase, db, sql)));
        Assert.That(rows, Is.EqualTo(badRow));

        List<QueryResultRow> limited = await SelectAsync(executor, database, db, sql + $" LIMIT {badRow}");
        Assert.That(limited, Has.Count.EqualTo(badRow));
        Assert.That(FreeSlots(executor), Is.EqualTo(Slots));
    }

    private static async Task<(int rows, string error)> DrainUntilErrorAsync(CommandExecutor executor, DatabaseDescriptor database, string db, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        int rows = 0;

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));

            await foreach (QueryResultRow _ in cursor)
                rows++;

            return (rows, "");
        }
        catch (CamusDBException ex)
        {
            return (rows, ex.Code + " " + ex.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    [Test]
    public async Task CancelledScan_StopsItsReaders()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        await LearnRangesAsync(executor, database, db);

        using CancellationTokenSource cancel = new();
        KvTransaction tx = await database.Transactions.BeginAsync();
        int rows = 0;

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, db, "SELECT num FROM readings", null, cancellationToken: cancel.Token));

            Assert.CatchAsync<OperationCanceledException>(async () =>
            {
                await foreach (QueryResultRow _ in cursor)
                {
                    if (++rows == RowRangeMarks.RowsPerRange + 1)
                        await cancel.CancelAsync();
                }
            });
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.That(rows, Is.EqualTo(RowRangeMarks.RowsPerRange + 1));
        Assert.That(FreeSlots(executor), Is.EqualTo(Slots));
    }

    /// <summary>
    /// Another transaction changes every range after the scan returned its first row. The ranges read later must
    /// still show the state of the first one.
    /// </summary>
    [TestCase(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite)]
    [TestCase(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadOnly)]
    [TestCase(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly)]
    public async Task ConcurrentCommit_IsSeenByNoRange(CamusIsolationLevel isolation, CamusTransactionMode mode)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        await LearnRangesAsync(executor, database, db);

        long before = RangesRead(executor);
        KvTransaction tx = await database.Transactions.BeginAsync(isolation, mode);
        List<long> seen = [];

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, "SELECT num FROM readings", null));

            await foreach (QueryResultRow row in cursor)
            {
                seen.Add(row.Row["num"].LongValue);

                if (seen.Count != 1)
                    continue;

                await WriteAsync(executor, database, db, "UPDATE readings SET num = num + 1000000 WHERE grp = 2", CamusIsolationLevel.ReadCommitted);
                await WriteAsync(executor, database, db, "DELETE FROM readings WHERE grp = 5", CamusIsolationLevel.ReadCommitted);
                await WriteAsync(executor, database, db, InsertSql(Rows, Rows + 50), CamusIsolationLevel.ReadCommitted);
            }
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.That(RangesRead(executor) - before, Is.GreaterThanOrEqualTo(Ranges));
        Assert.That(seen, Is.EqualTo(Enumerable.Range(0, Rows).Select(n => (long)n)));
    }

    /// <summary>
    /// A transaction that wrote must see its own rows, and an optimistic one must register what it reads for the
    /// commit check. Both need one scan with the identity of the transaction.
    /// </summary>
    [Test]
    public async Task TransactionThatNeedsItsIdentity_ReadsTheTableWhole()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        await LearnRangesAsync(executor, database, db);
        long before = RangesRead(executor);

        foreach (CamusIsolationLevel isolation in new[] { CamusIsolationLevel.Serializable, CamusIsolationLevel.ReadCommitted })
        {
            KvTransaction writer = await database.Transactions.BeginAsync(isolation);
            try
            {
                await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, db, "UPDATE readings SET num = -1 WHERE id = 8000", null));
                await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, db, "DELETE FROM readings WHERE id = 1", null));

                List<QueryResultRow> own = await QueryAsync(executor, db, writer, "SELECT id, num FROM readings");
                Assert.That(own, Has.Count.EqualTo(Rows - 1), isolation.ToString());
                Assert.That(own.Single(row => row.Row["num"].LongValue == -1).Row["id"].LongValue, Is.EqualTo(8000), isolation.ToString());
            }
            finally
            {
                await database.Transactions.RollbackIfNotCompletedAsync(writer);
            }
        }

        KvTransaction optimistic = await database.Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite, locking: KeyValueTransactionLocking.Optimistic);
        try
        {
            Assert.That(await QueryAsync(executor, db, optimistic, "SELECT id FROM readings"), Has.Count.EqualTo(Rows));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(optimistic);
        }

        // The locate scans of the UPDATE and the DELETE read by primary key, so no scan above was divided.
        Assert.That(RangesRead(executor), Is.EqualTo(before));
    }

    [TestCase(CamusIsolationLevel.Serializable)]
    [TestCase(CamusIsolationLevel.ReadCommitted)]
    public async Task WriteStatementsOverTheWholeTable_SeeEachRowOnce(CamusIsolationLevel isolation)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        await LearnRangesAsync(executor, database, db);

        int copied = await WriteAsync(executor, database, db,
            "INSERT INTO readings (id, name, num, grp, note) SELECT id + 1000000, name, num, 100, note FROM readings", isolation);
        Assert.That(copied, Is.EqualTo(Rows));

        int updated = await WriteAsync(executor, database, db, "UPDATE readings SET num = num + 1 WHERE grp = 100", isolation);
        Assert.That(updated, Is.EqualTo(Rows));

        int deleted = await WriteAsync(executor, database, db, "DELETE FROM readings WHERE grp < 100", isolation);
        Assert.That(deleted, Is.EqualTo(Rows));

        List<QueryResultRow> left = await SelectAsync(executor, database, db, "SELECT COUNT(*) AS c, SUM(num) AS s FROM readings", isolation: isolation);
        Assert.That(left[0].Row["c"].LongValue, Is.EqualTo(Rows));
        Assert.That(left[0].Row["s"].LongValue, Is.EqualTo((long)Rows * (Rows + 1) / 2));
    }

    /// <summary>The rows of a branch come from a merge of its own store and its parent's, which has no ranges.</summary>
    [Test]
    public async Task Branch_ReadsTheMergedTableWhole()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        await LearnRangesAsync(executor, database, db);

        string branchName = "b" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor branch = (await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            null!, db, $"CREATE DATABASE {branchName} BRANCH FROM {db}", null))).Database!;
        TrackDatabase(branchName, executor);

        await WriteAsync(executor, branch, branchName, "DELETE FROM readings WHERE id = 4096");
        await WriteAsync(executor, branch, branchName, InsertSql(Rows, Rows + 10));

        long before = RangesRead(executor);

        for (int i = 0; i < 2; i++)
        {
            List<QueryResultRow> rows = await SelectAsync(executor, branch, branchName, "SELECT id FROM readings");
            Assert.That(rows.ConvertAll(row => row.Row["id"].LongValue), Is.EqualTo(Enumerable.Range(0, Rows + 10).Where(n => n != 4096).Select(n => (long)n)));
        }

        Assert.That(RangesRead(executor), Is.EqualTo(before));
    }

    /// <summary>
    /// Large values among plain rows, for a filter that keeps nearly all rows and for one that keeps few. A row
    /// whose value is fetched later must not let the plain rows after it pass.
    /// </summary>
    [Test]
    public async Task LargeValuesAmongPlainRows_KeepOrderAndContent()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        (CommandExecutor sequential, DatabaseDescriptor sequentialDatabase) = await OpenSequentialAsync(db);
        await DdlAsync(executor, db, "CREATE TABLE docs (id INT64 PRIMARY KEY, num INT64, body STRING)");

        Random random = new(20261230);
        for (int from = 0; from < Rows; from += 500)
        {
            StringBuilder sql = new("INSERT INTO docs (id, num, body) VALUES ");
            for (int i = from; i < Math.Min(from + 500, Rows); i++)
                sql.Append(i == from ? "" : ", ").Append($"({i}, {i}, '{(i % 41 == 0 ? Noise(random, 3_000) : "body" + i)}')");

            await WriteAsync(executor, database, db, sql.ToString());
        }

        await SelectAsync(executor, database, db, "SELECT COUNT(*) AS c FROM docs");
        TableDescriptor table = await executor.OpenTable(new OpenTableTicket(db, "docs"));

        foreach (string sql in new[] { "SELECT * FROM docs", "SELECT id, body FROM docs WHERE num <> 77", "SELECT body FROM docs WHERE num % 50 < 2" })
        {
            foreach (CamusIsolationLevel isolation in new[] { CamusIsolationLevel.Serializable, CamusIsolationLevel.ReadCommitted })
            {
                long before = RangesRead(executor);
                long fetches = table.Store.LargeValueFetchCalls;

                List<QueryResultRow> actual = await SelectAsync(executor, database, db, sql, isolation: isolation);

                Assert.That(RangesRead(executor) - before, Is.EqualTo(Ranges), sql);
                Assert.That(table.Store.LargeValueFetchCalls, Is.GreaterThan(fetches), "the query read an out-of-line value");
                Assert.That(Text(actual), Is.EqualTo(Text(await SelectAsync(sequential, sequentialDatabase, db, sql, isolation: isolation))), sql);
            }
        }
    }

    private static string Noise(Random random, int length)
    {
        const string alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        return string.Create(length, random, static (chars, source) =>
        {
            for (int i = 0; i < chars.Length; i++)
                chars[i] = alphabet[source.Next(alphabet.Length)];
        });
    }

    /// <summary>EXPLAIN (ANALYZE) counts the rows of every range once.</summary>
    [Test]
    public async Task ExplainAnalyze_CountsTheRowsOfAllRanges()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateReadingsAsync();
        await LearnRangesAsync(executor, database, db);

        long before = RangesRead(executor);
        List<QueryResultRow> plan = await SelectAsync(executor, database, db, "EXPLAIN (ANALYZE) SELECT id FROM readings WHERE num < 100");

        Assert.That(RangesRead(executor) - before, Is.EqualTo(Ranges));
        Assert.That(string.Join('\n', Text(plan)), Does.Contain(Rows.ToString()));
    }
}
