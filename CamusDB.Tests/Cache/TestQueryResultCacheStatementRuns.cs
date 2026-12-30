/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;
using CamusDB.Core.Transactions.Models;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The run of a cached statement from its start to its end: an attempt that a schema change drops, readers beside a
/// writer, and the counter of the outcomes.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCacheStatementRuns : ResultCacheStatementTest
{
    private static readonly AsyncLocal<object?> OwningFlow = new();

    [TearDown]
    public void StopDiagnostics() => ServerDiagnostics.Enabled = false;

    /// <summary>
    /// Creates a table in a transaction. A statement whose text holds the name of the table starts again when it met
    /// this commit, because the name could have another meaning now. The tables that the statement reads do not
    /// change, so nothing but the drop of the attempt keeps its rows out of the cache.
    /// </summary>
    private static async Task CreateTableInATransaction(string dbname, DatabaseDescriptor database, CommandExecutor executor, string table)
    {
        KvTransaction ddl = await database.Transactions.BeginAsync();
        ddl.MarkSessionOwned();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, dbname, $"CREATE TABLE {table} (id STRING NOT NULL PRIMARY KEY)", null));
        await database.Transactions.CommitAsync(ddl);
    }

    /// <summary>
    /// A schema change ends after the plan and before the first row. The attempt is dropped, also when it had no row to
    /// return: such an attempt reaches its end in the pull that finds the schema change. The next attempt runs, so
    /// the outcome is a miss, and not a hit on what the dropped one stored.
    /// </summary>
    [TestCase("SELECT id FROM orders {cache=c} WHERE amount = 1", "amount", "id='a'", TestName = "ADroppedAttempt_WithARow")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE amount = 99", "amount", "", TestName = "ADroppedAttempt_WithNoRow")]
    [TestCase("SELECT o.id FROM orders o {cache=c} JOIN refunds r ON r.order_id = o.id WHERE o.amount = 99", "r", "", TestName = "ADroppedAttempt_OfAJoinWithNoRow")]
    public async Task ADroppedAttempt_StoresNothing(string sql, string newTable, string expected)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(Options with { TransactionalDdlEnabled = true });

        CacheMetadataHolder meta = new();
        KvTransaction tx = database.Transactions.BeginReadOnly();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null), meta);

        await CreateTableInATransaction(dbname, database, executor, newTable);

        Assert.That(string.Join(",", (await cursor.ToListAsync()).Select(Render)), Is.EqualTo(expected));
        Assert.That(meta.Status, Is.EqualTo(QueryCacheStatus.Miss));
        Assert.That(tx.DependencyCollector, Is.Null);
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(new Read(expected, QueryCacheStatus.Hit, null)));
    }

    /// <summary>
    /// A second reader waits for an attempt that is then dropped. The drop wakes it, so neither of the two waits for
    /// the full time.
    /// </summary>
    [Test]
    public async Task ADroppedAttempt_WakesTheReadersThatWaitForIt()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(
            Options with { TransactionalDdlEnabled = true, QueryResultCacheSingleFlightWaitMs = 60_000 });
        const string sql = "SELECT id FROM orders {cache=c} WHERE amount = 1";

        (_, IAsyncEnumerable<QueryResultRow> first) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(database.Transactions.BeginReadOnly(), dbname, sql, null), new CacheMetadataHolder());

        Task<Read> second = Task.Run(() => Select(dbname, database, executor, sql));
        string key = KeyOf(database, sql, "orders");

        for (int i = 0; i < 1_000 && Cache.WaiterCount(key) == 0; i++)
            await Task.Delay(10);

        Assert.That(Cache.WaiterCount(key), Is.EqualTo(1));

        await CreateTableInATransaction(dbname, database, executor, "amount");
        long started = Environment.TickCount64;

        Assert.That((await first.ToListAsync()).Count, Is.EqualTo(1));
        Assert.That((await second).Rows, Is.EqualTo("id='a'"));
        Assert.That(Environment.TickCount64 - started, Is.LessThan(30_000));
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));
    }

    /// <summary>An explicit transaction uses no entry and stores none, whatever its isolation level and its mode are.</summary>
    [Test]
    public async Task AnExplicitTransaction_DoesNotUseTheCache([Values] CamusIsolationLevel isolation, [Values] CamusTransactionMode mode)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string sql = "SELECT o.id FROM orders o {cache=c} JOIN refunds r ON r.order_id = o.id";
        Read bypass = new("id='b'", QueryCacheStatus.Bypass, "in-transaction");

        KvTransaction tx = await database.Transactions.BeginAsync(isolation, mode);
        tx.MarkSessionOwned();

        Assert.That(await Select(dbname, database, executor, sql, tx: tx), Is.EqualTo(bypass));
        Assert.That(Cache.EntryCount, Is.Zero);

        await Select(dbname, database, executor, sql);
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));
        Assert.That(await Select(dbname, database, executor, sql, tx: tx), Is.EqualTo(bypass));

        await database.Transactions.RollbackAsync(tx);
    }

    /// <summary>
    /// A writer changes the second table of a join, and readers ask for the cached join. A read that starts after a
    /// commit ended must show it, whether the cache or a run answers.
    /// </summary>
    [Test]
    public async Task ReadersBesideAWriterOfTheSecondTable_NeverSeeAnOldValueAfterACommit([Values] bool keyRange)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(Options with { KeyRangeShardingEnabled = keyRange });
        await Write(dbname, database, executor, "CREATE TABLE rates (order_id STRING NOT NULL PRIMARY KEY, v INT64 NOT NULL)");
        await Write(dbname, database, executor, "INSERT INTO rates (order_id, v) VALUES ('a', 0), ('b', 0)");
        const string sql = "SELECT r.v FROM orders o {cache=c} JOIN rates r ON r.order_id = o.id WHERE o.id = 'b'";

        int committed = 0;
        using CancellationTokenSource done = new();
        ConcurrentBag<QueryCacheStatus> statuses = [];

        Task[] readers = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                int atLeast = Volatile.Read(ref committed);
                Read read = await Select(dbname, database, executor, sql);
                statuses.Add(read.Status);

                Assert.That(int.Parse(read.Rows["v=".Length..]), Is.GreaterThanOrEqualTo(atLeast), read.Status.ToString());
            }
        })).ToArray();

        for (int value = 1; value <= 150; value++)
        {
            await Write(dbname, database, executor, $"UPDATE rates SET v = {value} WHERE order_id = 'b'");
            Volatile.Write(ref committed, value);

            // Time for a miss and some hits before the next write.
            if (value % 3 == 0)
                await Task.Delay(5);
        }

        done.Cancel();
        await Task.WhenAll(readers);

        Assert.That(statuses, Does.Contain(QueryCacheStatus.Hit).And.Contain(QueryCacheStatus.Miss));
        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo("v=150"));
    }

    /// <summary>Each cached statement counts once, with the status that its response has.</summary>
    [Test]
    public async Task EachOutcome_IsCountedOnce()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string sql = "SELECT o.id FROM orders o {cache=c} JOIN refunds r ON r.order_id = o.id";

        ConcurrentQueue<string> results = [];
        ConcurrentQueue<string> refusals = [];
        object flow = new();
        OwningFlow.Value = flow;

        using MeterListener listener = new();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == ServerDiagnostics.MeterName && instrument.Name is "camus.query_cache.requests" or "camus.query_cache.refusals")
                l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            // The meter belongs to the process. An engine of another fixture can still run statements.
            if (ReferenceEquals(OwningFlow.Value, flow))
                (instrument.Name == "camus.query_cache.requests" ? results : refusals).Enqueue($"{tags[0].Value}:{value}");
        });
        listener.Start();
        ServerDiagnostics.Enabled = true;

        await Select(dbname, database, executor, sql);
        await Select(dbname, database, executor, sql);
        await Select(dbname, database, executor, sql.Replace("o.id FROM", "gen_id() AS g FROM"));
        await Select(dbname, database, executor, "SELECT id FROM orders");
        await Select(dbname, database, executor, sql.Replace("{cache=c}", "{cache=d}"),
            afterFirstRow: () => Write(dbname, database, executor, "DELETE FROM refunds WHERE id = 'r1'"));

        Assert.That(results, Is.EqualTo(new[] { "miss:1", "hit:1", "bypass:1", "evicted-before-publish:1" }));
        Assert.That(refusals, Is.EqualTo(new[] { "non-deterministic:1", "in-flight-write:1" }));
    }
}
