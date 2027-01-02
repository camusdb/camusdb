/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The age of the rows when other nodes write with no report to this cache: the engines are nodes of a cluster, and
/// the watches are off. The TTL is then the only limit on the age of the rows, so it counts from the read and not from
/// the end of the statement. A client that reads slowly must not make the rows older than the limit. A strict entry has
/// no such age, because each hit compares it with the store.
/// </summary>
[TestFixture]
// Serial: boots an embedded Kahuna node per test, and the tests depend on time.
[NonParallelizable]
public sealed class TestQueryResultCacheFreshness : ResultCacheStatementTest
{
    protected override bool IsClusterMode => true;

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { QueryResultCacheClusterEvictionEnabled = false };

    [Test]
    public async Task RowsOlderThanTheTtl_AreNotStored()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        const string sql = "SELECT id, amount FROM orders {cache=age, ttl=500ms} ORDER BY id";

        Read slow = await Select(dbname, database, executor, sql, afterFirstRow: async () =>
        {
            await Write(dbname, otherDatabase, other, "UPDATE orders SET amount = 99 WHERE id = 'b'");
            await Task.Delay(1_000);
        });
        Assert.That(slow.Rows, Does.Contain("amount=2/id='b'"), "the snapshot is older than the write");

        Read next = await Select(dbname, database, executor, sql);
        Assert.That(next.Rows, Does.Contain("amount=99/id='b'"));
        Assert.That(next.Status, Is.EqualTo(QueryCacheStatus.Miss));
    }

    [Test]
    public async Task TheAgeOfAHit_CountsFromTheRead()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string sql = "SELECT id FROM orders {cache=age, ttl=10m} ORDER BY id";

        await Select(dbname, database, executor, sql, afterFirstRow: () => Task.Delay(400));

        Assert.That(await AgeOfHitAsync(dbname, database, executor, sql), Is.InRange(390, 30_000));
    }

    /// <summary>
    /// The transaction of the statement begins, and another node writes before the statement looks for its entry. The
    /// check must not read at the snapshot of the transaction, which is older than the write.
    /// </summary>
    [Test]
    public async Task AStrictHit_ShowsAWriteThatEndedBeforeTheProbe()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);
        const string sql = "SELECT id, amount FROM orders {cache=age, ttl=10m, strict} WHERE id = 'b'";
        await Select(dbname, database, executor, sql);
        Assert.That((await Select(dbname, database, executor, sql)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        KvTransaction early = database.Transactions.BeginReadOnly();
        await Write(dbname, otherDatabase, other, "UPDATE orders SET amount = 99 WHERE id = 'b'");

        Read read = await Select(dbname, database, executor, sql, tx: early);
        Assert.That((read.Rows, read.Status), Is.EqualTo(("amount=99/id='b'", QueryCacheStatus.StaleRevalidated)));
    }

    /// <summary>A change that is not committed is not in the result of a live read, so the entry stays valid, and the check does not wait for it.</summary>
    [Test]
    public async Task AStrictHit_DoesNotWaitForATransactionThatIsOpen()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        CommandExecutor other = CreateCommandExecutor(Options);
        DatabaseDescriptor otherDatabase = await other.OpenDatabase(dbname);

        foreach (string where in (string[])["WHERE id = 'b'", ""])
        {
            string sql = $"SELECT id, amount FROM orders {{cache=age, ttl=10m, strict}} {where} ORDER BY id";
            string rows = (await Select(dbname, database, executor, sql)).Rows;

            KvTransaction open = await otherDatabase.Transactions.BeginAsync();
            await other.ExecuteNonSQLQuery(new ExecuteSQLTicket(open, dbname, "UPDATE orders SET amount = amount + 1 WHERE id = 'b'", null));

            Assert.That(await Select(dbname, database, executor, sql).WaitAsync(TimeSpan.FromSeconds(4)), Is.EqualTo(new Read(rows, QueryCacheStatus.Hit, null)));

            await otherDatabase.Transactions.CommitAsync(open);
            Read next = await Select(dbname, database, executor, sql);
            Assert.That((next.Rows, next.Status), Is.EqualTo((await LiveRows(dbname, database, executor, sql), QueryCacheStatus.StaleRevalidated)));
            Assert.That(next.Rows, Is.Not.EqualTo(rows));
        }
    }

    private static async Task<long> AgeOfHitAsync(string dbname, DatabaseDescriptor database, CommandExecutor executor, string sql)
    {
        CacheMetadataHolder meta = new();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(database.Transactions.BeginReadOnly(), dbname, sql, null), meta);
        await foreach (QueryResultRow _ in cursor) { }

        Assert.That(meta.Status, Is.EqualTo(QueryCacheStatus.Hit));
        return meta.AgeMs!.Value;
    }
}
