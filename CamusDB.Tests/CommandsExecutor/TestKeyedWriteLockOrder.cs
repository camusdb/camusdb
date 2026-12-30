/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using Kahuna.Shared.KeyValue;
using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// In a pessimistic Serializable transaction, an UPDATE or a DELETE that names its row by the primary key
/// takes the exclusive row lock before it reads the row. As the first statement of its transaction it holds
/// nothing yet, so it waits for the holder of the row whatever the age of the two transactions.
///
/// <para>With a shared lock for the read and an upgrade before the write, the statement would hold a lock
/// when it meets the holder, and a younger transaction would fail at once.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestKeyedWriteLockOrder : BaseTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults)
        => defaults with { DefaultTransactionLocking = KeyValueTransactionLocking.Pessimistic, LockWaitDeadlineMs = 5_000 };

    private static Task<KvTransaction> Begin(DatabaseDescriptor db)
        => db.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

    private static Task Write(CommandExecutor executor, DatabaseDescriptor db, KvTransaction tx, string sql)
        => executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db.Name, sql, null));

    private static async Task<List<long>> Read(CommandExecutor executor, DatabaseDescriptor db, KvTransaction tx, string sql)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db.Name, sql, null));
        List<QueryResultRow> rows = await cursor.ToListAsync();
        return rows.ConvertAll(row => row.Row["v"].LongValue);
    }

    private async Task<(DatabaseDescriptor db, CommandExecutor executor)> CreateAccounts()
    {
        (_, DatabaseDescriptor db, CommandExecutor executor) = await CreateDatabase();
        KvTransaction ddl = await db.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, db.Name, "CREATE TABLE accounts (k INT64 PRIMARY KEY NOT NULL, v INT64 NOT NULL)", null));
        await db.Transactions.CommitAsync(ddl);

        KvTransaction load = await db.Transactions.BeginAsync();
        await Write(executor, db, load, "INSERT INTO accounts (k, v) VALUES (1, 10), (2, 20)");
        await db.Transactions.CommitAsync(load);

        // The lookups below then find the row id of each key without a read of the index.
        KvTransaction warm = await Begin(db);
        await Read(executor, db, warm, "SELECT v FROM accounts WHERE k = 1");
        await Read(executor, db, warm, "SELECT v FROM accounts WHERE k = 2");
        await db.Transactions.CommitAsync(warm);
        return (db, executor);
    }

    [TestCase("UPDATE accounts SET v = v + 1 WHERE k = 1", 11L)]
    [TestCase("DELETE FROM accounts WHERE k = 1", null)]
    public async Task FirstStatementOfAYoungerTransaction_WaitsForAnOlderReader(string write, long? expected)
    {
        (DatabaseDescriptor db, CommandExecutor executor) = await CreateAccounts();

        KvTransaction older = await Begin(db);
        Assert.That(await Read(executor, db, older, "SELECT v FROM accounts WHERE k = 1"), Is.EqualTo(new[] { 10L }));

        KvTransaction younger = await Begin(db);
        Task pending = Write(executor, db, younger, write);
        await Task.WhenAny(pending, Task.Delay(300));
        Assert.That(pending.IsCompleted, Is.False, "the write waits for the reader, and is not refused");

        await db.Transactions.CommitAsync(older);
        await pending;
        await db.Transactions.CommitAsync(younger);

        KvTransaction check = await Begin(db);
        List<long> values = await Read(executor, db, check, "SELECT v FROM accounts WHERE k = 1");
        await db.Transactions.CommitAsync(check);
        Assert.That(values, Is.EqualTo(expected is { } v ? new[] { v } : System.Array.Empty<long>()));
    }

    [Test]
    public async Task ManyFirstStatementUpdatesOfOneRow_AllCommitWithoutARetry()
    {
        (DatabaseDescriptor db, CommandExecutor executor) = await CreateAccounts();
        const int writers = 12;

        await Task.WhenAll(Enumerable.Range(0, writers).Select(async _ =>
        {
            KvTransaction tx = await Begin(db);
            await Write(executor, db, tx, "UPDATE accounts SET v = v + 1 WHERE k = 1");
            await db.Transactions.CommitAsync(tx);
        }));

        KvTransaction check = await Begin(db);
        Assert.That(await Read(executor, db, check, "SELECT v FROM accounts WHERE k = 1"), Is.EqualTo(new[] { 10L + writers }));
        await db.Transactions.CommitAsync(check);
    }

    [Test]
    public async Task ConcurrentUpdatesOfTheSameRows_LoseNoWrite()
    {
        (DatabaseDescriptor db, CommandExecutor executor) = await CreateAccounts();
        const int writers = 8;
        const int rounds = 5;

        await Task.WhenAll(Enumerable.Range(0, writers).Select(async writer =>
        {
            string keys = writer % 2 == 0 ? "1, 2" : "2, 1";
            for (int done = 0; done < rounds;)
            {
                KvTransaction tx = await Begin(db);
                try
                {
                    await Write(executor, db, tx, $"UPDATE accounts SET v = v + 1 WHERE k IN ({keys})");
                    await db.Transactions.CommitAsync(tx);
                    done++;
                }
                catch (CamusDBException e) when (e.Code is CamusDBErrorCodes.TransactionConflict or CamusDBErrorCodes.TransactionMustRetry)
                {
                    await db.Transactions.RollbackIfNotCompletedAsync(tx);
                }
            }
        }));

        KvTransaction check = await Begin(db);
        Assert.That(await Read(executor, db, check, "SELECT v FROM accounts ORDER BY k"), Is.EqualTo(new[] { 10L + writers * rounds, 20L + writers * rounds }));
        await db.Transactions.CommitAsync(check);
    }

    [Test]
    public async Task TheSourceOfAnInsertSelect_StaysReadableForOtherTransactions()
    {
        (DatabaseDescriptor db, CommandExecutor executor) = await CreateAccounts();

        KvTransaction copy = await Begin(db);
        await Write(executor, db, copy, "INSERT INTO accounts (k, v) SELECT k + 100, v FROM accounts WHERE k = 1");

        KvTransaction reader = await Begin(db);
        Assert.That(await Read(executor, db, reader, "SELECT v FROM accounts WHERE k = 1"), Is.EqualTo(new[] { 10L }));

        await db.Transactions.CommitAsync(reader);
        await db.Transactions.CommitAsync(copy);
    }

    [Test]
    public async Task TwoTransactionsThatWriteTwoRowsInOppositeOrder_OneFailsAtOnce()
    {
        (DatabaseDescriptor db, CommandExecutor executor) = await CreateAccounts();

        KvTransaction older = await Begin(db);
        await Write(executor, db, older, "UPDATE accounts SET v = v + 1 WHERE k = 1");
        KvTransaction younger = await Begin(db);
        await Write(executor, db, younger, "UPDATE accounts SET v = v + 1 WHERE k = 2");

        Task olderWaits = Write(executor, db, older, "UPDATE accounts SET v = v + 1 WHERE k = 2");
        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(
            () => Write(executor, db, younger, "UPDATE accounts SET v = v + 1 WHERE k = 1"));
        Assert.That(refused!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionConflict));
        await db.Transactions.RollbackIfNotCompletedAsync(younger);

        await olderWaits;
        await db.Transactions.CommitAsync(older);

        KvTransaction check = await Begin(db);
        Assert.That(await Read(executor, db, check, "SELECT v FROM accounts ORDER BY k"), Is.EqualTo(new[] { 11L, 21L }));
        await db.Transactions.CommitAsync(check);
    }
}
