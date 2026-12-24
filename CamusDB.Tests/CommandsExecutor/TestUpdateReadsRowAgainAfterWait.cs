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
using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using NUnit.Framework;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// An <c>UPDATE</c> by primary key of an optimistic transaction that waits for another transaction, and
/// finds after the wait that the row changed. The statement must read the row again and compute its new
/// values from it, in the same transaction, so that several writers of one row all commit in turn. A
/// transaction that decided on the row before, in an earlier statement or by not writing it, must still
/// be refused when the row changed.
/// </summary>
[TestFixture(CamusIsolationLevel.Serializable)]
[TestFixture(CamusIsolationLevel.ReadCommitted)]
[NonParallelizable]
internal sealed class TestUpdateReadsRowAgainAfterWait : BaseTest
{
    private readonly CamusIsolationLevel isolation;

    public TestUpdateReadsRowAgainAfterWait(CamusIsolationLevel isolation) => this.isolation = isolation;

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults)
        => defaults with
        {
            DefaultIsolationLevel = isolation,
            DefaultTransactionLocking = KeyValueTransactionLocking.Optimistic,

            // The tests check that a wait does not make a statement fail. On a slow machine a queue of
            // writers can be longer than the default deadline, which is a different refusal.
            LockWaitDeadlineMs = 30_000,
        };

    private static Task<ExecuteNonSQLResult> ExecAsync(CommandExecutor executor, string db, KvTransaction tx, string sql)
        => executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));

    private static async Task<List<QueryResultRow>> QueryAsync(CommandExecutor executor, string db, KvTransaction tx, string sql)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));
        return await cursor.ToListAsync();
    }

    private Task<KvTransaction> BeginAsync(DatabaseDescriptor database)
        => database.Transactions.BeginAsync(isolation, CamusTransactionMode.ReadWrite);

    private async Task<(string db, DatabaseDescriptor database, CommandExecutor executor)> SetupAsync()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db,
            "CREATE TABLE accounts (id INT64 PRIMARY KEY, balance INT64, grade INT64)", null));
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db,
            "CREATE INDEX accounts_grade ON accounts (grade)", null));

        KvTransaction seed = await BeginAsync(database);
        await ExecAsync(executor, db, seed, "INSERT INTO accounts (id, balance, grade) VALUES (1, 100, 0), (2, 100, 0)");
        await database.Transactions.CommitAsync(seed);

        // The statements of the tests name their row by primary key. A read by key puts the row id in the
        // cache, as the first statement on a node does.
        KvTransaction warm = await BeginAsync(database);
        await QueryAsync(executor, db, warm, "SELECT balance FROM accounts WHERE id = 1");
        await QueryAsync(executor, db, warm, "SELECT balance FROM accounts WHERE id = 2");
        await database.Transactions.CommitAsync(warm);

        return (db, database, executor);
    }

    private async Task<long> CommittedAsync(DatabaseDescriptor database, CommandExecutor executor, string db, int id, string column = "balance")
    {
        KvTransaction check = await BeginAsync(database);
        long value = (await QueryAsync(executor, db, check, $"SELECT {column} FROM accounts WHERE id = {id}")).Single().Row[column].LongValue;
        await database.Transactions.CommitAsync(check);
        return value;
    }

    /// <summary>
    /// Holds row 1 in a transaction that makes every writer of the row wait: a reader at Serializable,
    /// where a younger write gives way to an older reader, and a writer at Read Committed.
    /// </summary>
    private async Task<KvTransaction> HoldRowOneAsync(DatabaseDescriptor database, CommandExecutor executor, string db)
    {
        KvTransaction holder = await BeginAsync(database);

        if (isolation == CamusIsolationLevel.Serializable)
            await QueryAsync(executor, db, holder, "SELECT balance FROM accounts WHERE id = 1");
        else
            await ExecAsync(executor, db, holder, "UPDATE accounts SET balance = balance WHERE id = 1");

        // The read may be answered off the key's actor, with its pin sent after it.
        await Task.Delay(100);
        return holder;
    }

    [Test]
    public async Task TwoWritersThatWaitForOneTransaction_BothCommit()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction holder = await HoldRowOneAsync(database, executor, db);
        KvTransaction first = await BeginAsync(database);
        KvTransaction second = await BeginAsync(database);

        try
        {
            async Task AddOneAsync(KvTransaction tx)
            {
                await ExecAsync(executor, db, tx, "UPDATE accounts SET balance = balance + 1 WHERE id = 1");
                await database.Transactions.CommitAsync(tx);
            }

            Task firstDone = AddOneAsync(first);
            Task secondDone = AddOneAsync(second);

            await Task.Delay(150);
            Assert.IsFalse(firstDone.IsCompleted || secondDone.IsCompleted, "both writers must wait while the holder is running");

            await database.Transactions.CommitAsync(holder);
            await Task.WhenAll(firstDone, secondDone);

            Assert.AreEqual(102, await CommittedAsync(database, executor, db, 1), "no increment may be lost");
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(holder);
            await database.Transactions.RollbackIfNotCompletedAsync(first);
            await database.Transactions.RollbackIfNotCompletedAsync(second);
        }
    }

    /// <summary>
    /// While an UPDATE computes its row, another transaction changes the row and a third one, younger than
    /// the UPDATE, reads it. The UPDATE must read again. At Serializable it then gives way to that reader,
    /// which commits: an UPDATE that kept its age would write over the read and make the reader fail.
    /// </summary>
    [Test]
    public async Task ARepeatedUpdate_GivesWayToAReaderThatCameWhileItWaited()
    {
        if (isolation != CamusIsolationLevel.Serializable)
            Assert.Ignore("a write gives way to a reader only at Serializable");

        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();
        TableDescriptor table = await executor.OpenTable(new OpenTableTicket(db, "accounts"));

        KvTransaction ids = await BeginAsync(database);
        ObjectIdValue rowId = default;
        await foreach ((ObjectIdValue id, ReadOnlyMemory<byte> _) in table.Store.ScanRows(ids))
        {
            rowId = id;
            break;
        }
        await database.Transactions.CommitAsync(ids);

        KvTransaction writer = await BeginAsync(database);
        HLCTimestamp firstAge = writer.TransactionId;
        KvTransaction? reader = null;
        int attempts = 0;

        try
        {
            Task<bool> update = table.Store.TryUpdateComparedRowAsync(writer, rowId, async row =>
            {
                if (++attempts == 1)
                {
                    KvTransaction other = await BeginAsync(database);
                    await ExecAsync(executor, db, other, "UPDATE accounts SET balance = balance + 7 WHERE TRUE");
                    await database.Transactions.CommitAsync(other);

                    reader = await BeginAsync(database);
                    await QueryAsync(executor, db, reader, "SELECT balance FROM accounts WHERE id = 1");
                    await QueryAsync(executor, db, reader, "SELECT balance FROM accounts WHERE id = 2");
                    await Task.Delay(100);
                }

                return new KvTableStore.RowUpdate { RowId = rowId, NewRowData = BranchKvCodec.EncodeValue(row.ToArray()) };
            });

            await Task.Delay(400);
            Assert.IsFalse(update.IsCompleted, $"the update must wait for the reader: {attempts} attempt(s), {update.Status}, {update.Exception?.InnerException?.Message}");
            Assert.AreEqual(2, attempts);
            Assert.IsTrue(writer.TransactionId > reader!.TransactionId && reader.TransactionId > firstAge, "the update must be younger than the reader");

            await ExecAsync(executor, db, reader!, "INSERT INTO accounts (id, balance, grade) VALUES (3, 1, 0)");
            await database.Transactions.CommitAsync(reader!);

            Assert.IsTrue(await update);
            await database.Transactions.CommitAsync(writer);
            Assert.AreEqual(107, await CommittedAsync(database, executor, db, 1));
        }
        finally
        {
            if (reader is not null)
                await database.Transactions.RollbackIfNotCompletedAsync(reader);
            await database.Transactions.RollbackIfNotCompletedAsync(writer);
        }
    }

    /// <summary>A transaction that holds a write keeps its age, because other transactions order themselves by it.</summary>
    [Test]
    public async Task ATransactionThatHoldsAWriteOrRegisteredARead_KeepsItsAge()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction wrote = await BeginAsync(database);
        await ExecAsync(executor, db, wrote, "UPDATE accounts SET balance = balance + 1 WHERE id = 1");
        HLCTimestamp age = wrote.TransactionId;
        Assert.IsFalse(await wrote.TryRenewAgeAsync(default));
        Assert.AreEqual(age, wrote.TransactionId);
        await database.Transactions.CommitAsync(wrote);

        KvTransaction read = await BeginAsync(database);
        await QueryAsync(executor, db, read, "SELECT balance FROM accounts WHERE id = 1");
        Assert.IsFalse(await read.TryRenewAgeAsync(default));
        await database.Transactions.CommitAsync(read);

        KvTransaction empty = await BeginAsync(database);
        age = empty.TransactionId;
        Assert.IsTrue(await empty.TryRenewAgeAsync(default));
        Assert.IsTrue(empty.TransactionId > age);
        await ExecAsync(executor, db, empty, "UPDATE accounts SET balance = balance + 1 WHERE id = 1");
        await database.Transactions.CommitAsync(empty);
        Assert.AreEqual(102, await CommittedAsync(database, executor, db, 1));
    }

    /// <summary>
    /// The entries of a schema change carry the id of their transaction, so a transaction that changed the
    /// schema keeps its session, although it can hold no lock and no write in it.
    /// </summary>
    [Test]
    public async Task ATransactionThatChangedTheSchema_KeepsItsAge()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction tx = await BeginAsync(database);
        tx.MarkSessionOwned();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "CREATE TABLE notes (id INT64 PRIMARY KEY, body STRING)", null));
        Assert.IsNotNull(tx.SchemaChanges, "the schema change must belong to the transaction");

        HLCTimestamp age = tx.TransactionId;
        TestContext.Out.WriteLine($"holds nothing: {tx.HoldsNoLocksOrWrites}, registered reads: {tx.HasRegisteredReads}");
        Assert.IsFalse(await tx.TryRenewAgeAsync(default));
        Assert.AreEqual(age, tx.TransactionId);

        await ExecAsync(executor, db, tx, "UPDATE accounts SET balance = balance + 1 WHERE id = 1");
        await ExecAsync(executor, db, tx, "INSERT INTO notes (id, body) VALUES (1, 'a')");
        await database.Transactions.CommitAsync(tx);
        Assert.AreEqual(101, await CommittedAsync(database, executor, db, 1));
    }

    /// <summary>
    /// The new value goes into an indexed column, so each writer removes the entry of the row it read. An
    /// entry computed from the row before the wait would leave the entry of the other commit behind.
    /// </summary>
    [Test]
    public async Task WritersOfAnIndexedColumn_LeaveOneIndexEntry()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction holder = await HoldRowOneAsync(database, executor, db);

        // Two writers can each stage a part of their batch, the row or the index entry. The younger one then
        // gives way with a retryable conflict, and its client starts again.
        async Task AddOneAsync()
        {
            for (int attempt = 1; ; attempt++)
            {
                KvTransaction tx = await BeginAsync(database);
                try
                {
                    await ExecAsync(executor, db, tx, "UPDATE accounts SET grade = grade + 1 WHERE id = 1");
                    await database.Transactions.CommitAsync(tx);
                    return;
                }
                catch (CamusDBException e) when (e.Code == CamusDBErrorCodes.TransactionConflict && attempt < 10)
                {
                    await database.Transactions.RollbackIfNotCompletedAsync(tx);
                }
            }
        }

        Task all = Task.WhenAll(AddOneAsync(), AddOneAsync(), AddOneAsync());
        await Task.Delay(100);
        await database.Transactions.CommitAsync(holder);
        await all;

        Assert.AreEqual(3, await CommittedAsync(database, executor, db, 1, "grade"));

        KvTransaction check = await BeginAsync(database);
        List<QueryResultRow> entries = await QueryAsync(executor, db, check,
            "SELECT id, grade FROM accounts@{FORCE_INDEX=accounts_grade} WHERE grade >= 0 ORDER BY grade");
        await database.Transactions.CommitAsync(check);

        CollectionAssert.AreEqual(new long[] { 2, 1 }, entries.Select(e => e.Row["id"].LongValue).ToArray());
        CollectionAssert.AreEqual(new long[] { 0, 3 }, entries.Select(e => e.Row["grade"].LongValue).ToArray());
    }

    /// <summary>
    /// The predicate holds before the wait and fails after it. The statement must change nothing, and its
    /// transaction decided on the row, so it must be refused when the row changes before its commit.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task ARowThatNoLongerMatchesAfterTheWait_IsNotWritten_AndTheDecisionIsProvedAtCommit(bool rowChangesAgain)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction holder = await HoldRowOneAsync(database, executor, db);
        KvTransaction first = await BeginAsync(database);
        KvTransaction second = await BeginAsync(database);

        try
        {
            const string withdraw = "UPDATE accounts SET balance = balance - 60 WHERE id = 1 AND balance >= 60";

            async Task<(int Modified, KvTransaction Tx)> WithdrawAsync(KvTransaction tx)
            {
                int modified = (await ExecAsync(executor, db, tx, withdraw)).ModifiedRows;
                if (modified > 0)
                    await database.Transactions.CommitAsync(tx);
                return (modified, tx);
            }

            Task<(int Modified, KvTransaction Tx)>[] writers = [WithdrawAsync(first), WithdrawAsync(second)];
            await Task.Delay(100);
            await database.Transactions.CommitAsync(holder);

            (int Modified, KvTransaction Tx)[] done = await Task.WhenAll(writers);
            Assert.AreEqual(1, done.Sum(d => d.Modified), "only one withdrawal has the balance for it");
            Assert.AreEqual(40, await CommittedAsync(database, executor, db, 1));

            KvTransaction refused = done.Single(d => d.Modified == 0).Tx;

            if (rowChangesAgain)
            {
                KvTransaction deposit = await BeginAsync(database);
                await ExecAsync(executor, db, refused, "UPDATE accounts SET balance = 0 WHERE id = 2");
                Task depositDone = Task.Run(async () =>
                {
                    try
                    {
                        await ExecAsync(executor, db, deposit, "UPDATE accounts SET balance = 500 WHERE id = 1");
                        await database.Transactions.CommitAsync(deposit);
                    }
                    catch (CamusDBException e) when (SerializableRetryHelper.IsRetryable(e))
                    {
                        await database.Transactions.RollbackIfNotCompletedAsync(deposit);
                    }
                });

                await Task.WhenAny(depositDone, Task.Delay(150));

                bool refusedCommitted = true;
                try
                {
                    await database.Transactions.CommitAsync(refused);
                }
                catch (CamusDBException e) when (SerializableRetryHelper.IsRetryable(e))
                {
                    refusedCommitted = false;
                    await database.Transactions.RollbackIfNotCompletedAsync(refused);
                }

                bool depositCommittedFirst = depositDone.IsCompleted && deposit.Status == KvTransactionStatus.Committed;
                await depositDone;

                Assert.IsFalse(depositCommittedFirst && refusedCommitted,
                    "the transaction decided on a balance that another transaction replaced before its commit");
            }
            else
            {
                await ExecAsync(executor, db, refused, "UPDATE accounts SET balance = 0 WHERE id = 2");
                await database.Transactions.CommitAsync(refused);
                Assert.AreEqual(0, await CommittedAsync(database, executor, db, 2));
            }
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(holder);
            await database.Transactions.RollbackIfNotCompletedAsync(first);
            await database.Transactions.RollbackIfNotCompletedAsync(second);
        }
    }

    /// <summary>
    /// The statement read the row's primary-key entry while the delete was in progress, so its transaction
    /// can end with a retryable refusal or with no row changed. In both cases the row must stay deleted.
    /// </summary>
    [Test]
    public async Task ARowDeletedDuringTheWait_DoesNotComeBack()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction holder = await BeginAsync(database);
        await ExecAsync(executor, db, holder, "DELETE FROM accounts WHERE id = 1");
        KvTransaction writer = await BeginAsync(database);

        try
        {
            Task<ExecuteNonSQLResult> update = ExecAsync(executor, db, writer, "UPDATE accounts SET balance = balance + 1 WHERE id = 1");
            await Task.Delay(50);
            await database.Transactions.CommitAsync(holder);

            try
            {
                Assert.AreEqual(0, (await update).ModifiedRows);
                await database.Transactions.CommitAsync(writer);
            }
            catch (CamusDBException e) when (SerializableRetryHelper.IsRetryable(e))
            {
                await database.Transactions.RollbackIfNotCompletedAsync(writer);
            }

            KvTransaction check = await BeginAsync(database);
            List<QueryResultRow> left = await QueryAsync(executor, db, check, "SELECT id FROM accounts");
            await database.Transactions.CommitAsync(check);
            CollectionAssert.AreEqual(new long[] { 2 }, left.Select(r => r.Row["id"].LongValue).ToArray());
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(holder);
            await database.Transactions.RollbackIfNotCompletedAsync(writer);
        }
    }

    /// <summary>
    /// A transaction that read the row in an earlier statement holds a value that the client may have used.
    /// It must be refused when the row changed, not served the new row.
    /// </summary>
    [Test]
    public async Task ATransactionThatReadTheRowBefore_IsRefusedWhenTheRowChanged()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        // The winner is the older one, so its write does not give way to the reader.
        KvTransaction winner = await BeginAsync(database);
        KvTransaction reader = await BeginAsync(database);

        try
        {
            await QueryAsync(executor, db, winner, "SELECT balance FROM accounts WHERE id = 1");
            await QueryAsync(executor, db, reader, "SELECT balance FROM accounts WHERE id = 1");
            await Task.Delay(100);

            await ExecAsync(executor, db, winner, "UPDATE accounts SET balance = 500 WHERE id = 1");
            await database.Transactions.CommitAsync(winner);

            CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () =>
            {
                await ExecAsync(executor, db, reader, "UPDATE accounts SET balance = balance + 1 WHERE id = 1");
                await database.Transactions.CommitAsync(reader);
            })!;

            Assert.IsTrue(SerializableRetryHelper.IsRetryable(refused), refused.Message);
            Assert.AreEqual(500, await CommittedAsync(database, executor, db, 1));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
            await database.Transactions.RollbackIfNotCompletedAsync(winner);
        }
    }

    /// <summary>A second update of the row in one transaction reads the first one's staged row.</summary>
    [Test]
    public async Task ASecondUpdateInTheTransaction_ReadsItsOwnWrite()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction tx = await BeginAsync(database);
        await ExecAsync(executor, db, tx, "UPDATE accounts SET balance = balance + 1 WHERE id = 1");
        await ExecAsync(executor, db, tx, "UPDATE accounts SET balance = balance * 2 WHERE id = 1");
        await database.Transactions.CommitAsync(tx);

        Assert.AreEqual(202, await CommittedAsync(database, executor, db, 1));
    }

    /// <summary>
    /// Another transaction commits two rows together after this one read the first of them. An UPDATE of the
    /// second row must not hand out its new value beside the old value of the first: at Serializable the
    /// statement itself is refused, and at Read Committed at the latest the commit is.
    /// </summary>
    [Test]
    public async Task AnUpdateAfterARead_DoesNotReturnARowCommittedTogetherWithAChangeOfTheReadRow()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        // The transfer is the older one, so its write does not give way to the reader.
        KvTransaction transfer = await BeginAsync(database);
        KvTransaction tx = await BeginAsync(database);

        try
        {
            await ExecAsync(executor, db, transfer, "UPDATE accounts SET balance = balance - 40 WHERE id = 1");
            Assert.AreEqual(100, (await QueryAsync(executor, db, tx, "SELECT balance FROM accounts WHERE id = 2")).Single().Row["balance"].LongValue);
            Assert.IsTrue(tx.HasRegisteredReads);
            await ExecAsync(executor, db, transfer, "UPDATE accounts SET balance = balance + 40 WHERE id = 2");
            await database.Transactions.CommitAsync(transfer);

            List<QueryResultRow>? returned = null;
            CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () =>
            {
                returned = await QueryAsync(executor, db, tx, "UPDATE accounts SET balance = balance + 0 WHERE id = 1 RETURNING balance");
                await database.Transactions.CommitAsync(tx);
            })!;

            Assert.IsTrue(SerializableRetryHelper.IsRetryable(refused), refused.Message);
            if (isolation == CamusIsolationLevel.Serializable)
                Assert.IsNull(returned, "the statement returned a row that was never committed together with the row read before");
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
            await database.Transactions.RollbackIfNotCompletedAsync(transfer);
        }
    }

    /// <summary>
    /// A transaction that so far only updated rows by key, and read them back, registered no read of a row
    /// it does not hold. Its next UPDATE may therefore still read its row again after a wait.
    /// </summary>
    [Test]
    public async Task UpdatesAndReadsOfTheUpdatedRow_RegisterNoReadOfAnotherRow()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction tx = await BeginAsync(database);
        await ExecAsync(executor, db, tx, "UPDATE accounts SET balance = balance + 1 WHERE id = 1");
        await QueryAsync(executor, db, tx, "SELECT balance FROM accounts WHERE id = 1");
        await ExecAsync(executor, db, tx, "UPDATE accounts SET balance = balance + 1 WHERE id = 2");
        Assert.IsFalse(tx.HasRegisteredReads);
        await database.Transactions.CommitAsync(tx);

        Assert.AreEqual(101, await CommittedAsync(database, executor, db, 1));
        Assert.AreEqual(101, await CommittedAsync(database, executor, db, 2));
    }

    [Test]
    public async Task Returning_ReportsTheValueComputedAfterTheWait()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction holder = await HoldRowOneAsync(database, executor, db);

        async Task<long> AddOneAsync()
        {
            KvTransaction tx = await BeginAsync(database);
            long balance = (await QueryAsync(executor, db, tx, "UPDATE accounts SET balance = balance + 1 WHERE id = 1 RETURNING balance"))
                .Single().Row["balance"].LongValue;
            await database.Transactions.CommitAsync(tx);
            return balance;
        }

        Task<long[]> all = Task.WhenAll(AddOneAsync(), AddOneAsync());
        await Task.Delay(100);
        await database.Transactions.CommitAsync(holder);

        CollectionAssert.AreEquivalent(new long[] { 101, 102 }, await all);
    }

    /// <summary>
    /// Many transactions, each with one update of the same row and no retry in the client. Every one must
    /// commit, and the sum must show every one of them.
    /// </summary>
    [Test]
    public async Task SixteenWritersOfOneRow_AllCommitWithoutAClientRetry()
    {
        const int writers = 16, rounds = 5;

        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        await Task.WhenAll(Enumerable.Range(0, writers).Select(_ => Task.Run(async () =>
        {
            for (int round = 0; round < rounds; round++)
            {
                KvTransaction tx = await BeginAsync(database);
                await ExecAsync(executor, db, tx, "UPDATE accounts SET balance = balance + 1 WHERE id = 1");
                await database.Transactions.CommitAsync(tx);
            }
        })));

        Assert.AreEqual(100 + writers * rounds, await CommittedAsync(database, executor, db, 1));
    }
}
