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

using Kahuna.Shared.KeyValue;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Tests.CommandsExecutor;

namespace CamusDB.Tests.Transactions;

/// <summary>
/// The <c>TransactionConflict</c> message of a range lock that another transaction holds. An index
/// bound is an encoded key, and <see cref="KeyEncoder"/> puts control characters into it, so the
/// message must escape the bounds and name the table and the index by their SQL names. The message
/// also says whether the requester waited out <c>lock_wait_deadline_ms</c> or gave way at once under
/// wait-die.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestRangeLockConflictMessage : SharedNodeBaseTest
{
    private const string IndexId = "6b0d7dd7f3a6b0f3dfb29a96";

    private static KvConflictMessageBuilder MessagesFor(KvKeyBuilder keys)
        => new(keys, new CamusDBOptions { LockWaitDeadlineMs = 750 });

    private static KvKeyBuilder UsersKeys()
    {
        KvKeyBuilder keys = new("1", "shop", "2", "users");
        keys.RegisterIndexName(IndexId, "users_email");
        return keys;
    }

    private static void AssertNoControlCharacters(string message)
    {
        foreach (char c in message)
            Assert.GreaterOrEqual((int)c, 0x20, $"the message has the control character 0x{(int)c:x2}: {message}");
    }

    [Test]
    public void HeldRangeLockMessage_EscapesAnEncodedIndexKey_AndNamesTheTableAndIndex()
    {
        KvKeyBuilder keys = UsersKeys();
        string key = keys.BuildUniqueIndexKey(IndexId, new CompositeColumnValue(new ColumnValue(ColumnType.String, "z@x.io")));
        Assert.IsTrue(key.Any(char.IsControl), $"the encoded key must carry control characters for this test to mean anything: {key}");

        string message = MessagesFor(keys).HeldRangeLockMessage(
            null, RangeLockMode.Shared, keys.BuildIndexBucketPrefix(IndexId), key, true, key, true, waited: false);

        AssertNoControlCharacters(message);
        StringAssert.Contains("of index users_email is locked by another transaction (conflict during Shared acquire)", message);
        StringAssert.Contains("for table 'users' in database 'shop' (1:2)", message);
        StringAssert.Contains("(wait-die)", message);
        StringAssert.DoesNotContain(IndexId, message, "the bucket prefix must not be spelled out in place of the index name");
    }

    [Test]
    public void HeldRangeLockMessage_AfterAWait_NamesTheDeadline()
    {
        KvKeyBuilder keys = UsersKeys();
        string start = keys.BuildIndexScanBound(IndexId, new CompositeColumnValue(new ColumnValue(ColumnType.String, "b")), withSentinel: false);
        string end = keys.BuildIndexScanBound(IndexId, new CompositeColumnValue(new ColumnValue(ColumnType.String, "d")), withSentinel: false);

        string message = MessagesFor(keys).HeldRangeLockMessage(
            null, RangeLockMode.Shared, keys.BuildIndexBucketPrefix(IndexId), start, true, end, false, waited: true);

        AssertNoControlCharacters(message);
        StringAssert.Contains("still after waiting 750 ms (lock_wait_deadline_ms)", message);
        StringAssert.DoesNotContain("wait-die", message);
    }

    [Test]
    public void DescribeBounds_MarksInclusiveAndOpenBounds_AndDropsTheBucketPrefix()
    {
        const string bucket = "1:2|r";

        Assert.AreEqual("['00000000000000000000000a', '00000000000000000000000f')",
            KvConflictMessageBuilder.DescribeBounds(bucket, bucket + "/00000000000000000000000a", true, bucket + "/00000000000000000000000f", false));
        Assert.AreEqual("(-∞, +∞)", KvConflictMessageBuilder.DescribeBounds(bucket, null, true, null, true));
        Assert.AreEqual("('a', +∞)", KvConflictMessageBuilder.DescribeBounds(bucket, bucket + "/a", false, null, true));

        // A bound outside the bucket keeps its whole text.
        Assert.AreEqual("['1:3|r/a', +∞)", KvConflictMessageBuilder.DescribeBounds(bucket, "1:3|r/a", true, null, true));
    }

    private static Task<ExecuteNonSQLResult> ExecAsync(CommandExecutor executor, string db, KvTransaction tx, string sql)
        => executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));

    private static async Task<List<QueryResultRow>> QueryAsync(CommandExecutor executor, string db, KvTransaction tx, string sql)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));
        return await cursor.ToListAsync();
    }

    private static Task<KvTransaction> BeginAsync(DatabaseDescriptor database)
        => database.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite, locking: KeyValueTransactionLocking.Pessimistic);

    /// <summary>Creates <c>users</c> with a unique index on <c>email</c>, and <c>acct</c>, each with ids 1..2.</summary>
    private async Task<(string db, DatabaseDescriptor database, CommandExecutor executor)> SetupAsync()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db, "CREATE TABLE users (id INT64 PRIMARY KEY, email STRING)", null));
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db, "CREATE UNIQUE INDEX users_email ON users (email)", null));
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db, "CREATE TABLE acct (id INT64 PRIMARY KEY, bal INT64)", null));

        KvTransaction seed = await BeginAsync(database);
        await ExecAsync(executor, db, seed, "INSERT INTO users (id, email) VALUES (1, 'a@x.io'), (2, 'c@x.io')");
        await ExecAsync(executor, db, seed, "INSERT INTO acct (id, bal) VALUES (1, 10), (2, 20)");
        await database.Transactions.CommitAsync(seed);

        return (db, database, executor);
    }

    private static CamusDBException ExpectConflict(Func<Task> action)
    {
        CamusDBException error = Assert.ThrowsAsync<CamusDBException>(async () => await action())!;
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, error.Code, error.Message);
        return error;
    }

    [Test]
    public async Task YoungerReaderOfAnIndexKeyAnotherTransactionWrote_GetsAReadableMessage()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction writer = await BeginAsync(database);
        KvTransaction reader = await BeginAsync(database);
        try
        {
            // The writer runs first, so it is the older transaction. It holds the new index entry.
            await ExecAsync(executor, db, writer, "UPDATE users SET email = 'z@x.io' WHERE id = 1");

            // The reader holds a read lock, so wait-die makes it give way at once.
            await QueryAsync(executor, db, reader, "SELECT bal FROM acct WHERE id = 2");
            Assert.Less(writer.TransactionId.CompareTo(reader.TransactionId), 0, "the writer must be the older transaction");

            CamusDBException error = ExpectConflict(
                () => QueryAsync(executor, db, reader, "SELECT id FROM users WHERE email = 'z@x.io'"));

            AssertNoControlCharacters(error.Message);
            StringAssert.Contains("of index users_email is locked by another transaction", error.Message);
            StringAssert.Contains("for table 'users'", error.Message);
            StringAssert.Contains("(wait-die)", error.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
            await database.Transactions.RollbackIfNotCompletedAsync(writer);
        }
    }

    [Test]
    public async Task OlderReaderThatWaitsOutTheDeadline_SaysItWaited()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction reader = await BeginAsync(database);
        KvTransaction writer = await BeginAsync(database);
        try
        {
            // The reader runs first, so it is the older transaction and may wait for the writer. The
            // writer moves row 1 into the range the reader then scans, and never ends.
            await QueryAsync(executor, db, reader, "SELECT bal FROM acct WHERE id = 2");
            await ExecAsync(executor, db, writer, "UPDATE users SET email = 'bb@x.io' WHERE id = 1");
            Assert.Less(reader.TransactionId.CompareTo(writer.TransactionId), 0, "the reader must be the older transaction");

            CamusDBException error = ExpectConflict(
                () => QueryAsync(executor, db, reader, "SELECT id FROM users WHERE email >= 'b' AND email < 'd'"));

            // The planner can read the range through users_email or scan the rows; either lock names table users.
            AssertNoControlCharacters(error.Message);
            StringAssert.Contains("is locked by another transaction", error.Message);
            StringAssert.Contains("for table 'users'", error.Message);
            StringAssert.Contains("ms (lock_wait_deadline_ms)", error.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
            await database.Transactions.RollbackIfNotCompletedAsync(writer);
        }
    }
}
