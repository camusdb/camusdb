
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
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>SELECT … FOR UPDATE NOWAIT</c> at Serializable, for a row that another transaction holds. At this
/// level the statement locks each index entry it looks up and each row it reads before the lock step
/// runs, so a held row is met at one of those locks. Each of them must fail the statement at once with
/// <see cref="CamusDBErrorCodes.LockNotAvailable"/>.
///
/// <para>The lock wait deadline is long here (<see cref="DeadlineMs"/>), so a statement that polls for
/// the holder is told apart from one that does not by its duration, also on a slow machine.</para>
/// </summary>
[TestFixture(false)]
[TestFixture(true)]
[NonParallelizable]
internal sealed class TestSelectForUpdateNoWait : BaseTest
{
    private const int DeadlineMs = 10_000;

    private const int Rows = 10;

    private readonly bool keyRange;

    public TestSelectForUpdateNoWait(bool keyRange) => this.keyRange = keyRange;

    protected override int NodeInitialPartitions => keyRange ? 2 : 1;

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults)
        => defaults with { KeyRangeShardingEnabled = keyRange, LockWaitDeadlineMs = DeadlineMs };

    // ── helpers ───────────────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Creates <c>accounts</c> with ids 1..10. Row n has code <c>cn</c> (unique index), team <c>even</c>
    /// or <c>odd</c> (index that is not unique), balance 100 and the document <c>{"n": n}</c> (GIN index).
    /// </summary>
    private async Task<(string db, DatabaseDescriptor database, CommandExecutor executor)> SetupAsync(CamusDBOptions? options = null)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) =
            options is null ? await CreateDatabase() : await CreateDatabase(options);

        foreach (string ddl in new[]
                 {
                     "CREATE TABLE accounts (id INT64 PRIMARY KEY, code STRING, team STRING, balance INT64, doc JSONB)",
                     "CREATE UNIQUE INDEX accounts_code ON accounts (code)",
                     "CREATE INDEX accounts_team ON accounts (team)",
                     "CREATE INDEX accounts_doc ON accounts USING GIN (doc)",
                 })
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db, ddl, null));

        string values = string.Join(", ", Enumerable.Range(1, Rows).Select(i => $"({i}, 'c{i}', '{(i % 2 == 0 ? "even" : "odd")}', 100, '{{\"n\": {i}}}')"));

        KvTransaction tx = await BeginAsync(database, CamusIsolationLevel.ReadCommitted);
        await RunAsync(executor, db, tx, "INSERT INTO accounts (id, code, team, balance, doc) VALUES " + values);
        await database.Transactions.CommitAsync(tx);

        return (db, database, executor);
    }

    private static Task<KvTransaction> BeginAsync(DatabaseDescriptor database, CamusIsolationLevel level = CamusIsolationLevel.Serializable)
        => database.Transactions.BeginAsync(level, CamusTransactionMode.ReadWrite);

    private static async Task<List<QueryResultRow>> QueryAsync(CommandExecutor executor, string db, KvTransaction tx, string sql)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));
        return await cursor.ToListAsync();
    }

    /// <summary>Runs a query or a write; the caller needs only its locks.</summary>
    private static async Task RunAsync(CommandExecutor executor, string db, KvTransaction tx, string sql)
    {
        if (sql.StartsWith("SELECT", StringComparison.Ordinal))
            await QueryAsync(executor, db, tx, sql);
        else
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));
    }

    /// <summary>
    /// Runs <paramref name="sql"/> in a new Serializable transaction and expects it to fail with
    /// <paramref name="code"/>. Returns the error and how long the statement took.
    /// </summary>
    private static async Task<(CamusDBException Error, TimeSpan Elapsed)> FailAsync(
        CommandExecutor executor, DatabaseDescriptor database, string db, string sql, string code)
    {
        KvTransaction tx = await BeginAsync(database);
        Stopwatch clock = Stopwatch.StartNew();
        try
        {
            await QueryAsync(executor, db, tx, sql);
        }
        catch (CamusDBException e)
        {
            clock.Stop();
            Assert.AreEqual(code, e.Code, $"{sql} after {clock.ElapsedMilliseconds} ms: {e.Message}");
            return (e, clock.Elapsed);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.Fail($"{sql} was expected to fail with {code}");
        throw new InvalidOperationException();
    }

    private static async Task AssertNotAvailableAtOnceAsync(CommandExecutor executor, DatabaseDescriptor database, string db, string sql)
    {
        (CamusDBException error, TimeSpan elapsed) = await FailAsync(executor, database, db, sql, CamusDBErrorCodes.LockNotAvailable);

        StringAssert.Contains("NOWAIT", error.Message);
        Assert.IsFalse(SerializableRetryHelper.IsRetryable(error));
        Assert.Less(elapsed.TotalMilliseconds, DeadlineMs / 2.0, "the statement waited for the holder");
    }

    // ── a held row ────────────────────────────────────────────────────────────────────────────────

    private const string ByKey = "SELECT id, balance FROM accounts WHERE id = 5 FOR UPDATE NOWAIT";
    private const string ByKeyOnly = "SELECT id FROM accounts WHERE id = 5 FOR UPDATE NOWAIT";
    private const string ByUniqueIndex = "SELECT * FROM accounts WHERE code = 'c5' FOR UPDATE NOWAIT";
    private const string ByIndex = "SELECT * FROM accounts@{FORCE_INDEX=accounts_team} WHERE team = 'odd' FOR UPDATE NOWAIT";
    private const string ByKeyList = "SELECT * FROM accounts WHERE id IN (4, 5) FOR UPDATE NOWAIT";
    private const string ByCodeRange = "SELECT * FROM accounts@{FORCE_INDEX=accounts_code} WHERE code >= 'c4' AND code <= 'c6' FOR UPDATE NOWAIT";

    private const string ByIndexList = "SELECT * FROM accounts@{FORCE_INDEX=accounts_team} WHERE team IN ('odd', 'none') FOR UPDATE NOWAIT";
    private const string ByWholeIndex = "SELECT * FROM accounts@{FORCE_INDEX=accounts_team} FOR UPDATE NOWAIT";
    private const string ByDocument = "SELECT * FROM accounts WHERE doc @> '{\"n\": 5}' FOR UPDATE NOWAIT";

    private const string HeldForUpdate = "SELECT * FROM accounts WHERE id = 5 FOR UPDATE";
    private const string HeldByUpdate = "UPDATE accounts SET balance = 1 WHERE id = 5";
    private const string HeldByDelete = "DELETE FROM accounts WHERE id = 5";
    private const string HeldByCodeChange = "UPDATE accounts SET code = 'moved' WHERE id = 5";

    [Test]
    public async Task AHeldRow_FailsTheStatementAtOnce(
        [Values(CamusIsolationLevel.ReadCommitted, CamusIsolationLevel.Serializable)] CamusIsolationLevel holderLevel,
        [Values(HeldForUpdate, HeldByUpdate)] string holderSql,
        [Values(ByKey, ByKeyOnly, ByUniqueIndex, ByIndex, ByKeyList, ByCodeRange, ByIndexList, ByWholeIndex, ByDocument)] string sql)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction holder = await BeginAsync(database, holderLevel);
        await RunAsync(executor, db, holder, holderSql);

        await AssertNotAvailableAtOnceAsync(executor, database, db, sql);

        // The refused statement took nothing from the holder, and the row is free once the holder ends.
        await database.Transactions.CommitAsync(holder);

        KvTransaction next = await BeginAsync(database);
        List<QueryResultRow> rows = await QueryAsync(executor, db, next, sql);
        Assert.That(rows.Select(r => r.Row["id"].LongValue), Has.Member(5L));
        await database.Transactions.CommitAsync(next);
    }

    /// <summary>
    /// A holder that deletes the row, or changes the key the statement looks it up by, holds the index
    /// entry too. The lookup meets it there, before it reads the row.
    /// </summary>
    [TestCase(HeldByDelete, ByKey)]
    [TestCase(HeldByDelete, ByKeyOnly)]
    [TestCase(HeldByDelete, ByUniqueIndex)]
    [TestCase(HeldByDelete, ByKeyList)]
    [TestCase(HeldByCodeChange, ByUniqueIndex)]
    public async Task AHeldIndexEntry_FailsTheLookupAtOnce(string holderSql, string sql)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction holder = await BeginAsync(database);
        await RunAsync(executor, db, holder, holderSql);

        await AssertNotAvailableAtOnceAsync(executor, database, db, sql);

        await database.Transactions.RollbackAsync(holder);

        KvTransaction next = await BeginAsync(database);
        List<QueryResultRow> rows = await QueryAsync(executor, db, next, sql);
        Assert.That(rows.Select(r => r.Row["id"].LongValue), Has.Member(5L));
        await database.Transactions.CommitAsync(next);
    }

    /// <summary>
    /// A lookup of a key that another transaction is inserting cannot tell yet whether the row exists.
    /// It does not wait for the answer, and after a rollback the key is absent.
    /// </summary>
    [TestCase("SELECT * FROM accounts WHERE id = 11 FOR UPDATE NOWAIT")]
    [TestCase("SELECT * FROM accounts WHERE code = 'c11' FOR UPDATE NOWAIT")]
    public async Task AKeyBeingInserted_FailsTheLookupAtOnce(string sql)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction holder = await BeginAsync(database);
        await RunAsync(executor, db, holder, "INSERT INTO accounts (id, code, team, balance) VALUES (11, 'c11', 'odd', 0)");

        await AssertNotAvailableAtOnceAsync(executor, database, db, sql);

        await database.Transactions.RollbackAsync(holder);

        KvTransaction next = await BeginAsync(database);
        Assert.IsEmpty(await QueryAsync(executor, db, next, sql));
        await database.Transactions.CommitAsync(next);
    }

    /// <summary>
    /// Another Serializable transaction that has only read the row holds a shared lock on it. The
    /// exclusive lock then needs a wait too, so NOWAIT gives the same error as for a writer.
    /// </summary>
    [TestCase(ByKey)]
    [TestCase(ByKeyOnly)]
    [TestCase(ByUniqueIndex)]
    [TestCase(ByIndex)]
    [TestCase(ByKeyList)]
    public async Task ARowAnotherTransactionHasRead_FailsTheStatementAtOnce(string sql)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction reader = await BeginAsync(database);
        Assert.AreEqual(1, (await QueryAsync(executor, db, reader, "SELECT * FROM accounts WHERE id = 5")).Count);

        await AssertNotAvailableAtOnceAsync(executor, database, db, sql);

        // The reader keeps its lock and can still commit.
        await database.Transactions.CommitAsync(reader);

        KvTransaction next = await BeginAsync(database);
        Assert.That((await QueryAsync(executor, db, next, sql)).Select(r => r.Row["id"].LongValue), Has.Member(5L));
        await database.Transactions.CommitAsync(next);
    }

    /// <summary>
    /// Two statements that both read the row before either locks it hold a shared lock each, so neither
    /// can make its own lock exclusive. Neither waits for the other.
    /// </summary>
    [Test]
    public async Task TwoStatementsThatReadTheRowTogether_CanBothFail()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        QueryExecutor queryExecutor = executor.QueryExecutorForTests;
        KvTransaction first = await BeginAsync(database);
        KvTransaction second = await BeginAsync(database);
        CamusDBException? secondError = null;

        // The first statement has read the row and not locked it yet when the second one runs.
        queryExecutor.TestBeforeRowLockHook = async () =>
        {
            queryExecutor.TestBeforeRowLockHook = null;
            try
            {
                await QueryAsync(executor, db, second, ByKey);
            }
            catch (CamusDBException e)
            {
                secondError = e;
            }
        };

        CamusDBException? firstError;
        try
        {
            firstError = Assert.CatchAsync<CamusDBException>(() => QueryAsync(executor, db, first, ByKey));
        }
        finally
        {
            queryExecutor.TestBeforeRowLockHook = null;
        }

        Assert.AreEqual(CamusDBErrorCodes.LockNotAvailable, secondError?.Code, secondError?.Message);
        Assert.AreEqual(CamusDBErrorCodes.LockNotAvailable, firstError!.Code, firstError.Message);

        await database.Transactions.RollbackIfNotCompletedAsync(first);
        await database.Transactions.RollbackIfNotCompletedAsync(second);
    }

    /// <summary>
    /// A statement that reads more rows than the escalation threshold takes one lock over all rows of the
    /// table in place of one lock for each row. NOWAIT does not wait for that lock either.
    /// </summary>
    [Test]
    public async Task AnEscalatedRowLock_FailsTheStatementAtOnce()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(Options with { LockEscalationThreshold = 2 });

        KvTransaction holder = await BeginAsync(database);
        await RunAsync(executor, db, holder, HeldByUpdate);

        await AssertNotAvailableAtOnceAsync(executor, database, db, ByIndex);

        await database.Transactions.RollbackAsync(holder);
    }

    /// <summary>
    /// A transaction that already holds locks and is older than the holder may wait under the wait-die
    /// rule. NOWAIT must not use that right.
    /// </summary>
    [Test]
    public async Task AnOlderTransactionWithLocks_DoesNotWaitEither()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction older = await BeginAsync(database);
        await QueryAsync(executor, db, older, "SELECT * FROM accounts WHERE id = 1 FOR UPDATE NOWAIT");

        KvTransaction holder = await BeginAsync(database);
        await RunAsync(executor, db, holder, HeldForUpdate);

        Stopwatch clock = Stopwatch.StartNew();
        CamusDBException? error = Assert.CatchAsync<CamusDBException>(() => QueryAsync(executor, db, older, ByKey));
        Assert.AreEqual(CamusDBErrorCodes.LockNotAvailable, error!.Code, error.Message);
        Assert.Less(clock.ElapsedMilliseconds, DeadlineMs / 2);

        await database.Transactions.RollbackIfNotCompletedAsync(older);
        await database.Transactions.CommitAsync(holder);
    }

    // ── what NOWAIT does not change ───────────────────────────────────────────────────────────────

    /// <summary>
    /// A holder that has committed is no holder, also while its writes still settle: the next NOWAIT
    /// gets the row and the committed value every time.
    /// </summary>
    [Test]
    public async Task ACommittedHolder_NeverFailsTheNextStatement()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        for (int i = 1; i <= 40; i++)
        {
            KvTransaction holder = await BeginAsync(database, i % 2 == 0 ? CamusIsolationLevel.Serializable : CamusIsolationLevel.ReadCommitted);
            await RunAsync(executor, db, holder, $"UPDATE accounts SET balance = {i}, code = 'v{i}' WHERE id = 5");
            await RunAsync(executor, db, holder, $"UPDATE accounts SET balance = {i} WHERE id = 6");
            await database.Transactions.CommitAsync(holder);

            KvTransaction next = await BeginAsync(database);
            string sql = i % 3 == 0 ? $"SELECT * FROM accounts WHERE code = 'v{i}' FOR UPDATE NOWAIT" : ByKey;
            List<QueryResultRow> rows = await QueryAsync(executor, db, next, sql);
            Assert.AreEqual(1, rows.Count, sql);
            Assert.AreEqual(i, rows[0].Row["balance"].LongValue);
            await database.Transactions.CommitAsync(next);
        }
    }

    /// <summary>
    /// Several transactions lock one row with NOWAIT, add to it and commit, each trying again when it is
    /// refused. No addition may be lost, and a refusal is always one of the codes a caller expects.
    /// </summary>
    [Test]
    public async Task CompetingTransactions_LoseNoUpdate()
    {
        const int workers = 6;
        const int additions = 10;

        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        async Task<int> WorkAsync(int worker)
        {
            Random jitter = new(worker);
            int refused = 0;

            for (int done = 0; done < additions;)
            {
                KvTransaction tx = await BeginAsync(database);
                try
                {
                    long balance = (await QueryAsync(executor, db, tx, ByKey)).Single().Row["balance"].LongValue;
                    await RunAsync(executor, db, tx, $"UPDATE accounts SET balance = {balance + 1} WHERE id = 5");
                    await database.Transactions.CommitAsync(tx);
                    done++;
                }
                catch (CamusDBException e) when (e.Code == CamusDBErrorCodes.LockNotAvailable || SerializableRetryHelper.IsRetryable(e))
                {
                    refused++;
                    await database.Transactions.RollbackIfNotCompletedAsync(tx);
                    await Task.Delay(jitter.Next(1, 20));
                }
            }

            return refused;
        }

        Task<int[]> all = Task.WhenAll(Enumerable.Range(1, workers).Select(worker => Task.Run(() => WorkAsync(worker))));
        int[] refusals = await all.WaitAsync(TimeSpan.FromSeconds(60));

        KvTransaction check = await BeginAsync(database);
        Assert.AreEqual(100 + workers * additions, (await QueryAsync(executor, db, check, ByKey)).Single().Row["balance"].LongValue);
        await database.Transactions.CommitAsync(check);

        TestContext.Out.WriteLine($"refused attempts: {refusals.Sum()}");
        Assert.Greater(refusals.Sum(), 0, "the transactions never met");
    }

    /// <summary>Without NOWAIT the statement waits for the holder and returns the value it committed.</summary>
    [TestCase("SELECT id, balance FROM accounts WHERE id = 5 FOR UPDATE")]
    [TestCase("SELECT id, balance FROM accounts WHERE code = 'c5' FOR UPDATE")]
    public async Task WithoutNoWait_TheStatementWaitsForTheHolder(string sql)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        // The waiter takes its first lock before the holder starts, so it is the older of the two.
        KvTransaction waiter = await BeginAsync(database);
        await QueryAsync(executor, db, waiter, "SELECT * FROM accounts WHERE id = 1");

        KvTransaction holder = await BeginAsync(database, CamusIsolationLevel.ReadCommitted);
        await RunAsync(executor, db, holder, "UPDATE accounts SET balance = 7 WHERE id = 5");

        Task<List<QueryResultRow>> waiting = QueryAsync(executor, db, waiter, sql);
        await Task.Delay(300);
        Assert.IsFalse(waiting.IsCompleted, "the statement did not wait for the holder");

        await database.Transactions.CommitAsync(holder);

        List<QueryResultRow> rows = await waiting;
        Assert.AreEqual(7, rows.Single().Row["balance"].LongValue);
        await database.Transactions.CommitAsync(waiter);
    }

    /// <summary>
    /// A row that the statement read and its WHERE clause dropped never reaches the lock step. The shared
    /// lock of the read must stay on it: a change to that row could change the result, so another
    /// transaction may not commit one before this transaction ends.
    /// </summary>
    [Test]
    public async Task ARowTheWhereClauseDropped_StaysProtected()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction tx = await BeginAsync(database);
        Assert.IsEmpty(await QueryAsync(executor, db, tx, "SELECT * FROM accounts WHERE id = 5 AND balance > 500 FOR UPDATE NOWAIT"));

        await AssertNotAvailableAtOnceAsync(executor, database, db, ByKey);

        // The lock on the dropped row is a shared one, so a statement that also only reads it can run.
        KvTransaction other = await BeginAsync(database);
        Assert.IsEmpty(await QueryAsync(executor, db, other, "SELECT * FROM accounts WHERE id = 5 AND balance > 500 FOR UPDATE NOWAIT"));
        await database.Transactions.CommitAsync(other);

        await database.Transactions.CommitAsync(tx);
    }

    /// <summary>
    /// The range lock of a scan does not follow NOWAIT. A table scan meets a held row there, and an index
    /// scan meets an entry that another transaction deletes: both keep the retryable conflict.
    /// </summary>
    [TestCase(HeldByUpdate, "SELECT * FROM accounts WHERE balance = 100 FOR UPDATE NOWAIT")]
    [TestCase(HeldByDelete, ByIndex)]
    public async Task AHeldScanRange_IsARetryableConflict(string holderSql, string sql)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(Options with { LockWaitDeadlineMs = 200 });

        KvTransaction holder = await BeginAsync(database);
        await RunAsync(executor, db, holder, holderSql);

        await FailAsync(executor, database, db, sql, CamusDBErrorCodes.TransactionConflict);

        await database.Transactions.RollbackAsync(holder);
    }

    /// <summary>
    /// NOWAIT is about the rows of the table in FROM. A subquery reads as any other SELECT does, so a
    /// held row that only the subquery reads keeps the retryable conflict.
    /// </summary>
    [Test]
    public async Task ASubquery_ReadsAsAnOrdinarySelect()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync(Options with { LockWaitDeadlineMs = 200 });

        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db, "CREATE TABLE picks (id INT64 PRIMARY KEY, account INT64)", null));
        KvTransaction setup = await BeginAsync(database, CamusIsolationLevel.ReadCommitted);
        await RunAsync(executor, db, setup, "INSERT INTO picks (id, account) VALUES (1, 5)");
        await database.Transactions.CommitAsync(setup);

        KvTransaction holder = await BeginAsync(database);
        await RunAsync(executor, db, holder, "UPDATE picks SET account = 6 WHERE id = 1");

        await FailAsync(executor, database, db,
            "SELECT * FROM accounts WHERE id = (SELECT account FROM picks WHERE id = 1) FOR UPDATE NOWAIT",
            CamusDBErrorCodes.TransactionConflict);

        await database.Transactions.RollbackAsync(holder);
    }
}
