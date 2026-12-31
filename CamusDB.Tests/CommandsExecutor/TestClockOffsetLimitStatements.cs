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

using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The statements of a database whose schema, or whose fork, is valid from a time past the clock offset limit of
/// this node: a node with a fast wall clock made the change. The clock of this node must not follow it, and no
/// statement may read rows that are older than the schema.
/// </summary>
[TestFixture(true)]
[TestFixture(false)]
[NonParallelizable]
internal sealed class TestClockOffsetLimitStatements(bool transactionalDdl) : BaseTest
{
    private const long FarAheadMs = 60_000;

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { TransactionalDdlEnabled = transactionalDdl };

    private long Lead() => TestNode!.Raft.HybridLogicalClock.LeadMs;

    private static HLCTimestamp FarAhead() => new(2, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + FarAheadMs, 7);

    /// <summary>Puts the clock of the node where it is when real time reached <paramref name="timestamp"/>.</summary>
    private void Reach(HLCTimestamp timestamp) =>
        TestNode!.Raft.HybridLogicalClock.ReceiveEvent(TestNode.Raft.GetLocalNodeId(), timestamp);

    private static bool IsQuery(string sql) =>
        sql.StartsWith("SELECT", StringComparison.Ordinal) || sql.StartsWith("EXPLAIN", StringComparison.Ordinal) || sql.StartsWith("ANALYZE", StringComparison.Ordinal);

    private static async Task<int> RunAsync(CommandExecutor executor, KvTransaction tx, string dbname, string sql)
    {
        ExecuteSQLTicket ticket = new(tx, dbname, sql, null);

        if (sql.StartsWith("CREATE", StringComparison.Ordinal))
        {
            await executor.ExecuteDDLSQL(ticket);
            return 0;
        }

        if (!IsQuery(sql))
            return (await executor.ExecuteNonSQLQuery(ticket)).ModifiedRows;

        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);

        int rows = 0;
        await foreach (QueryResultRow _ in cursor)
            rows++;

        return rows;
    }

    /// <summary>Runs one statement in a Read Committed transaction of its own, as an autocommit write does.</summary>
    private static async Task<int> RunAsync(CommandExecutor executor, DatabaseDescriptor database, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        try
        {
            int rows = await RunAsync(executor, tx, database.Name, sql);
            await database.Transactions.CommitAsync(tx);
            return rows;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task CreateSourceAsync(CommandExecutor executor, DatabaseDescriptor database)
    {
        await RunAsync(executor, database, "CREATE TABLE src (id INT64 PRIMARY KEY, v INT64)");
        await RunAsync(executor, database, "CREATE TABLE dst (id INT64 PRIMARY KEY, v INT64)");
        await RunAsync(executor, database, "INSERT INTO src (id, v) VALUES (1, 10), (2, 20)");
        await RunAsync(executor, database, "CREATE MATERIALIZED VIEW mv AS SELECT id, v FROM src");
        await RunAsync(executor, database, "INSERT INTO src (id, v) VALUES (3, 30)");
    }

    private static void AssertRetryable(AsyncTestDelegate statement)
    {
        CamusDBException refusal = Assert.ThrowsAsync<CamusDBException>(statement)!;
        Assert.That(refusal.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry), refusal.Message);
        Assert.That(refusal.Message, Does.Contain("clock"), "the message names the cause");
    }

    /// <summary>
    /// Each statement that reads in a snapshot is refused before it reads, and it runs when the clock reached the
    /// schema. An INSERT of values reads no snapshot, so it is not refused.
    /// </summary>
    [TestCase("SELECT id FROM src", 3)]
    [TestCase("SELECT id FROM src {cache=c}", 3)]
    [TestCase("SELECT id FROM src WHERE v = (SELECT MAX(v) FROM src)", 1)]
    [TestCase("EXPLAIN SELECT id FROM src", null)]
    [TestCase("UPDATE src SET v = 0 WHERE v > 0", 3)]
    [TestCase("DELETE FROM src WHERE v > 0", 3)]
    [TestCase("INSERT INTO dst (id, v) SELECT id, v FROM src", 3)]
    [TestCase("ANALYZE src", null)]
    [TestCase("REFRESH MATERIALIZED VIEW mv", 3)]
    public async Task AfterASchemaChangePastTheLimit_AStatementThatReads_IsRefusedUntilTheClockIsThere(string sql, int? rows)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateSourceAsync(executor, database);

        HLCTimestamp commit = FarAhead();
        database.RaiseSchemaSnapshotFloor(commit);
        Assert.That(database.SchemaSnapshotFloor, Is.EqualTo(commit));

        AssertRetryable(() => RunAsync(executor, database, sql));
        AssertRetryable(() => RunAsync(executor, database, sql));
        Assert.That(await RunAsync(executor, database, "INSERT INTO dst (id, v) VALUES (100, 100)"), Is.EqualTo(1));
        Assert.That(Lead(), Is.LessThan(1_000), "the clock must not follow the schema change");

        Reach(commit);

        int seen = await RunAsync(executor, database, sql);
        if (rows is { } expected)
            Assert.That(seen, Is.EqualTo(expected));

        if (sql.StartsWith("REFRESH", StringComparison.Ordinal))
            Assert.That(await RunAsync(executor, database, "SELECT id FROM mv"), Is.EqualTo(3));
    }

    /// <summary>
    /// The transaction of an autocommit SELECT takes its snapshot when it begins. A schema change that this node
    /// publishes between the begin and the read refuses the read too, on the live path and on the path of the
    /// result cache.
    /// </summary>
    [TestCase("SELECT id FROM src")]
    [TestCase("SELECT id FROM src {cache=c}")]
    public async Task ASchemaChangePastTheLimit_AfterTheBeginOfAnAutocommitRead_RefusesTheRead(string sql)
    {
        if (!transactionalDdl)
            Assert.Ignore("A read moves its snapshot only when a transaction can commit schema changes with rows.");

        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateSourceAsync(executor, database);

        KvTransaction read = database.Transactions.BeginReadOnly();
        HLCTimestamp commit = FarAhead();
        database.RaiseSchemaSnapshotFloor(commit);

        AssertRetryable(() => RunAsync(executor, read, dbname, sql));
        AssertRetryable(() =>
        {
            database.Transactions.BeginReadOnly();
            return Task.CompletedTask;
        });
        Assert.That(Lead(), Is.LessThan(1_000));

        Reach(commit);
        Assert.That(await RunAsync(executor, database.Transactions.BeginReadOnly(), dbname, sql), Is.EqualTo(3));
    }

    /// <summary>
    /// The time from which the schema is valid is in memory only. A database that idle eviction closed and that a
    /// statement opened again would read rows older than its schema, so it stays open until the clock is there.
    /// </summary>
    [Test]
    public async Task IdleEviction_KeepsADatabase_WhoseSchemaIsPastTheClock()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        HLCTimestamp commit = FarAhead();
        database.RaiseSchemaSnapshotFloor(commit);

        Assert.That(executor.TryEvictDatabaseForTests(database.Id, 0), Is.EqualTo(DatabaseEvictionOutcome.InUse));

        Reach(commit);

        DatabaseEvictionOutcome outcome = DatabaseEvictionOutcome.InUse;
        for (int i = 0; i < 200 && outcome == DatabaseEvictionOutcome.InUse; i++)
        {
            outcome = executor.TryEvictDatabaseForTests(database.Id, 0);
            await Task.Delay(25);
        }

        Assert.That(outcome, Is.EqualTo(DatabaseEvictionOutcome.Evicted));
    }

    /// <summary>
    /// A branch whose fork is past the limit opens, so it can be listed and dropped. The clock does not move, and a
    /// read gets the retryable error and not the error of a snapshot before the fork, which no retry can fix.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task ABranchWithAForkPastTheLimit_Opens_AndItsReadsAreRefusedUntilTheClockIsThere(bool dropIt)
    {
        (_, DatabaseDescriptor root, CommandExecutor executor) = await CreateDatabase();
        await CreateSourceAsync(executor, root);

        HLCTimestamp fork = FarAhead();
        string name = "db_" + Guid.NewGuid().ToString("n");
        string id = await sharedRegistry!.AllocateIdAsync();
        await sharedRegistry.RegisterAsync(name, id, [new DatabaseBranchAncestor { DatabaseId = root.Id, ForkTimestamp = fork }]);

        DatabaseDescriptor branch = await executor.OpenDatabase(name);
        Assert.That(Lead(), Is.LessThan(1_000), "the open of a branch must not move the clock past the limit");

        AssertRetryable(() =>
        {
            branch.Transactions.BeginReadOnly();
            return Task.CompletedTask;
        });

        if (dropIt)
        {
            await executor.DropDatabase(new DropDatabaseTicket(name));
            Assert.That(
                Assert.ThrowsAsync<CamusDBException>(() => executor.OpenDatabase(name))!.Code,
                Is.EqualTo(CamusDBErrorCodes.DatabaseDoesntExist));
            Assert.That(Lead(), Is.LessThan(1_000));
            return;
        }

        Reach(fork);
        Assert.That(branch.Transactions.BeginReadOnly().ReadTimestamp > fork, Is.True);
    }

    /// <summary>
    /// A branch copies the schema of its source as it is now, and the rows as of its fork. A fork older than the
    /// schema is refused, and the refusal leaves nothing that stops a second try.
    /// </summary>
    [Test]
    public async Task ABranch_OfADatabaseWhoseSchemaIsPastTheClock_IsRefusedUntilTheClockIsThere()
    {
        (string dbname, DatabaseDescriptor source, CommandExecutor executor) = await CreateDatabase();
        await CreateSourceAsync(executor, source);

        HLCTimestamp commit = FarAhead();
        source.RaiseSchemaSnapshotFloor(commit);

        string name = "db_" + Guid.NewGuid().ToString("n");
        AssertRetryable(() => executor.CreateDatabase(new CreateDatabaseTicket(name, ifNotExists: false, branchFrom: dbname)));
        Assert.That(
            Assert.ThrowsAsync<CamusDBException>(() => executor.OpenDatabase(name))!.Code,
            Is.EqualTo(CamusDBErrorCodes.DatabaseDoesntExist));

        Reach(commit);

        DatabaseDescriptor branch = await executor.CreateDatabase(new CreateDatabaseTicket(name, ifNotExists: false, branchFrom: dbname));
        TrackDatabase(name, executor);
        Assert.That(await RunAsync(executor, branch, "SELECT id FROM src"), Is.EqualTo(3));
    }
}
