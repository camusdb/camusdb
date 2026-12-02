
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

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
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Serializable-isolation acceptance suite — proves serializability at N = 1 (single embedded Kahuna node).
///
/// Each test targets one classic isolation anomaly and asserts it cannot occur under
/// Serializable isolation. Tests are grouped by anomaly:
///
///   RO snapshot (Serializable+ReadOnly):
///     1. Non-repeatable read eliminated — snapshot pins value at T; concurrent write invisible.
///     2. Phantom eliminated — snapshot pins row set at T; concurrent insert invisible.
///     3. RO never blocks concurrent writers — snapshot txn runs alongside active writers.
///
///   RW strict 2PL (Serializable+ReadWrite):
///     4. Non-repeatable read eliminated — shared read lock prevents concurrent write.
///     5. Phantom eliminated — shared predicate range lock blocks phantom insert.
///     6. Write skew prevented — S→X upgrade conflict aborts one of two concurrent RW txns.
///     7. Lost update prevented — same S→X upgrade conflict, only one write succeeds.
///     8. Contention resolves quickly — no TTL stall; range lock conflict is immediate.
///     9. Two writers of one row — the younger aborts at once, the older commits.
///    10. Write skew after two scans — the younger aborts at once, the older commits, in both orders.
///
/// The cluster equivalents (N = 3) are in CamusDB.Cluster.Tests/TestSerializableAnomaliesCluster.cs.
/// Together they satisfy the single-node ≡ cluster invariant.
///
/// <para><b>Every anomaly is asserted under both concurrency strategies.</b> Serializability is a
/// property of the isolation level, not of the locking mode: the shared predicate locks, and the
/// S→X upgrade that a read-then-write performs, are gated on Serializable+ReadWrite and never on
/// <c>tx.Locking</c>. Optimistic only skips the explicit exclusive write lock, which is why
/// Serializable+Optimistic is a hybrid rather than a weaker level — so it must eliminate exactly the
/// same anomalies, and the fixture runs the suite twice to prove it rather than assuming it. The
/// concurrent writers each test spawns inherit the cell too, so the read-only cases exercise a
/// snapshot against an optimistic writer as well as a pessimistic one.</para>
/// </summary>
[TestFixture(KeyValueTransactionLocking.Pessimistic)]
[TestFixture(KeyValueTransactionLocking.Optimistic)]
[NonParallelizable]
public sealed class TestSerializableAnomalies : SharedNodeBaseTest
{
    private readonly KeyValueTransactionLocking locking;

    public TestSerializableAnomalies(KeyValueTransactionLocking locking) => this.locking = locking;

    /// <summary>
    /// Applies the cell's concurrency strategy to every transaction the fixture begins. The tests
    /// state their isolation level explicitly (that is what they are about) but never their locking
    /// mode, so it is inherited from here.
    /// </summary>
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults)
        // This fixture describes the locking form of Serializable reads: a shared lock on each key read,
        // upgraded at the write. It states the setting so that it holds whatever the default is; the form
        // that proves single-key reads at commit is covered by TestSerializableOptimisticPointReads.
        => defaults with { DefaultTransactionLocking = locking, SerializableOptimisticPointLocks = true };

    // accounts(id Id PK, name String NOT NULL, balance Integer64)
    private async Task<(string dbname, DatabaseDescriptor db, CommandExecutor executor, string aliceId, string bobId)>
        SetupAccountsAsync()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await CreateDatabase();

        await executor.CreateTable(new CreateTableTicket(
            databaseName: dbname,
            tableName: "accounts",
            columns: new ColumnInfo[]
            {
                new("id",      ColumnType.Id),
                new("name",    ColumnType.String,     notNull: true),
                new("balance", ColumnType.Integer64),
            },
            constraints: new ConstraintInfo[]
            {
                new(ConstraintType.PrimaryKey, "~pk",
                    new ColumnIndexInfo[] { new("id", OrderType.Ascending) })
            },
            ifNotExists: false
        ));

        string aliceId = ObjectIdGenerator.Generate().ToString();
        string bobId   = ObjectIdGenerator.Generate().ToString();

        KvTransaction setup = await db.Transactions.BeginAsync();
        await executor.Insert(new InsertTicket(
            txnState: setup, databaseName: dbname, tableName: "accounts",
            values: new() { new() {
                { "id",      new(ColumnType.Id,        aliceId) },
                { "name",    new(ColumnType.String,    "alice") },
                { "balance", new(ColumnType.Integer64, 100L)   },
            }}));
        await executor.Insert(new InsertTicket(
            txnState: setup, databaseName: dbname, tableName: "accounts",
            values: new() { new() {
                { "id",      new(ColumnType.Id,        bobId) },
                { "name",    new(ColumnType.String,    "bob") },
                { "balance", new(ColumnType.Integer64, 100L) },
            }}));
        await db.Transactions.CommitAsync(setup);

        return (dbname, db, executor, aliceId, bobId);
    }

    // Point-read balance by PK — triggers LookupUnique + GetRow, acquiring S point locks on both
    // the index entry and the row when tx is Serializable+RW.
    private static async Task<long> ReadBalanceAsync(
        string dbname, CommandExecutor executor, KvTransaction tx, string accountId)
    {
        QueryTicket ticket = new(
            txnState:     tx,
            databaseName: dbname,
            tableName:    "accounts",
            index:        null,
            projection:   null,
            where:        null,
            filters:      new() { new("id", "=", new(ColumnType.Id, accountId)) },
            orderBy:      null,
            limit:        null,
            offset:       null,
            parameters:   null
        );
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.Query(ticket);
        List<QueryResultRow> rows = await cursor.ToListAsync();
        return rows[0].Row["balance"].LongValue;
    }

    // Update balance via PK filter — uses QueryFromIndex locate (S→X upgrade on write).
    private static async Task<UpdateResult> UpdateBalanceAsync(
        string dbname, CommandExecutor executor, KvTransaction tx,
        string accountId, long newBalance)
    {
        return await executor.Update(new UpdateTicket(
            txnState:     tx,
            databaseName: dbname,
            tableName:    "accounts",
            plainValues:  new() { { "balance", new(ColumnType.Integer64, newBalance) } },
            exprValues:   null,
            where:        null,
            filters:      new() { new("id", "=", new(ColumnType.Id, accountId)) },
            parameters:   null
        ));
    }

    /// <summary>
    /// The error of a write that a younger transaction sends into a key an older transaction's read
    /// lock covers, when the younger one is a separate writer that read nothing before. Kahuna holds
    /// the write back and names the reader, and the writer applies wait-die. A pessimistic writer has
    /// taken the exclusive lock of the key before its set, so it is a holder and gives way at once
    /// with <see cref="CamusDBErrorCodes.TransactionConflict"/>. An optimistic writer holds nothing, so
    /// it may wait, and it fails with <see cref="CamusDBErrorCodes.TransactionMustRetry"/> at the
    /// lock-wait deadline because the reader stays open.
    /// </summary>
    private string ExpectedCodeForYoungerWriter()
        => locking == KeyValueTransactionLocking.Pessimistic
            ? CamusDBErrorCodes.TransactionConflict
            : CamusDBErrorCodes.TransactionMustRetry;

    // Full-table scan — acquires shared range lock on rows when tx is Serializable+RW.
    private static async Task<List<QueryResultRow>> ScanAllAsync(
        string dbname, CommandExecutor executor, KvTransaction tx)
    {
        QueryTicket ticket = new(
            txnState:     tx,
            databaseName: dbname,
            tableName:    "accounts",
            index:        null,
            projection:   null,
            where:        null,
            filters:      null,
            orderBy:      null,
            limit:        null,
            offset:       null,
            parameters:   null
        );
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.Query(ticket);
        return await cursor.ToListAsync();
    }

    // -----------------------------------------------------------------------
    // 1. Serializable+RO eliminates non-repeatable read
    //
    // TxA opens a snapshot at T, reads alice's balance (100).
    // A concurrent ReadCommitted writer updates alice to 999 and commits.
    // TxA reads alice again — must still see 100 (snapshot pinned to T).
    // -----------------------------------------------------------------------

    [Test]
    public async Task SerializableRO_NonRepeatableRead_Eliminated()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor, string aliceId, _) =
            await SetupAccountsAsync();

        KvTransaction snapshot = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);

        long first = await ReadBalanceAsync(dbname, executor, snapshot, aliceId);
        Assert.AreEqual(100L, first);

        // Concurrent writer updates alice outside the snapshot.
        KvTransaction writer = await db.Transactions.BeginAsync();
        await UpdateBalanceAsync(dbname, executor, writer, aliceId, 999L);
        await db.Transactions.CommitAsync(writer);

        long second = await ReadBalanceAsync(dbname, executor, snapshot, aliceId);
        Assert.AreEqual(100L, second,
            "Serializable+RO snapshot must not see writes committed after the snapshot timestamp");

        await db.Transactions.CommitAsync(snapshot);
    }

    // -----------------------------------------------------------------------
    // 2. Serializable+RO eliminates phantom reads
    //
    // TxA opens a snapshot, scans — sees 2 rows.
    // A concurrent writer inserts a third row and commits.
    // TxA scans again — must still see 2 rows (snapshot pinned to T).
    // -----------------------------------------------------------------------

    [Test]
    public async Task SerializableRO_Phantom_Eliminated()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor, _, _) =
            await SetupAccountsAsync();

        KvTransaction snapshot = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);

        List<QueryResultRow> first = await ScanAllAsync(dbname, executor, snapshot);
        Assert.AreEqual(2, first.Count);

        // Phantom insert after snapshot.
        KvTransaction writer = await db.Transactions.BeginAsync();
        await executor.Insert(new InsertTicket(
            txnState: writer, databaseName: dbname, tableName: "accounts",
            values: new() { new() {
                { "id",      new(ColumnType.Id,        ObjectIdGenerator.Generate().ToString()) },
                { "name",    new(ColumnType.String,    "carol") },
                { "balance", new(ColumnType.Integer64, 50L) },
            }}));
        await db.Transactions.CommitAsync(writer);

        List<QueryResultRow> second = await ScanAllAsync(dbname, executor, snapshot);
        Assert.AreEqual(2, second.Count,
            "Serializable+RO snapshot must not see rows inserted after the snapshot timestamp");

        await db.Transactions.CommitAsync(snapshot);
    }

    // -----------------------------------------------------------------------
    // 3. Serializable+RO never blocks concurrent writers
    //
    // A Serializable+ReadOnly txn acquires no locks, so active writers are
    // never blocked by it. The snapshot simply reads as-of T; writers commit
    // freely (with values invisible to the snapshot).
    // -----------------------------------------------------------------------

    [Test]
    public async Task SerializableRO_NeverBlocks_ConcurrentWriters()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor, string aliceId, _) =
            await SetupAccountsAsync();

        KvTransaction snapshot = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);

        // Snapshot reads alice (no lock acquired — pure MVCC).
        long balanceBefore = await ReadBalanceAsync(dbname, executor, snapshot, aliceId);
        Assert.AreEqual(100L, balanceBefore);

        // Concurrent writer runs and commits freely — not blocked by the RO snapshot.
        KvTransaction writer = await db.Transactions.BeginAsync();
        Assert.DoesNotThrowAsync(
            async () =>
            {
                await UpdateBalanceAsync(dbname, executor, writer, aliceId, 200L);
                await db.Transactions.CommitAsync(writer);
            },
            "A concurrent writer must not be blocked by a Serializable+ReadOnly snapshot transaction");

        // Snapshot still sees the pre-snapshot value.
        long balanceAfter = await ReadBalanceAsync(dbname, executor, snapshot, aliceId);
        Assert.AreEqual(100L, balanceAfter,
            "Snapshot must remain pinned to its timestamp even after a concurrent commit");

        await db.Transactions.CommitAsync(snapshot);
    }

    // -----------------------------------------------------------------------
    // 4. Serializable+RW eliminates non-repeatable read
    //
    // TxA (Serializable+RW) reads alice — acquires a shared point lock on her row.
    // A concurrent writer (ReadCommitted) tries to update alice — the write-path
    // fence detects TxA's shared lock and holds the write back, naming TxA. The writer
    // is younger than TxA, so wait-die decides (see ExpectedCodeForYoungerWriter).
    // TxA reads alice again — still 100 (the write never committed).
    // TxA commits → the writer can then proceed (when retried by the caller).
    // -----------------------------------------------------------------------

    [Test]
    public async Task SerializableRW_NonRepeatableRead_Eliminated()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor, string aliceId, _) =
            await SetupAccountsAsync();

        KvTransaction txA = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

        // TxA reads alice — S point lock acquired on alice's index key and row key.
        long first = await ReadBalanceAsync(dbname, executor, txA, aliceId);
        Assert.AreEqual(100L, first);

        // Concurrent writer tries to write alice — blocked by TxA's shared lock.
        KvTransaction writer = await db.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(
            () => UpdateBalanceAsync(dbname, executor, writer, aliceId, 999L));
        Assert.AreEqual(ExpectedCodeForYoungerWriter(), ex?.Code,
            "Write to a key locked by a Serializable+RW reader must fail with a retryable serialization error");

        await db.Transactions.RollbackAsync(writer);

        // TxA reads alice again — still 100 (the writer was blocked).
        long second = await ReadBalanceAsync(dbname, executor, txA, aliceId);
        Assert.AreEqual(100L, second,
            "Serializable+RW read lock must prevent any write to the read key");

        await db.Transactions.CommitAsync(txA);
    }

    // -----------------------------------------------------------------------
    // 5. Serializable+RW eliminates phantom reads
    //
    // TxA (Serializable+RW) scans the full table — acquires a shared range lock
    // on the row key space [−∞, +∞].
    // A concurrent writer tries to insert a new row — the write-path phantom
    // fence detects the shared range lock and holds the insert back, naming TxA. The
    // inserter is younger than TxA, so wait-die decides (see ExpectedCodeForYoungerWriter).
    // TxA scans again — still 2 rows (no phantom).
    // TxA commits → the insert can then retry successfully.
    // -----------------------------------------------------------------------

    [Test]
    public async Task SerializableRW_Phantom_Eliminated()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor, _, _) =
            await SetupAccountsAsync();

        KvTransaction txA = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

        List<QueryResultRow> first = await ScanAllAsync(dbname, executor, txA);
        Assert.AreEqual(2, first.Count);

        // Concurrent insert blocked by shared range lock phantom fence.
        KvTransaction inserter = await db.Transactions.BeginAsync();
        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(
            async () => await executor.Insert(new InsertTicket(
                txnState: inserter, databaseName: dbname, tableName: "accounts",
                values: new() { new() {
                    { "id",      new(ColumnType.Id,        ObjectIdGenerator.Generate().ToString()) },
                    { "name",    new(ColumnType.String,    "carol") },
                    { "balance", new(ColumnType.Integer64, 50L) },
                }})));
        Assert.AreEqual(ExpectedCodeForYoungerWriter(), ex?.Code,
            "Phantom insert into a Serializable+RW scan range must fail with a retryable serialization error");

        await db.Transactions.RollbackAsync(inserter);

        // TxA scans again — still 2 rows (no phantom).
        List<QueryResultRow> second = await ScanAllAsync(dbname, executor, txA);
        Assert.AreEqual(2, second.Count,
            "Serializable+RW range lock must prevent phantom inserts");

        await db.Transactions.CommitAsync(txA);

        // After TxA commits the range lock is released; a fresh insert succeeds.
        KvTransaction inserter2 = await db.Transactions.BeginAsync();
        Assert.DoesNotThrowAsync(async () =>
        {
            await executor.Insert(new InsertTicket(
                txnState: inserter2, databaseName: dbname, tableName: "accounts",
                values: new() { new() {
                    { "id",      new(ColumnType.Id,        ObjectIdGenerator.Generate().ToString()) },
                    { "name",    new(ColumnType.String,    "dave") },
                    { "balance", new(ColumnType.Integer64, 75L) },
                }}));
            await db.Transactions.CommitAsync(inserter2);
        }, "Insert must succeed once the Serializable+RW reader has committed");
    }

    // -----------------------------------------------------------------------
    // 6. Serializable+RW prevents write skew
    //
    // Classic write-skew anomaly:
    //   Constraint: total balance of all accounts must stay >= 0.
    //   alice = 100, bob = 100 (total = 200).
    //   TxA reads both accounts (total = 200, valid), plans to set alice = -50.
    //   TxB reads both accounts (total = 200, valid), plans to set bob = -50.
    //   Under Read Committed both would commit → alice=-50, bob=-50, total=-100 (violation).
    //   Under Serializable the S→X upgrade conflict aborts one transaction.
    //
    // Mechanism: TxA reads alice (S lock on alice's row). TxB reads alice (S lock, S∩S fine).
    // TxA's UPDATE alice needs to upgrade S→X on alice's row — TxB holds S, so the upgrade is
    // refused. TxA is the older transaction, so wait-die lets it wait for TxB; TxB never ends in
    // this test, so the wait runs out and surfaces as TransactionConflict. TxA aborts. TxB can
    // then update bob (its S lock on bob has no competitor once TxA is gone) and commit.
    // Final: alice=100, bob=-50, total=50 >= 0.
    // -----------------------------------------------------------------------

    [Test]
    public async Task SerializableRW_WriteSkew_Prevented()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor, string aliceId, string bobId) =
            await SetupAccountsAsync();

        // Both transactions read both accounts — S point locks on all four {index, row} × {alice, bob}.
        KvTransaction txA = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        KvTransaction txB = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

        long aliceA = await ReadBalanceAsync(dbname, executor, txA, aliceId);
        long bobA   = await ReadBalanceAsync(dbname, executor, txA, bobId);
        long aliceB = await ReadBalanceAsync(dbname, executor, txB, aliceId);
        long bobB   = await ReadBalanceAsync(dbname, executor, txB, bobId);

        Assert.AreEqual(200L, aliceA + bobA, "TxA sees total = 200 initially");
        Assert.AreEqual(200L, aliceB + bobB, "TxB sees total = 200 initially");

        // TxA tries to update alice: S→X upgrade on alice's row — but TxB holds S on alice.
        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(
            () => UpdateBalanceAsync(dbname, executor, txA, aliceId, -50L));
        // The batched write path upgrades the shared lock before it writes, so a refused upgrade is
        // the same TransactionConflict the single-key path reports.
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, ex?.Code,
            "TxA's write to alice must fail with a serialization conflict because TxB holds a shared lock on alice");

        await db.Transactions.RollbackAsync(txA);

        // TxB can update bob and commit (TxA's S locks are gone after rollback).
        await UpdateBalanceAsync(dbname, executor, txB, bobId, -50L);
        await db.Transactions.CommitAsync(txB);

        // Verify final state: alice=100, bob=-50, total=50 ≥ 0 (constraint satisfied).
        KvTransaction verify = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);
        long finalAlice = await ReadBalanceAsync(dbname, executor, verify, aliceId);
        long finalBob   = await ReadBalanceAsync(dbname, executor, verify, bobId);
        await db.Transactions.CommitAsync(verify);

        Assert.AreEqual(100L,  finalAlice, "Alice's balance must be untouched (TxA aborted)");
        Assert.AreEqual(-50L,  finalBob,   "Bob's balance must reflect TxB's committed write");
        Assert.GreaterOrEqual(finalAlice + finalBob, 0L, "Constraint: total balance >= 0 must hold");
    }

    // -----------------------------------------------------------------------
    // 7. Serializable+RW prevents lost updates
    //
    // Both TxA and TxB read K=100 (S point locks acquired).
    // TxA tries to write K=999 → S→X upgrade conflict with TxB's S lock → TransactionConflict
    // once TxA's wait for the younger TxB runs out. TxA aborts. TxB writes K=999 successfully.
    // Under Read Committed both might see 100 and write 999, but the "lost update"
    // scenario with increments (both read 100, both increment by 1 → result should be 102
    // but RC gives 101) is prevented: one writer aborts, the other's effect is preserved.
    // -----------------------------------------------------------------------

    [Test]
    public async Task SerializableRW_LostUpdate_Prevented()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor, string aliceId, _) =
            await SetupAccountsAsync();

        KvTransaction txA = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        KvTransaction txB = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

        // Both read alice — S point locks; S∩S compatible.
        long balA = await ReadBalanceAsync(dbname, executor, txA, aliceId);
        long balB = await ReadBalanceAsync(dbname, executor, txB, aliceId);
        Assert.AreEqual(100L, balA);
        Assert.AreEqual(100L, balB);

        // TxA tries to write: S→X upgrade blocked by TxB's S on alice's row.
        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(
            () => UpdateBalanceAsync(dbname, executor, txA, aliceId, 999L));
        // The upgrade conflict surfaces as TransactionConflict, which the autocommit helper retries.
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, ex?.Code,
            "Lost-update write must fail: TxA cannot upgrade its S lock while TxB holds S on the same row");

        await db.Transactions.RollbackAsync(txA);

        // TxB commits its write (TxA's lock is gone).
        await UpdateBalanceAsync(dbname, executor, txB, aliceId, 999L);
        await db.Transactions.CommitAsync(txB);

        // Verify TxB's write was not lost.
        KvTransaction verify = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);
        long final = await ReadBalanceAsync(dbname, executor, verify, aliceId);
        await db.Transactions.CommitAsync(verify);

        Assert.AreEqual(999L, final, "TxB's committed write must not be lost");
    }

    // -----------------------------------------------------------------------
    // 8. Contention resolves quickly — no TTL stall on range lock conflict
    //
    // When TxA holds the exclusive predicate range lock (via a full-table UPDATE),
    // TxB's concurrent UPDATE must fail with TransactionConflict immediately —
    // no waiting for a 30-second TTL. This exercises the AlreadyLocked → fast-fail
    // path rather than the MustRetry → deadline path.
    // -----------------------------------------------------------------------

    [Test]
    public async Task SerializableRW_ContentionResolvesImmediately_NoTTLStall()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor, _, _) =
            await SetupAccountsAsync();

        // TxA runs a full-table UPDATE — acquires Exclusive predicate range lock [−∞, +∞].
        KvTransaction txA = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

        await executor.Update(new UpdateTicket(
            txnState:     txA,
            databaseName: dbname,
            tableName:    "accounts",
            plainValues:  new() { { "balance", new(ColumnType.Integer64, 200L) } },
            exprValues:   null,
            where:        null,
            filters:      null,
            parameters:   null
        ));

        // TxB tries a full-table UPDATE while TxA holds the exclusive range lock.
        KvTransaction txB = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

        long start = System.Diagnostics.Stopwatch.GetTimestamp();

        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(
            () => executor.Update(new UpdateTicket(
                txnState:     txB,
                databaseName: dbname,
                tableName:    "accounts",
                plainValues:  new() { { "balance", new(ColumnType.Integer64, 300L) } },
                exprValues:   null,
                where:        null,
                filters:      null,
                parameters:   null
            )));

        long elapsedMs = (long)((System.Diagnostics.Stopwatch.GetTimestamp() - start)
            / (double)System.Diagnostics.Stopwatch.Frequency * 1000);

        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, ex?.Code,
            "Concurrent full-table UPDATE must fail with TransactionConflict (AlreadyLocked fast path)");
        Assert.Less(elapsedMs, 2000,
            "Conflict must be detected immediately (< 2 s), not after a 30 s TTL stall");

        await db.Transactions.RollbackAsync(txB);
        await db.Transactions.CommitAsync(txA);
    }

    // -----------------------------------------------------------------------
    // 9. Two writers of one row resolve at once — no lock-wait deadline
    //
    // TxA and TxB both read alice, so both hold S on her row (S∩S compatible). Both then UPDATE
    // her. Each write must first upgrade S→X, and each upgrade is refused by the other's S lock.
    // Without the upgrade each set would wait for the other's S lock, which neither releases before
    // it ends, and both would spend the whole lock-wait deadline before failing. With it, wait-die
    // decides: TxB, the younger, fails at once with TransactionConflict and releases its lock, and
    // TxA, the older, waits for that and then writes. This is the shape of two concurrent
    // read-modify-write appends to one hot key, and it must hold for optimistic transactions too,
    // which take no exclusive key lock that could break the tie.
    // -----------------------------------------------------------------------

    [Test]
    public async Task SerializableRW_TwoWritersOfOneRow_YoungerAbortsAtOnceOlderCommits()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor, string aliceId, _) =
            await SetupAccountsAsync();

        KvTransaction txA = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        KvTransaction txB = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

        // TxA reads first, so its session — and its wait-die age — starts first: TxA is older.
        Assert.AreEqual(100L, await ReadBalanceAsync(dbname, executor, txA, aliceId));
        Assert.AreEqual(100L, await ReadBalanceAsync(dbname, executor, txB, aliceId));
        Assert.Less(txA.TransactionId.CompareTo(txB.TransactionId), 0, "TxA must be the older transaction");

        // TxA's write waits for TxB's shared lock (older waits for younger).
        Task<UpdateResult> writeA = UpdateBalanceAsync(dbname, executor, txA, aliceId, 111L);

        // TxB's write is refused at once by TxA's shared lock (younger dies).
        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(
            () => UpdateBalanceAsync(dbname, executor, txB, aliceId, 222L));

        // TransactionMustRetry here would mean the write waited out the lock-wait deadline.
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, ex?.Code,
            "the younger writer must fail at once by wait-die, not after the lock-wait deadline");

        await db.Transactions.RollbackAsync(txB);

        UpdateResult resultA = await writeA;
        Assert.AreEqual(1, resultA.UpdatedRows, "the older writer must update the row once the younger one released it");
        await db.Transactions.CommitAsync(txA);

        KvTransaction verify = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);
        long final = await ReadBalanceAsync(dbname, executor, verify, aliceId);
        await db.Transactions.CommitAsync(verify);

        Assert.AreEqual(111L, final, "the older writer's value must persist and the aborted one's must not");
    }

    // -----------------------------------------------------------------------
    // 10. Write skew after two scans resolves at once — no lock-wait deadline
    //
    // TxA and TxB both scan the whole table, so both hold a Shared range lock over every row. A
    // read of one row by key is then covered by the transaction's own range lock and takes no point
    // lock, so the UPDATE that follows has nothing to upgrade and goes straight to its set. Each set
    // is held back by the other transaction's range lock. Kahuna names that transaction as the
    // holder, and wait-die decides: TxB, the younger, fails at once with TransactionConflict, and
    // TxA, the older, waits until TxB rolls back and then writes. Both orders of the two writes
    // must end the same way.
    // -----------------------------------------------------------------------

    [Test]
    public Task SerializableRW_WriteSkewAfterScans_OlderWritesFirst_YoungerAbortsAtOnce()
        => AssertScanWriteSkewResolvesByAge(olderWritesFirst: true);

    [Test]
    public Task SerializableRW_WriteSkewAfterScans_YoungerWritesFirst_YoungerAbortsAtOnce()
        => AssertScanWriteSkewResolvesByAge(olderWritesFirst: false);

    private async Task AssertScanWriteSkewResolvesByAge(bool olderWritesFirst)
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor, string aliceId, string bobId) =
            await SetupAccountsAsync();

        KvTransaction txA = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        KvTransaction txB = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

        // TxA scans first, so its session, and its wait-die age, starts first: TxA is older.
        Assert.AreEqual(2, (await ScanAllAsync(dbname, executor, txA)).Count);
        Assert.AreEqual(2, (await ScanAllAsync(dbname, executor, txB)).Count);
        Assert.Less(txA.TransactionId.CompareTo(txB.TransactionId), 0, "TxA must be the older transaction");

        // TxA's write of bob is held back by TxB's range lock, and TxA waits for it (older waits).
        Task<UpdateResult>? writeA = olderWritesFirst
            ? UpdateBalanceAsync(dbname, executor, txA, bobId, -50L)
            : null;

        // TxB's write of alice is held back by TxA's range lock, and TxB gives way (younger dies).
        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(
            () => UpdateBalanceAsync(dbname, executor, txB, aliceId, -50L));

        // TransactionMustRetry here would mean the write waited out the lock-wait deadline.
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, ex?.Code,
            "the younger writer must fail at once by wait-die, not after the lock-wait deadline");

        // In the other order TxA writes now, while TxB still holds its range lock, so it waits too.
        writeA ??= UpdateBalanceAsync(dbname, executor, txA, bobId, -50L);

        await db.Transactions.RollbackAsync(txB);

        UpdateResult resultA = await writeA;
        Assert.AreEqual(1, resultA.UpdatedRows, "the older writer must update the row once the younger one rolled back");
        await db.Transactions.CommitAsync(txA);

        KvTransaction verify = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);
        long finalAlice = await ReadBalanceAsync(dbname, executor, verify, aliceId);
        long finalBob   = await ReadBalanceAsync(dbname, executor, verify, bobId);
        await db.Transactions.CommitAsync(verify);

        Assert.AreEqual(100L, finalAlice, "the younger writer's value must not persist");
        Assert.AreEqual(-50L, finalBob, "the older writer's value must persist");
    }

    // -----------------------------------------------------------------------
    // 11. The same write skew through SQL, on a STRING primary key
    //
    // Both transactions count the on-call rows with a full scan, and then each takes a different
    // row off call. A string key reaches its row through a primary-key index entry, so the UPDATE
    // reads and writes other keys than the accounts tests do. The younger writer must fail at
    // once, and the older one must commit, in both orders.
    // -----------------------------------------------------------------------

    [TestCase(true)]
    [TestCase(false)]
    public async Task SerializableRW_WriteSkewAfterCountScans_StringKeySql_YoungerAbortsAtOnce(bool olderWritesFirst)
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await CreateDatabase();

        KvTransaction ddl = await db.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: ddl, database: dbname,
            sql: "CREATE TABLE gm (handle STRING PRIMARY KEY, on_call BOOL)", parameters: null));
        await db.Transactions.CommitAsync(ddl);

        KvTransaction setup = await db.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: setup, database: dbname,
            sql: "INSERT INTO gm (handle, on_call) VALUES ('alan', true), ('grace', true)", parameters: null));
        await db.Transactions.CommitAsync(setup);

        KvTransaction txA = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        KvTransaction txB = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

        // TxA runs its first statement first, so TxA is older.
        Assert.AreEqual(2L, await CountOnCallAsync(executor, dbname, txA));
        Assert.AreEqual(2L, await CountOnCallAsync(executor, dbname, txB));
        Assert.Less(txA.TransactionId.CompareTo(txB.TransactionId), 0, "TxA must be the older transaction");

        Task<ExecuteNonSQLResult>? writeA = olderWritesFirst
            ? TakeOffCallAsync(executor, dbname, txA, "grace")
            : null;

        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(
            () => TakeOffCallAsync(executor, dbname, txB, "alan"));
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, ex?.Code,
            "the younger writer must fail at once by wait-die, not after the lock-wait deadline");

        writeA ??= TakeOffCallAsync(executor, dbname, txA, "grace");

        await db.Transactions.RollbackAsync(txB);

        Assert.AreEqual(1, (await writeA).ModifiedRows, "the older writer must update its row once the younger one rolled back");
        await db.Transactions.CommitAsync(txA);

        KvTransaction verify = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);
        Assert.AreEqual(1L, await CountOnCallAsync(executor, dbname, verify),
            "only the older writer's change must persist, so one row stays on call");
        await db.Transactions.CommitAsync(verify);
    }

    private static async Task<long> CountOnCallAsync(CommandExecutor executor, string dbname, KvTransaction tx)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(
            txnState: tx, database: dbname, sql: "SELECT COUNT(*) AS n FROM gm WHERE on_call = true", parameters: null));
        List<QueryResultRow> rows = await cursor.ToListAsync();
        return rows[0].Row["n"].LongValue;
    }

    private static Task<ExecuteNonSQLResult> TakeOffCallAsync(CommandExecutor executor, string dbname, KvTransaction tx, string handle)
        => executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(
            txnState: tx, database: dbname, sql: $"UPDATE gm SET on_call = false WHERE handle = '{handle}'", parameters: null));
}
