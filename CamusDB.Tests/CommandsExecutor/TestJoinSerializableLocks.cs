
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
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A read through a JOIN, a semi-join or a correlated subquery must leave the Serializable read-write
/// locks the same read by primary key leaves: the shared point lock on every row and index entry it
/// read, and the shared predicate lock on every range it scanned. The shape is the Caraxes rw-register
/// join arm: each register row of <c>elle_rw_i64</c> is reached through a reference row of
/// <c>elle_rw_i64_ref</c>. When the finding was made the planner read the reference table with a
/// table-scan leaf, because a join leaf resolved no user parameter, and no join leaf took a predicate
/// lock: a key read as absent through the join could be inserted and committed by another transaction,
/// and a second read of the same key in the same transaction saw it. Elle reported lost updates,
/// non-repeatable reads and G2 cycles. The leaf is now the one-key index scan the single-table read
/// uses; the table-scan shape stays under test through a column no index serves.
/// </summary>
[TestFixture(KeyValueTransactionLocking.Pessimistic)]
[TestFixture(KeyValueTransactionLocking.Optimistic)]
[NonParallelizable]
public sealed class TestJoinSerializableLocks : SharedNodeBaseTest
{
    private const string JoinRead = "SELECT r.v FROM elle_rw_i64_ref j JOIN elle_rw_i64 r ON r.k = j.target WHERE j.k = @k";

    private const string JoinReadBySecondary = "SELECT r.v FROM elle_rw_i64_ref j JOIN elle_rw_i64 r ON r.k3 = j.target WHERE j.k = @k";

    /// <summary>The same join reached through a column no index serves, so the reference leaf is a table scan.</summary>
    private const string JoinReadThroughTableScan = "SELECT r.v FROM elle_rw_i64_ref j JOIN elle_rw_i64 r ON r.k = j.target WHERE j.target = @k";

    private const string SemiJoinRead = "SELECT v FROM elle_rw_i64 WHERE k IN (SELECT target FROM elle_rw_i64_ref)";

    private const string ExistsRead = "SELECT v FROM elle_rw_i64 r WHERE EXISTS (SELECT 1 FROM elle_rw_i64_ref j WHERE j.target = r.k)";

    private const int Rows = 20;

    private readonly KeyValueTransactionLocking locking;

    public TestJoinSerializableLocks(KeyValueTransactionLocking locking) => this.locking = locking;

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults)
        // This fixture describes the locking form of Serializable reads: a shared lock on each key read,
        // upgraded at the write. It states the setting so that it holds whatever the default is; the form
        // that proves single-key reads at commit is covered by TestSerializableOptimisticPointReads.
        => defaults with { DefaultTransactionLocking = locking, SerializableOptimisticPointLocks = true };

    private sealed record Fixture(string DbName, DatabaseDescriptor Database, CommandExecutor Executor);

    /// <summary>
    /// The two tables of the rw-register join arm, with register rows 0..19 (v = 100 + k) and one
    /// reference row per register row (target = k).
    /// </summary>
    private async Task<Fixture> Setup()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        Fixture fixture = new(dbname, database, executor);

        await NonQuery(fixture, "CREATE TABLE elle_rw_i64 (k INT64 PRIMARY KEY, k2 INT64 NOT NULL, k3 INT64 NOT NULL, v INT64 NOT NULL)");
        await NonQuery(fixture, "CREATE INDEX elle_rw_i64_k3 ON elle_rw_i64 (k3)");
        await NonQuery(fixture, "CREATE TABLE elle_rw_i64_ref (k INT64 PRIMARY KEY, target INT64 NOT NULL)");

        KvTransaction txn = await database.Transactions.BeginAsync();
        for (int k = 0; k < Rows; k++)
        {
            await UpsertRegister(fixture, txn, k, 100 + k);
            await UpsertRef(fixture, txn, k);
        }
        await database.Transactions.CommitAsync(txn);

        return fixture;
    }

    private static Dictionary<string, ColumnValue> Key(long k) => new() { { "@k", new ColumnValue(ColumnType.Integer64, k) } };

    /// <summary>The register write of the workload: a blind UPSERT of (k, k2 = k, k3 = k, v).</summary>
    private static Task UpsertRegister(Fixture fixture, KvTransaction txn, long k, long v)
    {
        Dictionary<string, ColumnValue> parameters = new()
        {
            { "@k", new ColumnValue(ColumnType.Integer64, k) },
            { "@v", new ColumnValue(ColumnType.Integer64, v) },
        };

        return fixture.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txn, fixture.DbName,
            "UPSERT INTO elle_rw_i64 (k, k2, k3, v) VALUES (@k, @k, @k, @v)", parameters));
    }

    /// <summary>The reference write of the workload: a blind UPSERT of (k, target = k).</summary>
    private static Task UpsertRef(Fixture fixture, KvTransaction txn, long k)
        => fixture.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txn, fixture.DbName,
            "UPSERT INTO elle_rw_i64_ref (k, target) VALUES (@k, @k)", Key(k)));

    private static async Task<List<QueryResultRow>> Run(Fixture fixture, string sql, KvTransaction txn, Dictionary<string, ColumnValue>? parameters = null)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await fixture.Executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: txn, database: fixture.DbName, sql: sql, parameters: parameters));

        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);

        return rows;
    }

    private static async Task NonQuery(Fixture fixture, string sql)
    {
        KvTransaction txn = await fixture.Database.Transactions.BeginAsync();
        await fixture.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txn, fixture.DbName, sql, null));
        await fixture.Database.Transactions.CommitAsync(txn);
    }

    private static async Task<long?> ReadThroughJoin(Fixture fixture, KvTransaction txn, long k, string sql = JoinRead)
    {
        List<QueryResultRow> rows = await Run(fixture, sql, txn, Key(k));
        Assert.That(rows.Count, Is.LessThanOrEqualTo(1));
        return rows.Count == 0 ? null : rows[0].Row["v"].LongValue;
    }

    private static async Task<KvTableStore> StoreOf(Fixture fixture, string table)
        => (await fixture.Executor.OpenTable(new OpenTableTicket(fixture.DbName, table))).Store;

    private static Task<KvTransaction> BeginSerializableReadWrite(Fixture fixture)
        => fixture.Database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

    /// <summary>
    /// Writes with <paramref name="write"/> in a fresh transaction and commits it. The write or the
    /// commit must be refused because a Serializable read-write reader holds the lock that fences it.
    /// </summary>
    private static async Task AssertWriteIsFenced(Fixture fixture, System.Func<KvTransaction, Task> write, string because)
    {
        KvTransaction writer = await fixture.Database.Transactions.BeginAsync();

        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(async () =>
        {
            await write(writer);
            await fixture.Database.Transactions.CommitAsync(writer);
        }, because);

        Assert.That(ex?.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry).Or.EqualTo(CamusDBErrorCodes.TransactionConflict), because);

        await fixture.Database.Transactions.RollbackIfNotCompletedAsync(writer);
    }

    /// <summary>Writes with <paramref name="write"/> in a fresh transaction and commits it; it must succeed.</summary>
    private static async Task AssertWriteSucceeds(Fixture fixture, System.Func<KvTransaction, Task> write, string because)
    {
        KvTransaction writer = await fixture.Database.Transactions.BeginAsync();

        Assert.DoesNotThrowAsync(async () =>
        {
            await write(writer);
            await fixture.Database.Transactions.CommitAsync(writer);
        }, because);
    }

    // -----------------------------------------------------------------------
    // The shapes under test: the parameterized primary-key filter makes the reference leaf a one-key
    // index scan, a filter on a column no index serves makes it a table scan, and the register side
    // is a unique probe of the primary key in both.
    // -----------------------------------------------------------------------

    [Test]
    public async Task JoinRead_PlanIsIndexLeafWithUniqueProbe()
    {
        Fixture fixture = await Setup();

        KvTransaction txn = await fixture.Database.Transactions.BeginAsync();
        List<string> byKey = (await Run(fixture, "EXPLAIN " + JoinRead, txn, Key(0))).Select(r => r.Row["node"].StrValue!).ToList();
        List<string> byTarget = (await Run(fixture, "EXPLAIN " + JoinReadThroughTableScan, txn, Key(0))).Select(r => r.Row["node"].StrValue!).ToList();
        await fixture.Database.Transactions.CommitAsync(txn);

        Assert.That(byKey, Does.Contain("index-nested-loop-join"), "the register side is probed through its primary key");
        Assert.That(byKey, Does.Contain("index-range-scan"), "a parameterized equality on the reference primary key is a one-key index leaf");
        Assert.That(byKey, Does.Not.Contain("table-scan"), "the reference table is not scanned for a key its index serves");

        Assert.That(byTarget, Does.Contain("index-nested-loop-join"));
        Assert.That(byTarget, Does.Contain("table-scan"), "a filter on a column no index serves is a table-scan leaf");
    }

    // -----------------------------------------------------------------------
    // Lost update through the join: both readers hold the shared point locks of the register row, so
    // the first writer's upgrade is refused while the other reader lives.
    // -----------------------------------------------------------------------

    [Test]
    public async Task JoinRead_PresentRow_SecondWriterIsRefused()
    {
        Fixture fixture = await Setup();

        KvTransaction txA = await BeginSerializableReadWrite(fixture);
        KvTransaction txB = await BeginSerializableReadWrite(fixture);

        Assert.That(await ReadThroughJoin(fixture, txA, 0), Is.EqualTo(100L));
        Assert.That(await ReadThroughJoin(fixture, txB, 0), Is.EqualTo(100L));

        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(() => UpsertRegister(fixture, txA, 0, 35));
        Assert.That(ex?.Code, Is.EqualTo(CamusDBErrorCodes.TransactionConflict),
            "the other reader holds a shared lock from its join read, so the writer's upgrade must be refused");

        await fixture.Database.Transactions.RollbackAsync(txA);

        await UpsertRegister(fixture, txB, 0, 29);
        await fixture.Database.Transactions.CommitAsync(txB);

        KvTransaction verify = await fixture.Database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);
        Assert.That(await ReadThroughJoin(fixture, verify, 0), Is.EqualTo(29L));
        await fixture.Database.Transactions.CommitAsync(verify);
    }

    // -----------------------------------------------------------------------
    // Phantom through the join: the key is absent, so no row lock exists. The leaf's predicate lock
    // is what fences the insert: the one-key index lock of the index leaf, or the whole-table lock of
    // the table-scan leaf.
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // Phantom through a range seek: a join with no equality key whose ON bounds the right key with
    // left values seeks one range per left row. Each seek takes the shared lock of its own range, so
    // an insert into a range the reader saw as empty is held back, and an insert outside every range
    // is not.
    // -----------------------------------------------------------------------

    private const string RangeSeekRead =
        "SELECT g.n FROM elle_rw_i64_ref j JOIN grid g ON g.n BETWEEN j.target * 10 + 500 AND j.target * 10 + 503 WHERE j.k = @k";

    private static async Task CreateGrid(Fixture fixture)
    {
        await NonQuery(fixture, "CREATE TABLE grid (n INT64 PRIMARY KEY)");
        await NonQuery(fixture, "INSERT INTO grid (n) SELECT g FROM generate_series(0, 99) g");
    }

    private static Task InsertGrid(Fixture fixture, KvTransaction txn, long n)
        => fixture.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txn, fixture.DbName,
            "INSERT INTO grid (n) VALUES (@k)", Key(n)));

    [Test]
    public async Task RangeSeekRead_EmptyRange_ConcurrentInsertIntoItIsFenced()
    {
        Fixture fixture = await Setup();
        await CreateGrid(fixture);

        KvTransaction txA = await BeginSerializableReadWrite(fixture);

        List<string> plan = (await Run(fixture, "EXPLAIN " + RangeSeekRead, txA, Key(2))).Select(r => r.Row["detail"].StrValue!).ToList();
        Assert.That(plan.Any(d => d.Contains("range-seek=")), Is.True, "the join must seek the grid key: " + string.Join("\n", plan));

        // Reference row 2 seeks grid 520..523, which holds no row.
        Assert.That(await Run(fixture, RangeSeekRead, txA, Key(2)), Is.Empty);

        await AssertWriteIsFenced(fixture, writer => InsertGrid(fixture, writer, 521),
            "an insert into a range a Serializable read-write transaction read as empty through a range seek must be held back");

        Assert.That(await Run(fixture, RangeSeekRead, txA, Key(2)), Is.Empty, "the second read in the same transaction must still see the range as empty");
        await fixture.Database.Transactions.CommitAsync(txA);

        await AssertWriteSucceeds(fixture, writer => InsertGrid(fixture, writer, 521), "the insert succeeds once the reader ends");
    }

    [Test]
    public async Task RangeSeekRead_InsertOutsideTheSoughtRange_IsNotFenced()
    {
        Fixture fixture = await Setup();
        await CreateGrid(fixture);

        KvTransaction txA = await BeginSerializableReadWrite(fixture);
        Assert.That(await Run(fixture, RangeSeekRead, txA, Key(2)), Is.Empty);

        // 900 is outside 520..523: the seek locks its own range, not the whole grid table.
        await AssertWriteSucceeds(fixture, writer => InsertGrid(fixture, writer, 900),
            "an insert outside the range the seek read is not a phantom of that read");

        await fixture.Database.Transactions.CommitAsync(txA);
    }

    [Test]
    public async Task JoinRead_AbsentRow_ConcurrentInsertIsFenced()
        => await AssertAbsentRowIsFenced(JoinRead);

    [Test]
    public async Task JoinReadThroughTableScan_AbsentRow_ConcurrentInsertIsFenced()
        => await AssertAbsentRowIsFenced(JoinReadThroughTableScan);

    private async Task AssertAbsentRowIsFenced(string sql)
    {
        Fixture fixture = await Setup();

        KvTransaction txA = await BeginSerializableReadWrite(fixture);
        Assert.That(await ReadThroughJoin(fixture, txA, 73, sql), Is.Null);

        await AssertWriteIsFenced(fixture, async writer =>
        {
            await UpsertRegister(fixture, writer, 73, 1115);
            await UpsertRef(fixture, writer, 73);
        }, "an insert of a key a Serializable read-write transaction read as absent through a join must be held back");

        Assert.That(await ReadThroughJoin(fixture, txA, 73, sql), Is.Null, "the second read in the same transaction must still see the key as absent");
        await fixture.Database.Transactions.CommitAsync(txA);

        await AssertWriteSucceeds(fixture, async writer =>
        {
            await UpsertRegister(fixture, writer, 73, 1115);
            await UpsertRef(fixture, writer, 73);
        }, "once the reader has committed the insert must succeed");
    }

    // -----------------------------------------------------------------------
    // The lock set a join read leaves is the one the equivalent single-table reads leave: through the
    // index leaf, one lock on the reference index key and one point lock on each row read; through the
    // table-scan leaf, the whole reference row range; and nothing at all outside Serializable
    // read-write.
    // -----------------------------------------------------------------------

    [Test]
    public async Task JoinRead_LeavesTheSingleTableLockSet()
    {
        Fixture fixture = await Setup();
        TableDescriptor refTable = await fixture.Executor.OpenTable(new OpenTableTicket(fixture.DbName, "elle_rw_i64_ref"));
        KvTableStore refStore = refTable.Store;
        KvTableStore registerStore = await StoreOf(fixture, "elle_rw_i64");
        string refPrimaryIndex = refStore.IndexKeySpace(refTable.Indexes[CamusDBConstants.PrimaryKeyInternalName].KvId);

        KvTransaction txn = await BeginSerializableReadWrite(fixture);
        Assert.That(await ReadThroughJoin(fixture, txn, 3), Is.EqualTo(103L));

        Assert.That(txn.HasWholeBucketLock(refStore.RowKeySpace), Is.False, "the index leaf never locks the whole reference table");
        Assert.That(txn.CountRangeLocksForBucket(refPrimaryIndex), Is.EqualTo(1), "the index leaf must hold exactly one lock on the reference key it read");
        Assert.That(txn.CountPointLocksForBucket(refStore.RowKeySpace), Is.EqualTo(1), "the index leaf must hold exactly one point lock on the reference row it read");
        Assert.That(txn.CountPointLocksForBucket(registerStore.RowKeySpace), Is.EqualTo(1), "the probe must hold exactly one point lock on the register row it read");
        Assert.That(txn.HasWholeBucketLock(registerStore.RowKeySpace), Is.False, "a unique probe never locks the whole register table");

        await fixture.Database.Transactions.CommitAsync(txn);

        KvTransaction scanning = await BeginSerializableReadWrite(fixture);
        Assert.That(await ReadThroughJoin(fixture, scanning, 3, JoinReadThroughTableScan), Is.EqualTo(103L));
        Assert.That(scanning.HasWholeBucketLock(refStore.RowKeySpace), Is.True, "the table-scan leaf must hold the shared lock over the whole reference row range");
        Assert.That(scanning.CountPointLocksForBucket(registerStore.RowKeySpace), Is.EqualTo(1), "the probe must hold exactly one point lock on the register row it read");
        await fixture.Database.Transactions.CommitAsync(scanning);

        KvTransaction readCommitted = await fixture.Database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        Assert.That(await ReadThroughJoin(fixture, readCommitted, 3), Is.EqualTo(103L));
        Assert.That(readCommitted.GetAcquiredRangeLocks(), Is.Empty, "Read Committed takes no lock through a join");
        await fixture.Database.Transactions.CommitAsync(readCommitted);

        KvTransaction snapshot = await fixture.Database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);
        Assert.That(await ReadThroughJoin(fixture, snapshot, 3), Is.EqualTo(103L));
        Assert.That(snapshot.GetAcquiredRangeLocks(), Is.Empty, "a Serializable read-only snapshot takes no lock through a join");
        await fixture.Database.Transactions.CommitAsync(snapshot);
    }

    // -----------------------------------------------------------------------
    // Phantom through a non-unique probe: the reference row exists, the register row with k3 = 73
    // does not, so the probe of the k3 index finds nothing and no row lock exists. The equality lock
    // the probe takes on the index key is what fences the insert of a register row with that k3.
    // -----------------------------------------------------------------------

    [Test]
    public async Task NonUniqueProbe_AbsentKey_ConcurrentInsertIsFenced()
    {
        Fixture fixture = await Setup();
        fixture.Executor.Statistics.ForceIndexNestedLoopForTesting = true;

        KvTransaction prepare = await fixture.Database.Transactions.BeginAsync();
        await UpsertRef(fixture, prepare, 73);
        await fixture.Database.Transactions.CommitAsync(prepare);

        KvTransaction explain = await fixture.Database.Transactions.BeginAsync();
        List<string> plan = (await Run(fixture, "EXPLAIN " + JoinReadBySecondary, explain, Key(73))).Select(r => r.Row["node"] + " " + r.Row["detail"].StrValue).ToList();
        await fixture.Database.Transactions.CommitAsync(explain);
        Assert.That(plan.Any(line => line.Contains("elle_rw_i64_k3")), Is.True, "the register side must be probed through the non-unique k3 index: " + string.Join(" / ", plan));

        KvTransaction txA = await BeginSerializableReadWrite(fixture);
        Assert.That(await ReadThroughJoin(fixture, txA, 73, JoinReadBySecondary), Is.Null);

        await AssertWriteIsFenced(fixture, writer => UpsertRegister(fixture, writer, 73, 1115),
            "an insert of an index key a Serializable read-write transaction probed as absent must be held back");

        Assert.That(await ReadThroughJoin(fixture, txA, 73, JoinReadBySecondary), Is.Null, "the second probe in the same transaction must still find no entry");
        await fixture.Database.Transactions.CommitAsync(txA);

        await AssertWriteSucceeds(fixture, writer => UpsertRegister(fixture, writer, 73, 1115), "once the reader has committed the insert must succeed");
    }

    // -----------------------------------------------------------------------
    // Phantom through a probe that binds only the first key columns of an index. The probe reads the
    // range of entries that start with the bound values, so it locks that range: an insert of any key
    // inside it is held back, for a unique index too, and an insert of another first value is not. A
    // probe that binds the whole unique key locks that key alone.
    // -----------------------------------------------------------------------

    private static async Task CreateStock(Fixture fixture)
    {
        await NonQuery(fixture, "CREATE TABLE stock (w INT64, i INT64, g INT64 NOT NULL, q INT64, PRIMARY KEY (w, i))");
        await NonQuery(fixture, "CREATE INDEX stock_g ON stock (g, i)");
        await NonQuery(fixture, "INSERT INTO stock (w, i, g, q) SELECT g / 10, g, g / 10, g FROM generate_series(0, 49) g");
    }

    private static Task InsertStock(Fixture fixture, KvTransaction txn, long w, long i, long g)
        => fixture.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txn, fixture.DbName, $"INSERT INTO stock (w, i, g, q) VALUES ({w}, {i}, {g}, 1)", null));

    [TestCase("s.w = j.target", "index=~pk, left=j.target, right=w", 7, 100, 7, 101, 8, 100, TestName = "PrefixProbe_OfAUniqueIndex_LocksTheRangeOfItsBoundValues")]
    [TestCase("s.g = j.target", "index=stock_g, left=j.target, right=g", 100, 7, 101, 7, 102, 8, TestName = "PrefixProbe_OfANonUniqueIndex_LocksTheRangeOfItsBoundValues")]
    [TestCase("s.w = 2 AND s.i = j.target", "index=~pk, left=(2, j.target), right=(w, i)", 2, 7, 2, 7, 2, 8, TestName = "FullKeyProbe_WithAConstant_LocksItsKey")]
    [TestCase("s.g = 2 AND s.i = j.target", "index=stock_g, left=(2, j.target), right=(g, i)", 100, 7, 101, 7, 100, 8, TestName = "TwoColumnProbe_WithAConstant_LocksTheRangeOfItsBoundValues")]
    public async Task CompositeProbe_AbsentKey_LocksWhatItRead(string on, string probe, long w1, long v1, long w2, long v2, long wFree, long vFree)
    {
        Fixture fixture = await Setup();
        await CreateStock(fixture);
        fixture.Executor.Statistics.ForceIndexNestedLoopForTesting = true;
        string sql = $"SELECT s.q FROM elle_rw_i64_ref j JOIN stock s ON {on} WHERE j.k = @k";

        // A row inside the probed range and a second one, then a row outside it. Which column of the row
        // the probe reads depends on the index.
        (long W, long I, long G) Row(long a, long b) => on.Contains("s.g = 2") ? (a, b, 2) : on.Contains("s.g") ? (a, a, b) : (a, b, 0);

        KvTransaction txA = await BeginSerializableReadWrite(fixture);
        List<string> plan = (await Run(fixture, "EXPLAIN " + sql, txA, Key(7))).Select(r => r.Row["detail"].StrValue!).ToList();
        Assert.That(plan.Any(d => d.Contains(probe)), Is.True, string.Join("\n", plan));
        Assert.That(await Run(fixture, sql, txA, Key(7)), Is.Empty);

        foreach ((long w, long i, long g) in new[] { Row(w1, v1), Row(w2, v2) })
        {
            await AssertWriteIsFenced(fixture, writer => InsertStock(fixture, writer, w, i, g),
                "an insert into the range a Serializable read-write transaction probed as empty must be held back");
        }

        (long wOut, long iOut, long gOut) = Row(wFree, vFree);
        await AssertWriteSucceeds(fixture, writer => InsertStock(fixture, writer, wOut, iOut, gOut), "an insert outside the probed range is no phantom of the probe");

        Assert.That(await Run(fixture, sql, txA, Key(7)), Is.Empty, "the second probe in the same transaction must still find no entry");
        await fixture.Database.Transactions.CommitAsync(txA);

        (long wIn, long iIn, long gIn) = Row(w1, v1);
        await AssertWriteSucceeds(fixture, writer => InsertStock(fixture, writer, wIn, iIn, gIn), "once the reader has committed the insert must succeed");
    }

    [Test]
    public async Task PrefixProbeOfAUniqueIndex_LocksTheRowsItRead()
    {
        Fixture fixture = await Setup();
        await CreateStock(fixture);
        fixture.Executor.Statistics.ForceIndexNestedLoopForTesting = true;

        KvTransaction txA = await BeginSerializableReadWrite(fixture);
        List<QueryResultRow> rows = await Run(fixture, "SELECT s.i, s.q FROM elle_rw_i64_ref j JOIN stock s ON s.w = j.target WHERE j.k = @k", txA, Key(3));
        Assert.That(rows.Select(r => r.Row["i"].LongValue), Is.EqualTo(Enumerable.Range(30, 10).Select(i => (long)i)));

        await AssertWriteIsFenced(fixture, writer => fixture.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, fixture.DbName,
            "UPDATE stock SET q = 0 WHERE w = 3 AND i = 35", null)), "an update of a row the probe read must be held back");
        await AssertWriteIsFenced(fixture, writer => fixture.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, fixture.DbName,
            "DELETE FROM stock WHERE w = 3 AND i = 39", null)), "a delete of a row the probe read must be held back");

        await fixture.Database.Transactions.CommitAsync(txA);
    }

    // -----------------------------------------------------------------------
    // IN (SELECT …) and EXISTS: the sub-read of the reference table is fenced like a scan of it.
    // -----------------------------------------------------------------------

    [Test]
    public async Task SemiJoinRead_ConcurrentInsertIsFenced()
    {
        Fixture fixture = await Setup();

        KvTransaction txA = await BeginSerializableReadWrite(fixture);
        Assert.That((await Run(fixture, SemiJoinRead, txA)).Count, Is.EqualTo(Rows));

        await AssertWriteIsFenced(fixture, async writer =>
        {
            await UpsertRegister(fixture, writer, 73, 1115);
            await UpsertRef(fixture, writer, 73);
        }, "a row that would join the IN (SELECT …) result of a Serializable read-write transaction must be held back");

        Assert.That((await Run(fixture, SemiJoinRead, txA)).Count, Is.EqualTo(Rows), "the second read in the same transaction must see the same rows");
        await fixture.Database.Transactions.CommitAsync(txA);
    }

    [Test]
    public async Task ExistsRead_ConcurrentInsertIsFenced()
    {
        Fixture fixture = await Setup();

        KvTransaction txA = await BeginSerializableReadWrite(fixture);
        Assert.That((await Run(fixture, ExistsRead, txA)).Count, Is.EqualTo(Rows));

        await AssertWriteIsFenced(fixture, async writer =>
        {
            await UpsertRegister(fixture, writer, 73, 1115);
            await UpsertRef(fixture, writer, 73);
        }, "a row that would satisfy the EXISTS of a Serializable read-write transaction must be held back");

        Assert.That((await Run(fixture, ExistsRead, txA)).Count, Is.EqualTo(Rows), "the second read in the same transaction must see the same rows");
        await fixture.Database.Transactions.CommitAsync(txA);
    }

    /// <summary>
    /// An anti join by index locks the inner rows it reads, for every page of outer rows. The filter is on a
    /// column that the probed index does not hold, so an update of that column writes no index entry and only
    /// the lock of the row can hold it back.
    /// </summary>
    [TestCase(1L, TestName = "NotExistsRead_IndexLookup_LocksTheRowsItRead_FirstPage")]
    [TestCase(19L, TestName = "NotExistsRead_IndexLookup_LocksTheRowsItRead_LaterPage")]
    public async Task NotExistsRead_IndexLookup_LocksTheRowsItRead(long target)
    {
        Fixture fixture = await Setup();
        await NonQuery(fixture, "CREATE TABLE marks (id INT64 PRIMARY KEY, target INT64 NOT NULL, flag INT64 NOT NULL)");
        await NonQuery(fixture, "CREATE INDEX marks_target ON marks (target)");
        await NonQuery(fixture, "INSERT INTO marks (id, target, flag) VALUES " + string.Join(", ", Enumerable.Range(0, Rows).Select(k => $"({1000 + k}, {k}, 0)")));

        const string sql = "SELECT v FROM elle_rw_i64 r WHERE NOT EXISTS (SELECT 1 FROM marks@{FORCE_INDEX=marks_target} WHERE marks.target = r.k AND marks.flag = 1)";

        KvTransaction txA = await BeginSerializableReadWrite(fixture);
        Assert.That((await Run(fixture, sql, txA)).Count, Is.EqualTo(Rows));

        await AssertWriteIsFenced(fixture, writer => fixture.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, fixture.DbName,
            $"UPDATE marks SET flag = 1 WHERE id = {1000 + target}", null)),
            "an update that would give a probed key its match must be held back");

        Assert.That((await Run(fixture, sql, txA)).Count, Is.EqualTo(Rows), "the second read in the same transaction must see the same rows");
        await fixture.Database.Transactions.CommitAsync(txA);
    }

    /// <summary>
    /// The anti-join readers: no reference row has <c>k &gt;= 100</c>, so each reads every register row.
    /// A new reference row (105, target = 3) would remove register row 3 from the answer.
    /// </summary>
    private const string NotExistsRead = "SELECT v FROM elle_rw_i64 r WHERE NOT EXISTS (SELECT 1 FROM elle_rw_i64_ref j{0} WHERE j.target = r.k AND j.k >= 100)";

    private const string NotInRead = "SELECT v FROM elle_rw_i64 WHERE k NOT IN (SELECT target FROM elle_rw_i64_ref{0} WHERE k >= 100)";

    private const string TargetIndex = "elle_rw_i64_ref_target";

    /// <summary>
    /// Runs <paramref name="reader"/> twice in one Serializable read-write transaction around a write that
    /// would change its answer. With <paramref name="indexDefinition"/> the anti join probes that index,
    /// which starts with <c>target</c>, for each register row, and the equality lock of each probe fences
    /// the write; without it, the anti join scans the reference table once, and the row-range lock fences
    /// it. An index with a second key column holds the new row as an entry that starts with the probed
    /// value, so the lock of a probe must cover those entries.
    /// </summary>
    private async Task AssertAntiJoinFencesInsert(string reader, string? indexDefinition)
    {
        Fixture fixture = await Setup();

        string hint = "";
        if (indexDefinition is not null)
        {
            await NonQuery(fixture, string.Format(indexDefinition, TargetIndex));
            hint = $"@{{FORCE_INDEX={TargetIndex}}}";
        }

        string sql = string.Format(reader, hint);

        KvTransaction txA = await BeginSerializableReadWrite(fixture);
        Assert.That((await Run(fixture, sql, txA)).Count, Is.EqualTo(Rows));

        await AssertWriteIsFenced(fixture, writer => fixture.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, fixture.DbName,
            "UPSERT INTO elle_rw_i64_ref (k, target) VALUES (105, 3)", null)),
            "a reference row that would remove a row from the anti join of a Serializable read-write transaction must be held back");

        Assert.That((await Run(fixture, sql, txA)).Count, Is.EqualTo(Rows), "the second read in the same transaction must see the same rows");
        await fixture.Database.Transactions.CommitAsync(txA);
    }

    private const string SingleColumnIndex = "CREATE INDEX {0} ON elle_rw_i64_ref (target)";

    private const string CompositeIndex = "CREATE INDEX {0} ON elle_rw_i64_ref (target, k)";

    private const string UniqueCompositeIndex = "CREATE UNIQUE INDEX {0} ON elle_rw_i64_ref (target, k)";

    [TestCase(null, TestName = "NotExistsRead_Scan_ConcurrentInsertIsFenced")]
    [TestCase(SingleColumnIndex, TestName = "NotExistsRead_IndexLookup_ConcurrentInsertIsFenced")]
    [TestCase(CompositeIndex, TestName = "NotExistsRead_CompositeIndexLookup_ConcurrentInsertIsFenced")]
    [TestCase(UniqueCompositeIndex, TestName = "NotExistsRead_UniqueCompositeIndexLookup_ConcurrentInsertIsFenced")]
    public Task NotExistsRead_ConcurrentInsertIsFenced(string? indexDefinition) => AssertAntiJoinFencesInsert(NotExistsRead, indexDefinition);

    [TestCase(null, TestName = "NotInRead_Scan_ConcurrentInsertIsFenced")]
    [TestCase(SingleColumnIndex, TestName = "NotInRead_IndexLookup_ConcurrentInsertIsFenced")]
    [TestCase(CompositeIndex, TestName = "NotInRead_CompositeIndexLookup_ConcurrentInsertIsFenced")]
    [TestCase(UniqueCompositeIndex, TestName = "NotInRead_UniqueCompositeIndexLookup_ConcurrentInsertIsFenced")]
    public Task NotInRead_ConcurrentInsertIsFenced(string? indexDefinition) => AssertAntiJoinFencesInsert(NotInRead, indexDefinition);
}
