
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

using Kommander.Time;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Tests for Task 8 — session read-your-writes via causal token.
///
/// The causal token is an HLCTimestamp returned by every committed write/read.
/// When supplied on a subsequent read request, the server mints a snapshot T >= token,
/// guaranteeing the reader observes any write that produced that token — same-node
/// causality without TrueTime.
/// </summary>
[TestFixture]
// Serial: shares one embedded Kahuna node across the fixture, so concurrent fixtures would
// interleave transactions and database names on the same node.
[NonParallelizable]
public sealed class TestSerializableCausalToken : SharedNodeBaseTest
{
    /// <summary>Engine whose transactions default to Serializable, as the causal-token tests require.</summary>
    private CamusDBOptions SerializableByDefault =>
        Options with { DefaultIsolationLevel = CamusIsolationLevel.Serializable };

    private async Task<(string dbname, DatabaseDescriptor db, CommandExecutor executor)> SetupDbAsync(
        CamusDBOptions? options = null)
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await CreateDatabase(options ?? Options);

        KvTransaction tx = await db.Transactions.BeginAsync();
        await executor.CreateTable(new CreateTableTicket(
            databaseName: dbname,
            tableName: "accounts",
            columns: new ColumnInfo[]
            {
                new("id",      ColumnType.Id),
                new("balance", ColumnType.Integer64),
            },
            constraints: new ConstraintInfo[]
            {
                new(ConstraintType.PrimaryKey, "pk_accounts", new ColumnIndexInfo[] { new("id", OrderType.Ascending) })
            },
            ifNotExists: false));
        await db.Transactions.CommitAsync(tx);

        return (dbname, db, executor);
    }

    private static async Task<(string id, HLCTimestamp token)> InsertAccount(
        string dbname, DatabaseDescriptor db, CommandExecutor executor, long balance)
    {
        string id = ObjectIdGenerator.Generate().ToString();
        KvTransaction tx = await db.Transactions.BeginAsync();
        InsertTicket ticket = new(
            txnState: tx,
            databaseName: dbname,
            tableName: "accounts",
            values: new List<Dictionary<string, ColumnValue>>
            {
                new() { ["id"] = new(ColumnType.Id, id), ["balance"] = new(ColumnType.Integer64, balance) }
            }
        );
        await executor.Insert(ticket);
        return (id, await db.Transactions.CommitAsync(tx));
    }

    private static async Task<(long balance, HLCTimestamp token)> ReadBalance(
        string dbname, DatabaseDescriptor db, CommandExecutor executor, string id, HLCTimestamp? causalToken = null)
    {
        KvTransaction tx = db.Transactions.BeginReadOnly(causalToken);
        QueryTicket ticket = new(
            txnState: tx,
            databaseName: dbname,
            tableName: "accounts",
            index: null, projection: null, where: null, filters: null, orderBy: null,
            limit: null, offset: null, parameters: null
        );
        List<IReadOnlyDictionary<string, ColumnValue>> rows = [];
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.Query(ticket);
        await foreach (QueryResultRow row in cursor)
            rows.Add(row.Row);
        HLCTimestamp token = await db.Transactions.CommitAsync(tx);
        long bal = -1;
        foreach (IReadOnlyDictionary<string, ColumnValue> row in rows)
        {
            if (row["id"].StrValue == id)
            {
                bal = row["balance"].LongValue;
                break;
            }
        }
        return (bal, token);
    }

    // ── tests ─────────────────────────────────────────────────────────────────

    /// CommitAsync returns a non-zero causal token after a successful write.
    [Test]
    public async Task CommitAsync_ReturnsNonZeroToken()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await SetupDbAsync();
        (_, HLCTimestamp token) = await InsertAccount(dbname, db, executor, 100);
        Assert.That(token, Is.Not.EqualTo(HLCTimestamp.Zero), "commit must return a non-zero causal token");
        Assert.That(token.L, Is.GreaterThan(0), "token L (physical time) must be positive");
    }

    /// A read with no token succeeds and returns a non-zero token.
    [Test]
    public async Task Read_WithoutToken_ReturnsToken()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await SetupDbAsync();
        (string id, _) = await InsertAccount(dbname, db, executor, 200);
        (_, HLCTimestamp token) = await ReadBalance(dbname, db, executor, id);
        Assert.That(token, Is.Not.EqualTo(HLCTimestamp.Zero), "read must return a non-zero causal token");
    }

    /// The causal token from a write, when supplied on a subsequent read, produces a snapshot
    /// T >= the write token, so the read always observes the write.
    [Test]
    public async Task ReadWithToken_ObservesWrite()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await SetupDbAsync();
        (string id, HLCTimestamp writeToken) = await InsertAccount(dbname, db, executor, 300);
        (long balance, _) = await ReadBalance(dbname, db, executor, id, causalToken: writeToken);
        Assert.That(balance, Is.EqualTo(300), "read with causal token must observe the preceding write");
    }

    /// Same-node reads without a token still observe same-node writes.
    [Test]
    public async Task ReadWithoutToken_AfterWrite_StillObservesWrite_OnSameNode()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await SetupDbAsync();
        (string id, _) = await InsertAccount(dbname, db, executor, 400);
        (long balance, _) = await ReadBalance(dbname, db, executor, id);
        Assert.That(balance, Is.EqualTo(400), "same-node read without token observes same-node write");
    }

    /// Tokens from successive writes on the same node are monotonically non-decreasing.
    [Test]
    public async Task CommitTokens_AreMonotonicallyIncreasing()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await SetupDbAsync();
        (_, HLCTimestamp t1) = await InsertAccount(dbname, db, executor, 500);
        (_, HLCTimestamp t2) = await InsertAccount(dbname, db, executor, 501);
        Assert.That(t2.CompareTo(t1), Is.GreaterThanOrEqualTo(0),
            "second commit token must be >= first commit token (HLC monotonicity)");
    }

    /// BeginReadOnly with a causal token mints a snapshot T >= that token (Serializable mode).
    [Test]
    public async Task ReadSnapshot_IsAtLeastCausalToken()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await SetupDbAsync(SerializableByDefault);
        (_, HLCTimestamp writeToken) = await InsertAccount(dbname, db, executor, 600);

        KvTransaction tx = db.Transactions.BeginReadOnly(writeToken);
        Assert.That(tx.ReadTimestamp.CompareTo(writeToken), Is.GreaterThanOrEqualTo(0),
            "snapshot ReadTimestamp must be >= the supplied causal token");
        await db.Transactions.CommitAsync(tx);
    }

    /// The causal token returned by a serializable read is >= the token that was supplied to it.
    [Test]
    public async Task ReadToken_IsAtLeastInputToken()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await SetupDbAsync(SerializableByDefault);
        (string id, HLCTimestamp writeToken) = await InsertAccount(dbname, db, executor, 700);

        (_, HLCTimestamp readToken) = await ReadBalance(dbname, db, executor, id, causalToken: writeToken);
        Assert.That(readToken.CompareTo(writeToken), Is.GreaterThanOrEqualTo(0),
            "token returned from a read must be >= the token supplied to that read");
    }

    /// An explicit Serializable read-only transaction whose token is later than its session id reads at one
    /// snapshot above the token. It sees the commit of the token, and it keeps that view when a later commit
    /// changes the row.
    [Test]
    public async Task ExplicitSerializableReadOnly_ReadsOneSnapshotAboveItsToken()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await SetupDbAsync();
        (string id, HLCTimestamp writeToken) = await InsertAccount(dbname, db, executor, 800);

        // The token of a commit on a node whose clock is two seconds ahead. The gateway has a clock of its own, as
        // when another node leads the partition of the session: the token moves the clock of the gateway and not
        // the clock that mints the session id.
        using HybridLogicalClock gatewayClock = new();
        using KvTransactionsManager gateway = new(
            db.Kahuna.Kahuna, Options, new NodeClock(gatewayClock, nodeId: 2, db.Kahuna.Raft.Configuration.MaxClockOffset));

        KvTransaction reader = await gateway.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly, causalToken: writeToken + 2_000);
        Assert.That(reader.ReadTimestamp > writeToken + 2_000, Is.True);
        Assert.That(reader.TransactionId < reader.ReadTimestamp, Is.True, "the session id must be behind the token in this test");

        Assert.That(await BalanceInAsync(reader), Is.EqualTo(800));

        KvTransaction writer = await db.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, dbname, "UPDATE accounts SET balance = 801 WHERE balance = 800", null));
        await db.Transactions.CommitAsync(writer);
        Assert.That(writer.CommitTimestamp > reader.ReadTimestamp, Is.True, "the read must hold later commits above its snapshot");

        Assert.That(await BalanceInAsync(reader), Is.EqualTo(800), "the snapshot must not move");
        await gateway.CommitAsync(reader);

        Assert.That((await ReadBalance(dbname, db, executor, id)).balance, Is.EqualTo(801));

        async Task<long> BalanceInAsync(KvTransaction tx)
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, dbname, "SELECT balance FROM accounts", null));
            long balance = -1;
            await foreach (QueryResultRow row in cursor)
                balance = row.Row["balance"].LongValue;
            return balance;
        }
    }

    /// When this node leads the partition of the session too, the token moves the one clock before the session
    /// starts, so the session id is above the token and is the snapshot.
    [Test]
    public async Task ExplicitSerializableReadOnly_OnTheNodeOfItsSession_ReadsAtItsSessionId()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor executor) = await SetupDbAsync();
        (_, HLCTimestamp writeToken) = await InsertAccount(dbname, db, executor, 900);

        KvTransaction reader = await db.Transactions.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly, causalToken: writeToken + 2_000);

        Assert.That(reader.TransactionId > writeToken + 2_000, Is.True);
        Assert.That(reader.ReadTimestamp, Is.EqualTo(reader.TransactionId));
        await db.Transactions.CommitAsync(reader);
    }
}
