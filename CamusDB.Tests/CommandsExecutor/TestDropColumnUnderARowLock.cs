/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using Kahuna;
using Kahuna.Server.Communication.Internode;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Discovery;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// An <c>ALTER TABLE … DROP COLUMN</c> outside a transaction while another transaction holds a row lock on the
/// table. A column with an id is dropped without a row rewrite, so the drop takes no row lock and succeeds. A
/// column with no id has its rows rewritten before the schema change, so a row lock fails the statement with the
/// column still in place, and a retry is safe.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestDropColumnUnderARowLock : BaseTest
{
    private static Task Ddl(CommandExecutor executor, KvTransaction tx, string dbname, string sql) =>
        executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));

    private static Task Write(CommandExecutor executor, KvTransaction tx, string dbname, string sql) =>
        executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

    /// <summary>Runs one statement outside an explicit transaction.</summary>
    private static async Task AutocommitAsync(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql, bool ddl)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            if (ddl)
                await Ddl(executor, tx, dbname, sql);
            else
                await Write(executor, tx, dbname, sql);

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<Dictionary<string, ColumnValue>>> SelectAsync(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

            List<Dictionary<string, ColumnValue>> rows = [];
            await foreach (QueryResultRow row in cursor)
                rows.Add(new Dictionary<string, ColumnValue>(row.Row, StringComparer.OrdinalIgnoreCase));

            await database.Transactions.CommitAsync(tx);
            return rows;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>Session A of the repro: an explicit transaction whose UPDATE holds the lock of the row with id 1.</summary>
    private static async Task<KvTransaction> LockRowOneAsync(CommandExecutor executor, DatabaseDescriptor database, string dbname)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        await Write(executor, tx, dbname, "UPDATE items SET kind = 'sword' WHERE kind = 'sword'");
        return tx;
    }

    private static async Task<int> CountKeysAsync(DatabaseDescriptor database, string keySpace)
    {
        int count = 0;

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in database.Kahuna.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, keySpace, null, true, null, true, 1000,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None))
        {
            if (key.StartsWith(keySpace + "/", StringComparison.Ordinal) && entry.Value is not null)
                count++;
        }

        return count;
    }

    /// <summary>The schema version each stored row of a table was written under, read from the raw row keys.</summary>
    private static async Task<List<int>> StoredRowVersionsAsync(DatabaseDescriptor database, string storageId)
    {
        string rowSpace = KvKeyBuilder.RowSpaceOf(database.Id, storageId);
        List<int> versions = [];

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in database.Kahuna.Kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, rowSpace, null, true, null, true, 1000,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None))
        {
            // The stored value starts with a one-byte envelope, then the version word of the row payload.
            if (key.StartsWith(rowSpace + "/", StringComparison.Ordinal) && entry.Value is { Length: > 5 } value)
                versions.Add(RowStorageForms.StoredVersion(System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(value.AsSpan(1))));
        }

        return versions;
    }

    /// <summary>
    /// Test-only: publishes a new layout of <paramref name="tableName"/> in which column <paramref name="columnName"/>
    /// has no id, as a column of a table stored before column ids existed. A stored row matches such a column by
    /// name. Nothing is persisted, so the table must not be reopened afterwards.
    /// </summary>
    private static void RemoveColumnId(DatabaseDescriptor database, string tableName, string columnName)
    {
        TableSchema table = database.Schema.Tables[tableName];

        List<TableColumnSchema> columns = table.Columns!
            .Select(c => !string.Equals(c.Name, columnName, StringComparison.OrdinalIgnoreCase) ? c : new TableColumnSchema(
                id: null!,
                name: c.Name,
                type: c.Type,
                notNull: c.NotNull,
                defaultValue: c.DefaultValue,
                state: c.State,
                maxLength: c.MaxLength,
                arrayElementType: c.ArrayElementType,
                defaultFunction: c.DefaultFunction,
                notNullConstraintName: c.NotNullConstraintName,
                comment: c.Comment,
                storage: c.Storage,
                defaultSequenceId: c.DefaultSequenceId,
                identityAlways: c.IdentityAlways,
                integerBits: c.IntegerBits,
                usingExpression: c.UsingExpression))
            .ToList();

        table.PublishLayout(table.Version + 1, columns);
        table.AppendSchemaHistory(new TableSchemaHistory { Version = table.Version, Columns = columns });

        Assert.That(table.Columns!.Single(c => c.Name == columnName).Id, Is.Null);
    }

    [Test]
    public async Task ADropOfAColumnWithAnId_WhileAnotherTransactionHoldsARowLock_SucceedsAndRewritesNoRow()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await AutocommitAsync(executor, database, dbname, "CREATE TABLE items (id INT64 PRIMARY KEY NOT NULL, kind STRING)", ddl: true);
        await AutocommitAsync(executor, database, dbname, "INSERT INTO items (id, kind) VALUES (1, 'sword'), (2, 'bow')", ddl: false);
        await AutocommitAsync(executor, database, dbname, "ALTER TABLE items ADD COLUMN q1 INT64 NOT NULL DEFAULT (1)", ddl: true);

        string storageId = database.Schema.Tables["items"].EffectiveStorageId;
        List<int> versionsBefore = await StoredRowVersionsAsync(database, storageId);
        int tableVersionBefore = database.Schema.Tables["items"].Version;

        KvTransaction sessionA = await LockRowOneAsync(executor, database, dbname);
        try
        {
            await AutocommitAsync(executor, database, dbname, "ALTER TABLE items DROP COLUMN q1", ddl: true);

            Assert.Greater(database.Schema.Tables["items"].Version, tableVersionBefore);
            Assert.IsFalse(database.Schema.Tables["items"].Columns!.Exists(c => c.Name == "q1"), "the column is gone");

            CamusDBException again = Assert.ThrowsAsync<CamusDBException>(() =>
                AutocommitAsync(executor, database, dbname, "ALTER TABLE items DROP COLUMN q1", ddl: true))!;
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, again.Code, "a second drop finds no column");

            // Session A planned its UPDATE under the old schema, so its commit is refused and its work rolled back:
            // a retry of session A is safe.
            CamusDBException fenced = Assert.ThrowsAsync<CamusDBException>(async () => await database.Transactions.CommitAsync(sessionA))!;
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, fenced.Code);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(sessionA);
        }

        List<Dictionary<string, ColumnValue>> rows = await SelectAsync(executor, database, dbname, "SELECT * FROM items");
        Assert.AreEqual(2, rows.Count);
        Assert.IsFalse(rows.Exists(row => row.ContainsKey("q1")), "no reader sees the dropped column");

        CollectionAssert.AreEquivalent(versionsBefore, await StoredRowVersionsAsync(database, storageId),
            "every row keeps the layout it was written under");

        // A new column with the same name has a new id: the old rows read NULL for it, never the dropped value.
        await AutocommitAsync(executor, database, dbname, "ALTER TABLE items ADD COLUMN q1 INT64", ddl: true);
        Assert.IsTrue((await SelectAsync(executor, database, dbname, "SELECT id, q1 FROM items"))
            .TrueForAll(row => row["q1"].Type == ColumnType.Null));
    }

    [Test]
    public async Task ADropOfAColumnWithAnId_KeepsItsOutOfLineValueUntilTheRowChanges()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(
            Options with { LargeValueThresholdBytes = 64, LargeValueCompressionEnabled = false });

        await AutocommitAsync(executor, database, dbname, "CREATE TABLE docs (id int64 PRIMARY KEY, title string, body string)", ddl: true);

        string body = new('b', 500);
        await AutocommitAsync(executor, database, dbname,
            $"INSERT INTO docs (id, title, body) VALUES (1, 't1', '{body}'), (2, 't2', '{body}')", ddl: false);

        string valueSpace = KvKeyBuilder.LargeValueSpaceOf(database.Id, database.Schema.Tables["docs"].EffectiveStorageId);
        Assert.AreEqual(2, await CountKeysAsync(database, valueSpace), "each body is stored out of line");

        await AutocommitAsync(executor, database, dbname, "ALTER TABLE docs DROP COLUMN body", ddl: true);

        Assert.AreEqual(2, await CountKeysAsync(database, valueSpace), "the dropped values stay until their rows change");

        await AutocommitAsync(executor, database, dbname, "UPDATE docs SET title = 'changed' WHERE id = 1", ddl: false);
        Assert.AreEqual(1, await CountKeysAsync(database, valueSpace), "an update removes the value of the dropped column");

        await AutocommitAsync(executor, database, dbname, "DELETE FROM docs WHERE id = 2", ddl: false);
        Assert.AreEqual(0, await CountKeysAsync(database, valueSpace), "a delete removes it too");

        List<Dictionary<string, ColumnValue>> rows = await SelectAsync(executor, database, dbname, "SELECT * FROM docs");
        Assert.AreEqual(1, rows.Count);
        Assert.AreEqual("changed", rows[0]["title"].StrValue);
        Assert.IsFalse(rows[0].ContainsKey("body"));
    }

    [Test]
    public async Task ADropOfAColumnWithNoId_UnderARowLock_FailsWithTheColumnInPlace_AndARetryRemovesItsValues()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await AutocommitAsync(executor, database, dbname, "CREATE TABLE items (id INT64 PRIMARY KEY NOT NULL, kind STRING, q1 INT64)", ddl: true);
        RemoveColumnId(database, "items", "q1");
        await AutocommitAsync(executor, database, dbname, "INSERT INTO items (id, kind, q1) VALUES (1, 'sword', 7), (2, 'bow', 8)", ddl: false);

        int tableVersionBefore = database.Schema.Tables["items"].Version;

        KvTransaction sessionA = await LockRowOneAsync(executor, database, dbname);
        try
        {
            CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(() =>
                AutocommitAsync(executor, database, dbname, "ALTER TABLE items DROP COLUMN q1", ddl: true))!;
            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused.Code);

            Assert.AreEqual(tableVersionBefore, database.Schema.Tables["items"].Version, "the schema did not change");
            Assert.IsTrue(database.Schema.Tables["items"].Columns!.Exists(c => c.Name == "q1"), "the column is still in place");
        }
        finally
        {
            await database.Transactions.RollbackAsync(sessionA);
        }

        List<Dictionary<string, ColumnValue>> kept = await SelectAsync(executor, database, dbname, "SELECT id, q1 FROM items ORDER BY id");
        CollectionAssert.AreEqual(new long[] { 7, 8 }, kept.Select(row => row["q1"].LongValue), "the failed drop changed no row");

        // The retry rewrites every row without the value, so a later column of the same name, which a stored row
        // of the old layout matches by name, reads NULL.
        await AutocommitAsync(executor, database, dbname, "ALTER TABLE items DROP COLUMN q1", ddl: true);
        Assert.IsFalse(database.Schema.Tables["items"].Columns!.Exists(c => c.Name == "q1"));

        await AutocommitAsync(executor, database, dbname, "ALTER TABLE items ADD COLUMN q1 INT64", ddl: true);
        List<Dictionary<string, ColumnValue>> rows = await SelectAsync(executor, database, dbname, "SELECT id, kind, q1 FROM items ORDER BY id");
        Assert.AreEqual(2, rows.Count);
        Assert.IsTrue(rows.TrueForAll(row => row["q1"].Type == ColumnType.Null), "no dropped value comes back");
        CollectionAssert.AreEqual(new[] { "sword", "bow" }, rows.Select(row => row["kind"].StrValue), "the other columns keep their values");
    }
}

/// <summary>
/// The autocommit <c>DROP COLUMN</c> under a row lock on a three-node in-process cluster, run from a node that is
/// not the schema leader: the statement goes to the leader, and the row lock is held by a transaction on the third
/// node.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestDropColumnUnderARowLockCluster
{
    private static readonly ILogger<ICamusDB> Logger = NullLogger<ICamusDB>.Instance;

    private static int nextPortBase = 8700;

    private EmbeddedKahuna[] nodes = [];

    private CommandExecutor[] executors = [];

    private DatabaseRegistry? registry;

    [SetUp]
    public async Task StartClusterAsync()
    {
        CamusDBOptions options = CamusDBOptions.Default;

        InMemoryCommunication raft = new();
        MemoryInterNodeCommmunication interNode = new();

        int portBase = Interlocked.Add(ref nextPortBase, 10);
        int[] ports = [portBase + 1, portBase + 2, portBase + 3];

        nodes = new EmbeddedKahuna[3];
        for (int i = 0; i < 3; i++)
        {
            List<RaftNode> peers = ports.Where((_, j) => j != i).Select(p => new RaftNode($"localhost:{p}")).ToList();
            nodes[i] = new EmbeddedKahuna(
                new EmbeddedKahunaOptions
                {
                    ReadIOThreads = 1,
                    WriteIOThreads = 1,
                    NodeName = $"node{i + 1}",
                    NodeId = i + 1,
                    Host = "localhost",
                    Port = ports[i],
                    Storage = "memory",
                    WalStorage = "memory",
                    InitialPartitions = 3,
                }.WithTestNodeDefaults(),
                interNode,
                raft,
                new StaticDiscovery(peers));
        }

        raft.SetNodes(nodes.ToDictionary(n => n.Raft.GetLocalEndpoint(), n => n.Raft));
        interNode.SetNodes(nodes.ToDictionary(n => n.Raft.GetLocalEndpoint(), n => n.Kahuna));

        foreach (EmbeddedKahuna node in nodes)
            await node.Raft.UpdateNodes();

        await Task.WhenAll(nodes.Select(n => n.StartAsync(CancellationToken.None))).WaitAsync(TimeSpan.FromSeconds(10));

        registry = await DatabaseRegistry.OpenAsync(nodes[0], options);

        // Any node may run the DDL of a test. It goes to the schema leader, and the followers' acks go back.
        InProcessClusterNodes members = new();
        InProcessSchemaDdlForwarder schemaTransport = new(members);
        foreach (EmbeddedKahuna node in nodes)
            node.SetSchemaAckForwarder(schemaTransport);

        executors = nodes.Select(node => new CommandExecutor(
            new CommandValidator(options),
            new CatalogsManager(Logger),
            Logger,
            options,
            sharedNode: node,
            registry: registry,
            schemaDdlForwarder: schemaTransport,
            isClusterMode: true)).ToArray();

        for (int i = 0; i < 3; i++)
            members.Register(nodes[i], executors[i]);
    }

    [TearDown]
    public async Task StopClusterAsync()
    {
        foreach (CommandExecutor executor in executors)
            try { await executor.DisposeAsync(); } catch { }

        if (registry is not null)
            try { await registry.DisposeAsync(); } catch { }

        foreach (EmbeddedKahuna node in nodes)
            try { await node.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
    }

    private static async Task AutocommitAsync(CommandExecutor executor, string dbname, string sql, bool ddl)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname).WaitAsync(TimeSpan.FromSeconds(10));
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            ExecuteSQLTicket ticket = new(tx, dbname, sql, null);

            if (ddl)
                await executor.ExecuteDDLSQL(ticket).WaitAsync(TimeSpan.FromSeconds(20));
            else
                await executor.ExecuteNonSQLQuery(ticket).WaitAsync(TimeSpan.FromSeconds(20));

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<Dictionary<string, ColumnValue>>> SelectAsync(CommandExecutor executor, string dbname, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname).WaitAsync(TimeSpan.FromSeconds(10));
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor
                .ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null))
                .WaitAsync(TimeSpan.FromSeconds(20));

            List<Dictionary<string, ColumnValue>> rows = [];
            await foreach (QueryResultRow row in cursor)
                rows.Add(new Dictionary<string, ColumnValue>(row.Row, StringComparer.OrdinalIgnoreCase));

            await database.Transactions.CommitAsync(tx);
            return rows;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private async Task<int> SchemaLeaderIndexAsync(string databaseId)
    {
        int partitionId = nodes[0].SchemaLogPartition(databaseId);
        await nodes[0].Raft.WaitForLeader(partitionId, CancellationToken.None);

        DateTime deadline = DateTime.UtcNow.AddSeconds(5);

        while (DateTime.UtcNow < deadline)
        {
            for (int i = 0; i < nodes.Length; i++)
            {
                if (await nodes[i].AmISchemaLeaderAsync(databaseId, CancellationToken.None))
                    return i;
            }

            await Task.Delay(25);
        }

        throw new AssertionException($"No schema leader found for partition {partitionId}");
    }

    [Test]
    public async Task ADropOfAColumnWithAnId_FromANodeThatIsNotTheSchemaLeader_SucceedsUnderARowLock()
    {
        string dbname = "db" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor created = await executors[0].CreateDatabase(new CreateDatabaseTicket(dbname, ifNotExists: false))
            .WaitAsync(TimeSpan.FromSeconds(15));

        int leader = await SchemaLeaderIndexAsync(created.Id);
        int follower = (leader + 1) % nodes.Length;
        int third = (leader + 2) % nodes.Length;

        CommandExecutor onFollower = executors[follower];

        await AutocommitAsync(onFollower, dbname, "CREATE TABLE items (id INT64 PRIMARY KEY NOT NULL, kind STRING)", ddl: true);
        await AutocommitAsync(onFollower, dbname, "INSERT INTO items (id, kind) VALUES (1, 'sword'), (2, 'bow')", ddl: false);
        await AutocommitAsync(onFollower, dbname, "ALTER TABLE items ADD COLUMN q1 INT64 NOT NULL DEFAULT (1)", ddl: true);

        Assert.That(await nodes[follower].AmISchemaLeaderAsync(created.Id, CancellationToken.None), Is.False,
            "the drop runs on a node that is not the schema leader");

        // Session A, on the third node: its UPDATE holds the lock of row 1.
        DatabaseDescriptor thirdDatabase = await executors[third].OpenDatabase(dbname).WaitAsync(TimeSpan.FromSeconds(10));
        KvTransaction sessionA = await thirdDatabase.Transactions.BeginAsync();
        sessionA.MarkSessionOwned();
        try
        {
            await executors[third].ExecuteNonSQLQuery(new ExecuteSQLTicket(
                sessionA, dbname, "UPDATE items SET kind = 'sword' WHERE kind = 'sword'", null)).WaitAsync(TimeSpan.FromSeconds(20));

            await AutocommitAsync(onFollower, dbname, "ALTER TABLE items DROP COLUMN q1", ddl: true);

            DatabaseDescriptor followerDatabase = await onFollower.OpenDatabase(dbname);
            Assert.IsFalse(followerDatabase.Schema.Tables["items"].Columns!.Exists(c => c.Name == "q1"),
                "the node that ran the drop has the schema without the column when the statement returns");

            CamusDBException again = Assert.ThrowsAsync<CamusDBException>(() =>
                AutocommitAsync(onFollower, dbname, "ALTER TABLE items DROP COLUMN q1", ddl: true))!;
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, again.Code, "a second drop finds no column");
        }
        finally
        {
            await thirdDatabase.Transactions.RollbackIfNotCompletedAsync(sessionA);
        }

        List<Dictionary<string, ColumnValue>> rows = await SelectAsync(onFollower, dbname, "SELECT * FROM items");
        Assert.AreEqual(2, rows.Count);
        Assert.IsFalse(rows.Exists(row => row.ContainsKey("q1")), "the follower reads the table without the column");

        await AutocommitAsync(onFollower, dbname, "ALTER TABLE items ADD COLUMN q1 INT64", ddl: true);
        Assert.IsTrue((await SelectAsync(executors[third], dbname, "SELECT id, q1 FROM items"))
            .TrueForAll(row => row["q1"].Type == ColumnType.Null), "no dropped value comes back on any node");
    }
}
