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
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using Kommander.Time;
using NUnit.Framework;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A SELECT on a single node beside a transaction that commits schema changes with rows: what the node
/// records for the readers (the views a pending change set changes, the snapshot floor and the activity
/// counter), and the reads that start inside the commit. The three-node cases are in
/// <c>CamusDB.Cluster.Tests/TestClusterReadsBesideCommittingSchemaChange</c>.
/// </summary>
[TestFixture]
internal sealed class TestReadsBesideCommittingSchemaChange : BaseTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { TransactionalDdlEnabled = true };

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private static async Task ExecuteOutsideAsync(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            ExecuteSQLTicket ticket = new(tx, dbname, sql, null);

            if (sql.StartsWith("INSERT", StringComparison.Ordinal))
                await executor.ExecuteNonSQLQuery(ticket);
            else
                await executor.ExecuteDDLSQL(ticket);

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>Runs one autocommit SELECT in the snapshot <paramref name="tx"/> and renders its rows.</summary>
    private static async Task<string> ReadAsync(CommandExecutor executor, KvTransaction tx, string dbname, string sql, params string[] columns)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

        List<string> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(string.Join("|", columns.Select(column => row.Row[column].Type == ColumnType.Null ? "null" : row.Row[column].LongValue.ToString())));

        return string.Join(";", rows);
    }

    /// <summary>Reads the row of <c>rn</c> and renders the name of its renamed column, that column's value, and <c>m</c>.</summary>
    private static async Task<string> ReadRenamedAsync(CommandExecutor executor, KvTransaction tx, string dbname)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, "SELECT * FROM rn WHERE id = 1", null));

        List<string> rows = [];
        await foreach (QueryResultRow row in cursor)
        {
            string column = row.Row.Keys.Single(key => key.StartsWith('c'));
            rows.Add($"{column}|{row.Row[column].LongValue}|{row.Row["m"].LongValue}");
        }

        return string.Join(";", rows);
    }

    private static async Task<KvTransaction> StageAsync(CommandExecutor executor, DatabaseDescriptor database, string dbname, params string[] statements)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();

        foreach (string sql in statements)
        {
            ExecuteSQLTicket ticket = new(tx, dbname, sql, null);

            if (sql.StartsWith("INSERT", StringComparison.Ordinal) || sql.StartsWith("UPDATE", StringComparison.Ordinal))
                await executor.ExecuteNonSQLQuery(ticket);
            else
                await executor.ExecuteDDLSQL(ticket);
        }

        return tx;
    }

    /// <summary>
    /// A pending change set names the views it changes, the old and the new name of a rename included.
    /// The publish raises the snapshot floor to the commit timestamp of the transaction, and each step
    /// moves the activity counter.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ChangeSet_NamesItsViews_RaisesTheFloorToItsCommit_AndMovesTheCounter()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await ExecuteOutsideAsync(executor, database, dbname, "CREATE TABLE t (id int64 PRIMARY KEY)");
        await ExecuteOutsideAsync(executor, database, dbname, "CREATE VIEW replaced AS SELECT 1 AS l");
        await ExecuteOutsideAsync(executor, database, dbname, "CREATE VIEW renamed AS SELECT 1 AS l");
        await ExecuteOutsideAsync(executor, database, dbname, "CREATE VIEW dropped AS SELECT 1 AS l");
        await ExecuteOutsideAsync(executor, database, dbname, "CREATE VIEW kept AS SELECT 1 AS l");

        KvTransaction tx = await StageAsync(
            executor, database, dbname,
            "CREATE OR REPLACE VIEW replaced AS SELECT 2 AS l",
            "ALTER VIEW renamed RENAME TO renamed_to",
            "DROP VIEW dropped",
            "CREATE VIEW created AS SELECT 3 AS l",
            "INSERT INTO t (id) VALUES (1)");

        long activityBefore = database.ChangeSetActivity;
        HLCTimestamp floorBefore = database.SchemaSnapshotFloor;

        string[]? views = null;
        long activityAtAnnounced = 0;
        HLCTimestamp floorAtRowsCommitted = HLCTimestamp.Zero;

        TransactionSchemaOverlay overlay = (TransactionSchemaOverlay)tx.SchemaChanges!;
        overlay.Committer.TestAtStep = step =>
        {
            if (step == ChangeSetStep.Announced)
            {
                views = [.. database.SharedSchema.PendingChangeSet!.AffectedViewNames.Order(StringComparer.Ordinal)];
                activityAtAnnounced = database.ChangeSetActivity;
            }
            else if (step == ChangeSetStep.RowsCommitted)
            {
                floorAtRowsCommitted = database.SchemaSnapshotFloor;
            }

            return Task.CompletedTask;
        };

        await database.Transactions.CommitAsync(tx).WaitAsync(Limit);

        CollectionAssert.AreEqual(new[] { "created", "dropped", "renamed", "renamed_to", "replaced" }, views);
        Assert.Greater(activityAtAnnounced, activityBefore, "the announcement moves the counter");
        Assert.Greater(database.ChangeSetActivity, activityAtAnnounced, "the publish moves the counter");

        Assert.AreEqual(floorBefore, floorAtRowsCommitted, "the floor stays until the publish");
        Assert.IsFalse(tx.CommitTimestamp.IsNull());
        Assert.AreEqual(tx.CommitTimestamp, database.SchemaSnapshotFloor, "the publish carries the commit timestamp of the transaction");

        // A snapshot this node takes now is above the commit.
        KvTransaction later = database.Transactions.BeginReadOnly();
        Assert.IsTrue(later.ReadTimestamp > tx.CommitTimestamp);
    }

    /// <summary>
    /// A pending change set names the relations it changes under every name they have before and after
    /// it: an altered table, each name of two renames, a created and a dropped table, the parent of a new
    /// foreign key, and its views.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ChangeSet_NamesTheRelationsItChanges()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        foreach (string sql in new[]
        {
            "CREATE TABLE altered (id int64 PRIMARY KEY, c0 int64)",
            "CREATE TABLE moved (id int64 PRIMARY KEY)",
            "CREATE TABLE dropped (id int64 PRIMARY KEY)",
            "CREATE TABLE parent (id int64 PRIMARY KEY)",
            "CREATE TABLE untouched (id int64 PRIMARY KEY)",
            "CREATE VIEW seen AS SELECT 1 AS l",
        })
            await ExecuteOutsideAsync(executor, database, dbname, sql);

        KvTransaction tx = await StageAsync(
            executor, database, dbname,
            "ALTER TABLE altered RENAME COLUMN c0 TO c1",
            "ALTER TABLE moved RENAME TO moved_mid",
            "ALTER TABLE moved_mid RENAME TO moved_to",
            "DROP TABLE dropped",
            "CREATE TABLE created (id int64 PRIMARY KEY, p int64, FOREIGN KEY (p) REFERENCES parent (id))",
            "CREATE OR REPLACE VIEW seen AS SELECT 2 AS l",
            "INSERT INTO created (id) VALUES (1)");

        string[]? relations = null;

        TransactionSchemaOverlay overlay = (TransactionSchemaOverlay)tx.SchemaChanges!;
        overlay.Committer.TestAtStep = step =>
        {
            if (step == ChangeSetStep.Announced)
                relations = [.. database.SharedSchema.PendingChangeSet!.AffectedRelationNames!.Order(StringComparer.Ordinal)];

            return Task.CompletedTask;
        };

        await database.Transactions.CommitAsync(tx).WaitAsync(Limit);

        CollectionAssert.AreEqual(
            new[] { "altered", "created", "dropped", "moved", "moved_mid", "moved_to", "parent", "seen" }, relations);
    }

    /// <summary>
    /// The schema pins of a group are removed together with the pins of later groups, and the pins of
    /// earlier groups stay. A removed pin no longer refuses the same table at another version.
    /// </summary>
    [Test]
    public void SchemaPinsOfADroppedAttempt_AreRemoved_AndEarlierPinsStay()
    {
        KvTransaction tx = KvTransaction.CreateSnapshotReadOnly(new HLCTimestamp(1, 1, 0));

        tx.PinSchemaVersion("db/earlier", 5, () => 5);

        int attempt = tx.BeginSchemaPinGroup();
        tx.PinSchemaVersion("db/t", 27, () => 27);

        int nested = tx.BeginSchemaPinGroup();
        tx.PinSchemaVersion("db/u", 3, () => 3);
        Assert.Greater(nested, attempt);

        CamusDBException? refused = Assert.Throws<CamusDBException>(() => tx.PinSchemaVersion("db/t", 28, () => 28));
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused!.Code);

        tx.RemoveSchemaPinsSince(attempt);

        Assert.IsNull(tx.GetPinnedSchemaVersion("db/t"));
        Assert.IsNull(tx.GetPinnedSchemaVersion("db/u"));
        Assert.AreEqual(5, tx.GetPinnedSchemaVersion("db/earlier"));

        tx.BeginSchemaPinGroup();
        tx.PinSchemaVersion("db/t", 28, () => 28);
        Assert.AreEqual(28, tx.GetPinnedSchemaVersion("db/t"));
        Assert.Throws<CamusDBException>(() => tx.PinSchemaVersion("db/earlier", 6, () => 6));
    }

    /// <summary>
    /// The activity log returns the names recorded after a reading, and no answer when a record stands
    /// for every relation or is no longer held.
    /// </summary>
    [Test]
    public void ActivityLog_ReturnsTheNamesSinceAReading_OrNoAnswer()
    {
        ChangeSetActivityLog log = new();
        HashSet<string> names = new(StringComparer.OrdinalIgnoreCase);

        Assert.AreEqual(0, log.Sequence);
        Assert.IsTrue(log.TryCollectSince(0, names));
        Assert.IsEmpty(names);

        log.Add(new HashSet<string> { "a" });
        long afterFirst = log.Sequence;
        log.Add(new HashSet<string> { "b", "c" });

        Assert.IsTrue(log.TryCollectSince(afterFirst, names));
        CollectionAssert.AreEquivalent(new[] { "b", "c" }, names);

        names.Clear();
        Assert.IsTrue(log.TryCollectSince(0, names));
        CollectionAssert.AreEquivalent(new[] { "a", "b", "c" }, names);

        // A record that stands for every relation.
        long beforeAll = log.Sequence;
        log.Add(relationNames: null);
        Assert.IsFalse(log.TryCollectSince(beforeAll, names));
        Assert.IsTrue(log.TryCollectSince(log.Sequence, names));

        // Records the log no longer holds.
        long old = log.Sequence;
        for (int i = 0; i <= ChangeSetActivityLog.Capacity; i++)
            log.Add(new HashSet<string> { "d" });

        Assert.IsFalse(log.TryCollectSince(old, names));

        names.Clear();
        Assert.IsTrue(log.TryCollectSince(log.Sequence - ChangeSetActivityLog.Capacity, names));
        CollectionAssert.AreEquivalent(new[] { "d" }, names);
    }

    /// <summary>
    /// A transaction changes the schema of a table, writes a row and commits while a read is binding its
    /// view. When the table is one the read uses, the read starts again and returns the state after the
    /// transaction. When it is another table, the read is not made again.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ReadStartsAgain_OnlyForAChangeSetOfARelationItReads([Values] bool changesTheTableOfTheRead)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        foreach (string sql in new[]
        {
            "CREATE TABLE a (id int64 PRIMARY KEY)",
            "INSERT INTO a (id) VALUES (1)",
            "CREATE TABLE other (id int64 PRIMARY KEY)",
            "CREATE VIEW va AS SELECT id FROM a",
        })
            await ExecuteOutsideAsync(executor, database, dbname, sql);

        string changed = changesTheTableOfTheRead ? "a" : "other";
        int expansions = 0;
        Exception? failure = null;

        // Runs inside the attempt of the read, after it took its snapshot and before it binds a table.
        ViewExpander.AfterResolveForTesting = view =>
        {
            if (view != "va" || ++expansions > 1)
                return;

            try
            {
                KvTransaction tx = StageAsync(
                    executor, database, dbname,
                    $"ALTER TABLE {changed} ADD COLUMN extra int64",
                    $"INSERT INTO {changed} (id) VALUES (2)").GetAwaiter().GetResult();

                database.Transactions.CommitAsync(tx).WaitAsync(Limit).GetAwaiter().GetResult();
            }
            catch (Exception ex)
            {
                failure = ex;
            }
        };

        string rows;
        try
        {
            rows = await ReadAsync(executor, database.Transactions.BeginReadOnly(), dbname, "SELECT id FROM va ORDER BY id", "id");
        }
        finally
        {
            ViewExpander.AfterResolveForTesting = null;
        }

        Assert.IsNull(failure, failure?.ToString());

        if (changesTheTableOfTheRead)
        {
            Assert.AreEqual(2, expansions, "the read was made again");
            Assert.AreEqual("1;2", rows, "the second attempt reads at a snapshot that shows the transaction's row");
        }
        else
        {
            Assert.AreEqual(1, expansions, "the read was not made again");
            Assert.AreEqual("1", rows);
        }
    }

    /// <summary>
    /// An autocommit read takes its snapshot, and then a transaction renames a column, updates the row and
    /// commits. The read binds the published schema, so its snapshot moves to the commit and it reads the
    /// updated row.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task SnapshotFromBeforeTheCommit_MovesToTheCommit_WhenTheReadBindsThePublishedSchema()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await ExecuteOutsideAsync(executor, database, dbname, "CREATE TABLE rn (id int64 PRIMARY KEY, c0 int64)");
        await ExecuteOutsideAsync(executor, database, dbname, "INSERT INTO rn (id, c0) VALUES (1, 0)");

        KvTransaction snapshot = database.Transactions.BeginReadOnly();
        HLCTimestamp taken = snapshot.ReadTimestamp;

        KvTransaction tx = await StageAsync(
            executor, database, dbname,
            "ALTER TABLE rn RENAME COLUMN c0 TO c1",
            "UPDATE rn SET c1 = 1 WHERE id = 1");

        await database.Transactions.CommitAsync(tx).WaitAsync(Limit);

        Assert.IsTrue(taken < tx.CommitTimestamp, "the snapshot is from before the commit");
        Assert.AreEqual("1", await ReadAsync(executor, snapshot, dbname, "SELECT c1 FROM rn WHERE id = 1", "c1"));
        Assert.IsTrue(snapshot.ReadTimestamp >= tx.CommitTimestamp, "the statement moved its snapshot to the commit");
    }

    /// <summary>
    /// A snapshot that a statement must keep does not move: the second statement of a snapshot, and a
    /// snapshot that the server did not pick for one statement.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task SnapshotThatIsNotOfOneStatement_DoesNotMove()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await ExecuteOutsideAsync(executor, database, dbname, "CREATE TABLE rn (id int64 PRIMARY KEY, c0 int64)");
        await ExecuteOutsideAsync(executor, database, dbname, "INSERT INTO rn (id, c0) VALUES (1, 0)");
        await ExecuteOutsideAsync(executor, database, dbname, "CREATE TABLE other (id int64 PRIMARY KEY)");

        KvTransaction used = database.Transactions.BeginReadOnly();
        Assert.AreEqual("", await ReadAsync(executor, used, dbname, "SELECT id FROM other", "id"));
        HLCTimestamp usedAt = used.ReadTimestamp;

        KvTransaction pinned = KvTransaction.CreateSnapshotReadOnly(database.Transactions.BeginReadOnly().ReadTimestamp);
        HLCTimestamp pinnedAt = pinned.ReadTimestamp;

        KvTransaction tx = await StageAsync(
            executor, database, dbname,
            "ALTER TABLE rn RENAME COLUMN c0 TO c1",
            "UPDATE rn SET c1 = 1 WHERE id = 1");

        await database.Transactions.CommitAsync(tx).WaitAsync(Limit);

        await ReadAsync(executor, used, dbname, "SELECT c1 FROM rn WHERE id = 1", "c1");
        await ReadAsync(executor, pinned, dbname, "SELECT c1 FROM rn WHERE id = 1", "c1");

        Assert.AreEqual(usedAt, used.ReadTimestamp, "a snapshot that an earlier statement read at stays");
        Assert.AreEqual(pinnedAt, pinned.ReadTimestamp, "a snapshot the server did not pick for one statement stays");
    }

    /// <summary>
    /// Reads that start while the commit stands between its steps, on the node that commits. Each must
    /// return the state before the transaction or the state after it.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ReadThatStartsInsideTheCommit_SeesTheTransactionWholeOrNotAtAll(
        [Values(nameof(ChangeSetStep.Announced), nameof(ChangeSetStep.RowsCommitted))] string at)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        foreach (string sql in new[]
        {
            "CREATE TABLE rn (id int64 PRIMARY KEY, c0 int64, m int64)",
            "INSERT INTO rn (id, c0, m) VALUES (1, 0, 0)",
            "CREATE TABLE sw (id int64 PRIMARY KEY, gen int64)",
            "INSERT INTO sw (id, gen) VALUES (1, 0), (2, 0), (3, 0)",
            "CREATE TABLE cv_rows (id int64 PRIMARY KEY)",
            "INSERT INTO cv_rows (id) VALUES (1)",
            "CREATE VIEW cv AS SELECT 1 AS l",
        })
            await ExecuteOutsideAsync(executor, database, dbname, sql);

        KvTransaction tx = await StageAsync(
            executor, database, dbname,
            "ALTER TABLE rn RENAME COLUMN c0 TO c1",
            "UPDATE rn SET c1 = 1, m = 1 WHERE id = 1",
            "CREATE TABLE sw_next (id int64 PRIMARY KEY, gen int64)",
            "INSERT INTO sw_next (id, gen) VALUES (1, 1), (2, 1), (3, 1)",
            "DROP TABLE sw",
            "ALTER TABLE sw_next RENAME TO sw",
            "COMMENT ON TABLE cv_rows IS 'generation 2'",
            "CREATE OR REPLACE VIEW cv AS SELECT 2 AS l",
            "INSERT INTO cv_rows (id) VALUES (2)");

        ChangeSetStep step = Enum.Parse<ChangeSetStep>(at);
        TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource goOn = new(TaskCreationOptions.RunContinuationsAsynchronously);

        ((TransactionSchemaOverlay)tx.SchemaChanges!).Committer.TestAtStep = async now =>
        {
            if (now != step)
                return;

            reached.TrySetResult();
            await goOn.Task;
        };

        Task commit = database.Transactions.CommitAsync(tx);

        try
        {
            await reached.Task.WaitAsync(Limit);

            Task<string> swap = ReadAsync(executor, database.Transactions.BeginReadOnly(), dbname, "SELECT gen, COUNT(*) AS n FROM sw GROUP BY gen", "gen", "n");
            Task<string> kept = ReadAsync(
                executor, database.Transactions.BeginReadOnly(), dbname,
                "WITH s AS MATERIALIZED (SELECT gen FROM sw) SELECT gen, COUNT(*) AS n FROM s GROUP BY gen", "gen", "n");
            Task<string> view = ReadAsync(executor, database.Transactions.BeginReadOnly(), dbname, "SELECT l, (SELECT COUNT(*) FROM cv_rows) AS n FROM cv", "l", "n");
            Task<string> rename = ReadRenamedAsync(executor, database.Transactions.BeginReadOnly(), dbname);

            await Task.Delay(300);

            goOn.TrySetResult();
            await commit.WaitAsync(Limit);

            Assert.That(await swap.WaitAsync(Limit), Is.EqualTo("0|3").Or.EqualTo("1|3"), "swap");
            Assert.That(await kept.WaitAsync(Limit), Is.EqualTo("0|3").Or.EqualTo("1|3"), "swap through a CTE that keeps its rows");
            Assert.That(await view.WaitAsync(Limit), Is.EqualTo("1|1").Or.EqualTo("2|2"), "view");
            Assert.That(await rename.WaitAsync(Limit), Is.EqualTo("c0|0|0").Or.EqualTo("c1|1|1"), "rename: column name, its value, m");
        }
        finally
        {
            goOn.TrySetResult();
        }

        Assert.AreEqual("1|3", await ReadAsync(executor, database.Transactions.BeginReadOnly(), dbname, "SELECT gen, COUNT(*) AS n FROM sw GROUP BY gen", "gen", "n"));
        Assert.AreEqual("2|2", await ReadAsync(executor, database.Transactions.BeginReadOnly(), dbname, "SELECT l, (SELECT COUNT(*) FROM cv_rows) AS n FROM cv", "l", "n"));
    }
}
