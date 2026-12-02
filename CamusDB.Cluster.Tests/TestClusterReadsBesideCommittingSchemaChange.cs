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

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// Reads on one node while a transaction on another node commits schema changes together with rows.
/// The commit has two windows in which the shared schema and the rows disagree: after the change set is
/// announced and before the rows commit, and after the rows commit and before the schema is published.
/// A read that starts in either window must return the schema and the rows from before the transaction,
/// or both from after it, as one statement.
///
/// <para>One transaction makes the four changes at once: it renames a table and a column and updates
/// the row, it drops a table and creates it again with new rows and its index, it replaces a table by a
/// new one through a rename, and it replaces a view and inserts a row that the view's reader counts.
/// Each row carries the generation of the transaction that wrote it, so a result names what it saw. The
/// test stops the committing node at a step, starts the reads on a node that neither commits nor leads
/// the schema log, lets them reach the fence, and then lets the commit go on.</para>
/// </summary>
[TestFixture]
public sealed class TestClusterReadsBesideCommittingSchemaChange
{
    private static readonly TimeSpan StatementLimit = TimeSpan.FromSeconds(60);

    private static readonly string[] Seed =
    [
        "CREATE TABLE rn_a (id int64 PRIMARY KEY, c0 int64, m int64)",
        "INSERT INTO rn_a (id, c0, m) VALUES (1, 0, 0)",
        "CREATE TABLE rn_ptr (id int64 PRIMARY KEY, name string, m int64)",
        "INSERT INTO rn_ptr (id, name, m) VALUES (1, 'rn_a', 0)",
        "CREATE TABLE kp (id int64 PRIMARY KEY, c int64 NOT NULL, gen int64 NOT NULL)",
        "CREATE INDEX kp_c ON kp (c)",
        "INSERT INTO kp (id, c, gen) VALUES " + string.Join(", ", Enumerable.Range(1, 20).Select(i => $"({i}, {i}, 0)")),
        "CREATE TABLE sw (id int64 PRIMARY KEY, gen int64)",
        "INSERT INTO sw (id, gen) VALUES " + string.Join(", ", Enumerable.Range(1, 10).Select(i => $"({i}, 0)")),
        "CREATE TABLE cv_rows (id int64 PRIMARY KEY)",
        "INSERT INTO cv_rows (id) VALUES (1)",
        "CREATE VIEW cv AS SELECT ',1' AS l",
    ];

    private static readonly string[] Migration =
    [
        // A rename of the table and of a column, with the row and the pointer updated.
        "COMMENT ON TABLE rn_ptr IS 'generation 1'",
        "ALTER TABLE rn_a RENAME TO rn_mid",
        "ALTER TABLE rn_mid RENAME TO rn_b",
        "ALTER TABLE rn_b RENAME COLUMN c0 TO c1",
        "UPDATE rn_b SET c1 = 1, m = 1 WHERE id = 1",
        "UPDATE rn_ptr SET name = 'rn_b', m = 1 WHERE id = 1",

        // A drop and a create of the same name, with the rows and the index.
        "DROP TABLE kp",
        "CREATE TABLE kp (id int64 PRIMARY KEY, c int64 NOT NULL, gen int64 NOT NULL)",
        "INSERT INTO kp (id, c, gen) VALUES " + string.Join(", ", Enumerable.Range(1, 20).Select(i => $"({i}, {i}, 1)")),
        "CREATE INDEX kp_c ON kp (c)",

        // A new table that takes the name of the old one.
        "CREATE TABLE sw_next (id int64 PRIMARY KEY, gen int64)",
        "INSERT INTO sw_next (id, gen) VALUES " + string.Join(", ", Enumerable.Range(1, 10).Select(i => $"({i}, 1)")),
        "DROP TABLE sw",
        "ALTER TABLE sw_next RENAME TO sw",

        // A view body and a row that its reader counts.
        "COMMENT ON TABLE cv_rows IS 'generation 1'",
        "CREATE OR REPLACE VIEW cv AS SELECT ',1,2' AS l",
        "INSERT INTO cv_rows (id) VALUES (2)",
    ];

    /// <summary>One read: its statement, and what it may return before and after the transaction.</summary>
    private sealed record Probe(string Name, string Sql, string? Before, string? After);

    /// <summary>
    /// The reads. A null result is "the table does not exist", which is the answer of the schema on the
    /// other side of the rename.
    /// </summary>
    private static readonly Probe[] Probes =
    [
        new("rename, new name", "SELECT c1, m, (SELECT m FROM rn_ptr WHERE id = 1) AS pm FROM rn_b WHERE id = 1", null, "1|1|1"),
        new("rename, old name", "SELECT c0, m, (SELECT m FROM rn_ptr WHERE id = 1) AS pm FROM rn_a WHERE id = 1", "0|0|0", null),
        new("recreate",
            "SELECT (SELECT COUNT(*) FROM kp) AS n, (SELECT MIN(gen) FROM kp) AS lo, (SELECT MAX(gen) FROM kp) AS hi, " +
            "(SELECT COUNT(*) FROM kp@{FORCE_INDEX=kp_c} WHERE c >= 0) AS ix",
            "20|0|0|20", "20|1|1|20"),
        new("swap", "SELECT gen, COUNT(*) AS n FROM sw GROUP BY gen", "0|10", "1|10"),

        // The statement keeps the rows of the CTE for its whole run, so a second start must read them again.
        new("swap, kept rows", "WITH s AS MATERIALIZED (SELECT gen FROM sw) SELECT gen, COUNT(*) AS n FROM s GROUP BY gen", "0|10", "1|10"),
        new("view", "SELECT l, (SELECT COUNT(*) FROM cv_rows) AS n FROM cv", ",1|1", ",1,2|2"),
    ];

    private static Task<InProcessSchemaCluster> StartClusterAsync() =>
        InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            partitions: 3,
            wireLeaderForwarder: true,
            options: CamusDBOptions.Default with
            {
                TransactionalDdlEnabled = true,
                TransactionalDdlResolveAfterMs = 30_000,
            });

    /// <summary>Renders the rows of a result as one string per row, columns in the statement's order.</summary>
    private static string Render(List<QueryResultRow> rows, string[] columns) =>
        string.Join(";", rows.Select(row => string.Join("|", columns.Select(column => Text(row.Row[column])))));

    private static string Text(ColumnValue value) => value.Type switch
    {
        ColumnType.Null => "null",
        ColumnType.String => value.StrValue ?? "null",
        _ => value.LongValue.ToString(System.Globalization.CultureInfo.InvariantCulture),
    };

    private static string[] ColumnsOf(Probe probe) => probe.Name switch
    {
        "rename, new name" => ["c1", "m", "pm"],
        "rename, old name" => ["c0", "m", "pm"],
        "recreate" => ["n", "lo", "hi", "ix"],
        "swap" or "swap, kept rows" => ["gen", "n"],
        _ => ["l", "n"],
    };

    /// <summary>
    /// Runs <paramref name="probe"/> as one statement and returns its rendered rows, or null when the
    /// statement's table does not exist. With <paramref name="autocommit"/> it runs as the autocommit
    /// SELECT of a client does: the snapshot is taken first, then the statement runs in it. Otherwise it
    /// is one statement of an explicit Read Committed transaction.
    /// </summary>
    private static async Task<string?> ReadAsync(InProcessSchemaCluster.Node node, string db, Probe probe, bool autocommit)
    {
        KvTransaction tx = autocommit
            ? node.Database!.Transactions.BeginReadOnly()
            : await node.Database!.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted);

        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await node.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, probe.Sql, null));

            List<QueryResultRow> rows = [];
            await foreach (QueryResultRow row in cursor)
                rows.Add(row);

            // A statement that started again inside the engine did not fail, so its transaction goes on.
            tx.ThrowIfRollbackOnly();

            return Render(rows, ColumnsOf(probe));
        }
        catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.TableDoesntExist)
        {
            return null;
        }
        finally
        {
            await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static void AssertWhole(Probe probe, string? result, string when)
    {
        bool before = string.Equals(result, probe.Before, StringComparison.Ordinal);
        bool after = string.Equals(result, probe.After, StringComparison.Ordinal);

        Assert.IsTrue(
            before || after,
            $"{probe.Name}, {when}: the read returned [{result ?? "no such table"}]; it must be the state before the transaction " +
            $"[{probe.Before ?? "no such table"}] or the state after it [{probe.After ?? "no such table"}]");
    }

    /// <summary>
    /// The reads start while the committing node stands at <paramref name="at"/>: with the change set
    /// announced and the rows not committed, or with the rows committed and the schema not published.
    /// </summary>
    [Test]
    public async Task ReadThatStartsInsideTheCommit_SeesTheTransactionWholeOrNotAtAll(
        [Values(nameof(ChangeSetStep.Announced), nameof(ChangeSetStep.RowsCommitted))] string at,
        [Values] bool autocommit)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);

        foreach (string sql in Seed)
            await AutocommitAsync(leader, db, sql, ddl: !sql.StartsWith("INSERT", StringComparison.Ordinal));

        leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        InProcessSchemaCluster.Node[] followers = [.. cluster.Nodes.Where(n => n.Index != leader.Index)];
        InProcessSchemaCluster.Node driver = followers[0];
        InProcessSchemaCluster.Node reader = followers[1];

        // Each table is open on the reader, as on a node that serves the workload.
        foreach (Probe probe in Probes)
            await ReadAsync(reader, db, probe, autocommit);

        ChangeSetStep step = Enum.Parse<ChangeSetStep>(at);

        KvTransaction tx = await BeginSessionAsync(driver);

        foreach (string sql in Migration)
        {
            if (sql.StartsWith("INSERT", StringComparison.Ordinal) || sql.StartsWith("UPDATE", StringComparison.Ordinal))
                await Write(driver, tx, db, sql);
            else
                await Ddl(driver, tx, db, sql);
        }

        TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource goOn = new(TaskCreationOptions.RunContinuationsAsynchronously);

        ((TransactionSchemaOverlay)tx.SchemaChanges!).Committer.TestAtStep = async now =>
        {
            if (now != step)
                return;

            reached.TrySetResult();
            await goOn.Task;
        };

        Task commit = driver.Database!.Transactions.CommitAsync(tx);

        try
        {
            await reached.Task.WaitAsync(StatementLimit);

            Task<string?>[] reads = [.. Probes.Select(probe => ReadAsync(reader, db, probe, autocommit))];

            // Long enough for each read to take its snapshot and reach the fence of the change set.
            await Task.Delay(500);

            goOn.TrySetResult();
            await commit.WaitAsync(StatementLimit);

            for (int i = 0; i < Probes.Length; i++)
                AssertWhole(Probes[i], await reads[i].WaitAsync(StatementLimit), $"started at {at}");
        }
        finally
        {
            goOn.TrySetResult();
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        // After the commit every node reads the new state.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            foreach (Probe probe in Probes)
                Assert.AreEqual(probe.After, await ReadAsync(node, db, probe, autocommit), $"{probe.Name} on node {node.Index} after the commit");
        }
    }

    /// <summary>
    /// An autocommit read takes its snapshot, a transaction then commits its schema changes and rows in
    /// full, and only then does the read bind its tables: the request waited for a worker, or its node
    /// applied the publish between the two. The read must move its snapshot past the commit, because the
    /// schema it binds is the published one.
    /// </summary>
    [Test]
    public async Task ReadWhoseSnapshotIsOlderThanTheCommit_ReadsThePublishedSchemaWithItsRows()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);

        foreach (string sql in Seed)
            await AutocommitAsync(leader, db, sql, ddl: !sql.StartsWith("INSERT", StringComparison.Ordinal));

        leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        InProcessSchemaCluster.Node[] followers = [.. cluster.Nodes.Where(n => n.Index != leader.Index)];
        InProcessSchemaCluster.Node driver = followers[0];
        InProcessSchemaCluster.Node reader = followers[1];

        // The snapshots, one per read, all from before the transaction commits.
        KvTransaction[] snapshots = [.. Probes.Select(_ => reader.Database!.Transactions.BeginReadOnly())];

        KvTransaction tx = await BeginSessionAsync(driver);

        foreach (string sql in Migration)
        {
            if (sql.StartsWith("INSERT", StringComparison.Ordinal) || sql.StartsWith("UPDATE", StringComparison.Ordinal))
                await Write(driver, tx, db, sql);
            else
                await Ddl(driver, tx, db, sql);
        }

        await driver.Database!.Transactions.CommitAsync(tx).WaitAsync(StatementLimit);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        for (int i = 0; i < Probes.Length; i++)
        {
            Probe probe = Probes[i];
            string? result;

            try
            {
                (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                    await reader.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(snapshots[i], db, probe.Sql, null));

                List<QueryResultRow> rows = [];
                await foreach (QueryResultRow row in cursor)
                    rows.Add(row);

                result = Render(rows, ColumnsOf(probe));
            }
            catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.TableDoesntExist)
            {
                result = null;
            }

            Assert.AreEqual(probe.After, result, $"{probe.Name}: the statement binds the published schema, so it must read the transaction's rows");
        }
    }

    /// <summary>
    /// Many transactions in a row, each one generation of the same four changes, from alternating nodes,
    /// while every node runs the reads in a loop. Each read must name one generation in all it returns.
    /// </summary>
    [Test]
    public async Task ReadsOnEveryNode_WhileGenerationsCommit_EachSeeOneGeneration([Values] bool autocommit)
    {
        const int generations = 30;

        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);

        string[] seed =
        [
            "CREATE TABLE rn (id int64 PRIMARY KEY, c1 int64, m int64)",
            "INSERT INTO rn (id, c1, m) VALUES (1, 1, 1)",
            "CREATE TABLE rn_ptr (id int64 PRIMARY KEY, m int64)",
            "INSERT INTO rn_ptr (id, m) VALUES (1, 1)",
            "CREATE TABLE kp (id int64 PRIMARY KEY, c int64 NOT NULL, gen int64 NOT NULL)",
            "CREATE INDEX kp_c ON kp (c)",
            "INSERT INTO kp (id, c, gen) VALUES " + string.Join(", ", Enumerable.Range(1, 20).Select(i => $"({i}, {i}, 1)")),
            "CREATE TABLE sw (id int64 PRIMARY KEY, gen int64)",
            "INSERT INTO sw (id, gen) VALUES " + string.Join(", ", Enumerable.Range(1, 10).Select(i => $"({i}, 1)")),
            "CREATE TABLE cv_rows (id int64 PRIMARY KEY)",
            "INSERT INTO cv_rows (id) VALUES (1)",
            "CREATE VIEW cv AS SELECT 1 AS l",
        ];

        foreach (string sql in seed)
            await AutocommitAsync(leader, db, sql, ddl: !sql.StartsWith("INSERT", StringComparison.Ordinal));

        leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        static string[] MigrationTo(int g) =>
        [
            $"COMMENT ON TABLE rn_ptr IS 'generation {g}'",
            $"ALTER TABLE rn RENAME COLUMN c{g - 1} TO c{g}",
            $"UPDATE rn SET c{g} = {g}, m = {g} WHERE id = 1",
            $"UPDATE rn_ptr SET m = {g} WHERE id = 1",
            "DROP TABLE kp",
            "CREATE TABLE kp (id int64 PRIMARY KEY, c int64 NOT NULL, gen int64 NOT NULL)",
            "INSERT INTO kp (id, c, gen) VALUES " + string.Join(", ", Enumerable.Range(1, 20).Select(i => $"({i}, {i}, {g})")),
            "CREATE INDEX kp_c ON kp (c)",
            $"CREATE TABLE sw_{g} (id int64 PRIMARY KEY, gen int64)",
            $"INSERT INTO sw_{g} (id, gen) VALUES " + string.Join(", ", Enumerable.Range(1, 10).Select(i => $"({i}, {g})")),
            "DROP TABLE sw",
            $"ALTER TABLE sw_{g} RENAME TO sw",
            $"COMMENT ON TABLE cv_rows IS 'generation {g}'",
            $"CREATE OR REPLACE VIEW cv AS SELECT {g} AS l",
            $"INSERT INTO cv_rows (id) VALUES ({g})",
        ];

        (string Name, string Sql)[] reads =
        [
            ("rename", "SELECT *, (SELECT m FROM rn_ptr WHERE id = 1) AS pm FROM rn WHERE id = 1"),
            ("recreate",
                "SELECT (SELECT COUNT(*) FROM kp) AS n, (SELECT MIN(gen) FROM kp) AS lo, (SELECT MAX(gen) FROM kp) AS hi, " +
                "(SELECT COUNT(*) FROM kp@{FORCE_INDEX=kp_c} WHERE c >= 0) AS ix"),
            ("swap", "SELECT gen, COUNT(*) AS n FROM sw GROUP BY gen"),
            ("view", "SELECT l, (SELECT COUNT(*) FROM cv_rows) AS n FROM cv"),
        ];

        // What one read saw, or null when it is whole.
        static string? Fracture(string name, List<QueryResultRow> rows)
        {
            if (rows.Count != 1)
                return $"{rows.Count} rows";

            IReadOnlyDictionary<string, ColumnValue> row = rows[0].Row;

            switch (name)
            {
                case "rename":
                {
                    string column = row.Keys.Single(key => key.StartsWith('c'));
                    long g = long.Parse(column.AsSpan(1), System.Globalization.CultureInfo.InvariantCulture);
                    return row[column].Type != ColumnType.Null && row[column].LongValue == g && row["m"].LongValue == g && row["pm"].LongValue == g
                        ? null
                        : $"column {column} = {Text(row[column])}, m = {Text(row["m"])}, pointer = {Text(row["pm"])}";
                }

                case "recreate":
                    return row["n"].LongValue == 20 && row["ix"].LongValue == 20 && row["lo"].Type != ColumnType.Null
                           && row["hi"].Type != ColumnType.Null && row["lo"].LongValue == row["hi"].LongValue
                        ? null
                        : $"n = {Text(row["n"])}, gen {Text(row["lo"])}..{Text(row["hi"])}, index entries = {Text(row["ix"])}";

                case "swap":
                    return row["n"].LongValue == 10 ? null : $"gen {Text(row["gen"])} with {Text(row["n"])} rows";

                default:
                    return row["l"].LongValue == row["n"].LongValue ? null : $"view body {Text(row["l"])} with {Text(row["n"])} rows";
            }
        }

        using System.Threading.CancellationTokenSource stop = new();
        System.Collections.Concurrent.ConcurrentQueue<string> fractures = new();
        int readsDone = 0;

        async Task ReadLoopAsync(InProcessSchemaCluster.Node node, (string Name, string Sql) read)
        {
            while (!stop.IsCancellationRequested)
            {
                KvTransaction tx = autocommit
                    ? node.Database!.Transactions.BeginReadOnly()
                    : await node.Database!.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted);

                try
                {
                    (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                        await node.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, read.Sql, null));

                    List<QueryResultRow> rows = [];
                    await foreach (QueryResultRow row in cursor)
                        rows.Add(row);

                    System.Threading.Interlocked.Increment(ref readsDone);

                    if (Fracture(read.Name, rows) is { } fracture)
                        fractures.Enqueue($"{read.Name} on node {node.Index}: {fracture}");
                }
                catch (CamusDBException ex) when (ex.Code is CamusDBErrorCodes.TransactionMustRetry or CamusDBErrorCodes.TransactionConflict
                                                      or CamusDBErrorCodes.TableDoesntExist or CamusDBErrorCodes.SchemaCatchingUp)
                {
                    // A retryable refusal, or a name between two generations: no rows were read. Each read
                    // is the only statement of its transaction, so none may be refused for a schema version
                    // that an attempt of its own pinned before the statement was planned again.
                    if (ex.Message.Contains("already pinned schema resource", StringComparison.Ordinal))
                        fractures.Enqueue($"{read.Name} on node {node.Index}: {ex.Message}");
                }
                finally
                {
                    await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
                }
            }
        }

        List<Task> readers = [];
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            foreach ((string Name, string Sql) read in reads)
                readers.Add(Task.Run(() => ReadLoopAsync(node, read)));
        }

        int committed = 0;

        try
        {
            for (int g = 2; g <= generations + 1; g++)
            {
                InProcessSchemaCluster.Node driver = cluster.Nodes[g % cluster.Nodes.Length];
                KvTransaction tx = await BeginSessionAsync(driver);

                try
                {
                    foreach (string sql in MigrationTo(g))
                    {
                        if (sql.StartsWith("INSERT", StringComparison.Ordinal) || sql.StartsWith("UPDATE", StringComparison.Ordinal))
                            await Write(driver, tx, db, sql).WaitAsync(StatementLimit);
                        else
                            await Ddl(driver, tx, db, sql).WaitAsync(StatementLimit);
                    }

                    await driver.Database!.Transactions.CommitAsync(tx).WaitAsync(StatementLimit);
                    committed++;
                }
                finally
                {
                    await driver.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
                }

                await cluster.WaitForSchemaConvergenceAsync(db, driver.Database!.Schema.SchemaVersion);
            }
        }
        finally
        {
            stop.Cancel();
            await Task.WhenAll(readers).WaitAsync(StatementLimit);
        }

        await TestContext.Progress.WriteLineAsync($"{committed} generations committed beside {readsDone} reads, {fractures.Count} fractured");

        Assert.AreEqual(generations, committed);
        Assert.Greater(readsDone, generations * reads.Length, "the reads must run beside the commits");
        Assert.IsEmpty(fractures.Take(10).ToArray(), $"{fractures.Count} of {readsDone} reads saw a part of a transaction");
    }
}
