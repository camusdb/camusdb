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
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>COMPLETE EDITION</c> and <c>ROLLBACK EDITION</c> stopped at each step of their job, with and without a reopen of
/// the database before the next run. The reopen loads the catalog from its checkpoint, as a process that starts
/// again does. The migration holds each kind of change that a job step works on: an added column with
/// <c>USING</c>, a type change of a column that an index and a view read, a dropped column with <c>DOWN USING</c>,
/// renames of a column and of the table, a created table and a dropped table. While the job is stopped, the edition
/// that still takes requests reads every row. The next run of the same statement finishes the job, and the catalog
/// and the rows are the same as after a run that did not stop.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private static readonly string[] CompletionSteps =
        ["complete:start", "complete:contract", "complete:views", "complete:expressions", "complete:indexes", "complete:columns", "complete:end"];

    private static readonly string[] RollbackSteps =
        ["rollback:start", "rollback:move", "rollback:indexes", "rollback:hide", "rollback:drop", "rollback:expressions", "rollback:columns", "rollback:restore", "rollback:end"];

    private static IEnumerable<TestCaseData> LifecycleStops() =>
        CompletionSteps.Concat(RollbackSteps).SelectMany(step => new[] { new TestCaseData(step, false), new TestCaseData(step, true) });

    [TestCaseSource(nameof(LifecycleStops))]
    public async Task Lifecycle_StoppedAtAStep_FinishesAtTheNextRun(string step, bool reopen)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateFullMigrationAsync();
        bool completes = step.StartsWith("complete:", StringComparison.Ordinal);
        string statement = completes ? $"ALTER DATABASE {db} COMPLETE EDITION 'v2'" : $"ALTER DATABASE {db} ROLLBACK EDITION 'v2'";

        executor.EditionLifecycle.TestBeforeStep = now => now == step
            ? throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, $"test: the job stops at {step}")
            : Task.CompletedTask;
        try
        {
            CamusDBException stopped = await Refused(() => Lifecycle(executor, database, statement));
            Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, stopped.Code);
        }
        finally
        {
            executor.EditionLifecycle.TestBeforeStep = null;
        }

        if (reopen)
        {
            await executor.CloseDatabase(new CloseDatabaseTicket(db));
            database = await executor.OpenDatabase(db);
        }

        // A stop before the first step leaves the edition active; any later stop leaves it in the state of the job.
        EditionState expected = step is "complete:start" or "rollback:start"
            ? EditionState.Active
            : completes ? EditionState.Completing : EditionState.RollingBack;
        Assert.AreEqual(expected, database.SharedSchema.Editions!.Find("v2")!.State);

        // The edition that takes requests while the job is stopped reads every row.
        if (expected == EditionState.RollingBack)
            RequirePreviousRows(await QueryAs(executor, database, db + "@base", "SELECT id, total, note, legacy FROM ledger"));
        else
            RequireNewRows(await QueryAs(executor, database, db + "@v2", "SELECT id, total, remark, region FROM customer_orders"));

        await Lifecycle(executor, database, statement);

        if (completes)
            await RequireCompletedMigrationAsync(executor, database, db);
        else
            await RequireRolledBackMigrationAsync(executor, database, db);
    }

    /// <summary>The run with no stop gives the state that each stopped run must reach.</summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task Lifecycle_WithNoStop_ReachesTheExpectedState(bool completes)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateFullMigrationAsync();

        if (completes)
        {
            await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v2'");
            await RequireCompletedMigrationAsync(executor, database, db);
        }
        else
        {
            await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v2'");
            await RequireRolledBackMigrationAsync(executor, database, db);
        }
    }

    /// <summary>
    /// The block renames a table and creates a new table under its previous name, and each edition writes its own
    /// <c>orders</c>. The completion keeps both tables under their new names. The rollback drops the new table before
    /// the renamed one gets its name back, also when a stop between the two steps makes a second run finish the job.
    /// </summary>
    [TestCase(true, null)]
    [TestCase(false, null)]
    [TestCase(false, "rollback:drop")]
    [TestCase(false, "rollback:restore")]
    public async Task NewTableUnderThePreviousName_TheCompletionKeepsIt_AndTheRollbackDropsIt(bool complete, string? stopAt)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO purchases",
            "CREATE TABLE orders (id int64 PRIMARY KEY, label string NULL)");
        await WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 20)");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO orders (id, label) VALUES (7, 'new')");

        string statement = $"ALTER DATABASE {db} {(complete ? "COMPLETE" : "ROLLBACK")} EDITION 'v1'";

        if (stopAt is not null)
        {
            executor.EditionLifecycle.TestBeforeStep = step => step == stopAt
                ? throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, $"test: the job stops at {stopAt}")
                : Task.CompletedTask;
            try
            {
                Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, (await Refused(() => Lifecycle(executor, database, statement))).Code);
            }
            finally
            {
                executor.EditionLifecycle.TestBeforeStep = null;
            }

            // The previous edition still reads its table through the old name while the job is stopped.
            Assert.That((await QueryAs(executor, database, db + "@base", "SELECT id FROM orders")).Select(r => r["id"].LongValue).Order(), Is.EqualTo(new long[] { 1, 2 }));
        }

        ExecuteDDLSQLResult result = await Lifecycle(executor, database, statement);
        RequireNoHiddenNames(database.SharedSchema);

        if (complete)
        {
            Assert.That(await Tables(executor, database), Is.EqualTo(new[] { "notes", "orders", "purchases" }));
            Assert.That((await Query(executor, database, "SELECT id FROM purchases")).Select(r => r["id"].LongValue).Order(), Is.EqualTo(new long[] { 1, 2 }));
            Assert.AreEqual("new", (await Query(executor, database, "SELECT label FROM orders WHERE id = 7")).Single()["label"].StrValue);
        }
        else
        {
            Assert.That(await Tables(executor, database), Is.EqualTo(new[] { "notes", "orders" }));
            Assert.That(database.SharedSchema.Tables["orders"].Columns!.Select(c => c.Name), Is.EqualTo(new[] { "id", "total" }));
            Assert.That((await Query(executor, database, "SELECT id, total FROM orders")).Select(r => r["total"].LongValue).Order(), Is.EqualTo(new long[] { 10, 20 }));

            // A stop after the drop leaves nothing for the second run to drop, and a run names only what it dropped.
            Assert.AreEqual(
                stopAt == "rollback:restore" ? null : "The rollback of edition 'v1' dropped what only that edition had: table orders",
                result.Warning);
        }
    }

    /// <summary>
    /// Rows 1 to 3 come from before the block, row 4 from the previous edition and row 5 from the new edition. The
    /// totals are exact in both types, so each edition reads <c>new = old × 100</c>.
    /// </summary>
    private async Task<(string Db, DatabaseDescriptor Database, CommandExecutor Executor)> CreateFullMigrationAsync()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE ledger (id int64 PRIMARY KEY, total float64 NOT NULL, note string NULL, legacy bool NOT NULL DEFAULT (true))");
        await Ddl(executor, database, "CREATE INDEX ledger_total ON ledger (total)");
        await Ddl(executor, database, "CREATE VIEW ledger_totals AS SELECT id, total FROM ledger");
        await Write(executor, database, "INSERT INTO ledger (id, total, note) VALUES (1, 1.25, 'n1'), (2, 2.5, 'n2'), (3, 3.75, 'n3')");

        await Block(executor, database, "v2",
            "ALTER TABLE ledger ADD COLUMN region string NOT NULL USING ('unknown')",
            "ALTER TABLE ledger ALTER COLUMN total TYPE int64 USING (CAST(total * 100 AS int64)) DOWN USING (CAST(total AS float64) / 100)",
            "ALTER TABLE ledger DROP COLUMN legacy DOWN USING (false)",
            "ALTER TABLE ledger RENAME COLUMN note TO remark",
            "ALTER TABLE ledger RENAME TO customer_orders",
            "ALTER TABLE orders RENAME TO archived_orders",
            "CREATE TABLE regions (id int64 PRIMARY KEY)",
            "DROP TABLE notes");

        await WriteAs(executor, database, db + "@base", "INSERT INTO ledger (id, total, note, legacy) VALUES (4, 4.25, 'n4', true)");
        await WriteAs(executor, database, db + "@v2", "INSERT INTO customer_orders (id, total, remark, region) VALUES (5, 525, 'n5', 'eu')");

        return (db, database, executor);
    }

    private static readonly Dictionary<long, (long NewTotal, bool NewShape)> MigrationRows = new()
    {
        [1] = (125, false),
        [2] = (250, false),
        [3] = (375, false),
        [4] = (425, false),
        [5] = (525, true),
    };

    private static void RequireNewRows(List<Dictionary<string, ColumnValue>> rows)
    {
        Dictionary<long, Dictionary<string, ColumnValue>> byId = rows.ToDictionary(r => r["id"].LongValue);
        Assert.That(byId.Keys, Is.EquivalentTo(MigrationRows.Keys));

        foreach ((long id, (long total, bool newShape)) in MigrationRows)
        {
            Assert.AreEqual(total, byId[id]["total"].LongValue, $"row {id}: total");
            Assert.AreEqual($"n{id}", byId[id]["remark"].StrValue, $"row {id}: remark");
            Assert.AreEqual(newShape ? "eu" : "unknown", byId[id]["region"].StrValue, $"row {id}: region");
        }
    }

    private static void RequirePreviousRows(List<Dictionary<string, ColumnValue>> rows)
    {
        Dictionary<long, Dictionary<string, ColumnValue>> byId = rows.ToDictionary(r => r["id"].LongValue);
        Assert.That(byId.Keys, Is.EquivalentTo(MigrationRows.Keys));

        foreach ((long id, (long total, bool newShape)) in MigrationRows)
        {
            Assert.AreEqual(total / 100.0, byId[id]["total"].FloatValue, $"row {id}: total");
            Assert.AreEqual($"n{id}", byId[id]["note"].StrValue, $"row {id}: note");
            Assert.AreEqual(!newShape, byId[id]["legacy"].BoolValue, $"row {id}: legacy");
        }
    }

    private async Task RequireCompletedMigrationAsync(CommandExecutor executor, DatabaseDescriptor database, string db)
    {
        Assert.AreEqual(EditionState.Current, database.SharedSchema.Editions!.Find("v2")!.State);
        Assert.IsNull(database.SharedSchema.Editions.Migration);
        RequireNoHiddenNames(database.SharedSchema);

        Assert.That(await Tables(executor, database), Is.EqualTo(new[] { "archived_orders", "customer_orders", "regions" }));

        TableSchema table = database.SharedSchema.Tables["customer_orders"];
        Assert.That(table.Columns!.Select(c => c.Name), Is.EqualTo(new[] { "id", "total", "remark", "region" }));
        Assert.AreEqual(ColumnType.Integer64, table.Columns![1].Type);
        Assert.That(table.Columns.Select(c => c.UsingExpression), Is.All.Null);

        RequireNewRows(await Query(executor, database, "SELECT id, total, remark, region FROM customer_orders"));
        Assert.AreEqual(MigrationRows.Count, (await Query(executor, database, "SELECT id FROM customer_orders@{FORCE_INDEX=ledger_total} WHERE total >= 0")).Count);
        Assert.AreEqual(525, (await Query(executor, database, "SELECT total FROM ledger_totals WHERE id = 5")).Single()["total"].LongValue);

        CamusDBException retired = await Refused(() => QueryAs(executor, database, db + "@base", "SELECT id FROM ledger"));
        Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, retired.Code);

        // A write after the completion has no expression to compute.
        await Write(executor, database, "INSERT INTO customer_orders (id, total, remark, region) VALUES (6, 600, 'n6', 'us')");
    }

    private async Task RequireRolledBackMigrationAsync(CommandExecutor executor, DatabaseDescriptor database, string db)
    {
        Assert.AreEqual(EditionState.RolledBack, database.SharedSchema.Editions!.Find("v2")!.State);
        Assert.IsNull(database.SharedSchema.Editions.Migration);
        RequireNoHiddenNames(database.SharedSchema);

        Assert.That(await Tables(executor, database), Is.EqualTo(new[] { "ledger", "notes", "orders" }));

        TableSchema table = database.SharedSchema.Tables["ledger"];
        Assert.That(table.Columns!.Select(c => c.Name), Is.EqualTo(new[] { "id", "total", "note", "legacy" }));
        Assert.AreEqual(ColumnType.Float64, table.Columns![1].Type);
        Assert.That(table.Columns.Select(c => c.UsingExpression), Is.All.Null);

        RequirePreviousRows(await Query(executor, database, "SELECT id, total, note, legacy FROM ledger"));
        Assert.AreEqual(MigrationRows.Count, (await Query(executor, database, "SELECT id FROM ledger@{FORCE_INDEX=ledger_total} WHERE total >= 0")).Count);
        Assert.AreEqual(5.25, (await Query(executor, database, "SELECT total FROM ledger_totals WHERE id = 5")).Single()["total"].FloatValue);
        Assert.AreEqual(1, (await Query(executor, database, "SELECT id FROM orders")).Count);

        CamusDBException closed = await Refused(() => QueryAs(executor, database, db + "@v2", "SELECT id FROM customer_orders"));
        Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable, closed.Code);

        // A write after the rollback has no expression to compute.
        await Write(executor, database, "INSERT INTO ledger (id, total, note, legacy) VALUES (6, 6.5, 'n6', false)");
    }

    private static void RequireNoHiddenNames(Schema schema)
    {
        Assert.That(schema.Tables.Keys.Where(EditionNames.IsHidden), Is.Empty, "tables");
        Assert.That(schema.Views.Keys.Where(EditionNames.IsHidden), Is.Empty, "views");

        foreach (TableSchema table in schema.Tables.Values)
        {
            Assert.That(table.Columns!.Select(c => c.Name).Where(EditionNames.IsHidden), Is.Empty, $"columns of {table.Name}");
            Assert.That((table.Indexes ?? []).Select(i => i.Name).Where(EditionNames.IsHidden), Is.Empty, $"indexes of {table.Name}");
        }
    }
}
