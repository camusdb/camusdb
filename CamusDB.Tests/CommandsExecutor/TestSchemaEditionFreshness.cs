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

using CamusDB.Core;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A node that missed a schema change during a migration, and statements that read the view of an edition on it. The
/// reload must replace the shared schema, and the statement that caused it must read a view of the reloaded schema.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    /// <summary>
    /// Commits <c>CREATE TABLE extra</c> and takes it out of the memory of this node again, as if the change had
    /// never been delivered here. Returns the committed schema version.
    /// </summary>
    private static async Task<long> MissACreateTable(CommandExecutor executor, DatabaseDescriptor database)
    {
        await Ddl(executor, database, "CREATE TABLE extra (id int64 PRIMARY KEY)");
        Schema shared = database.SharedSchema;
        long committed = shared.SchemaVersion;

        await shared.AcquireLockAsync();
        try
        {
            shared.Tables.Remove("extra");
            shared.SchemaVersion -= 1;
            shared.RebuildRelationNameIndex();
        }
        finally
        {
            shared.ReleaseLock();
        }

        database.TableDescriptors.Clear();

        // Past the cooldown of the probe that a missed name starts.
        await Task.Delay((int)SchemaFreshnessReconciler.MissTriggeredCooldownMs + 100);
        return committed;
    }

    /// <summary>
    /// The fault this test covers: the reload that a missed name started ran in the flow of a statement that reads the
    /// view of the previous edition. It wrote the checkpoint into that view and left the shared schema stale. Every
    /// later statement of the previous edition then read the columns of the new edition through the cached view.
    /// </summary>
    [Test]
    public async Task ReloadAfterAMiss_RepairsTheSharedSchema_AndKeepsTheEditionsApart([Values("", "@base", "@v1")] string missThrough)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Block(executor, database, "v1", TotalToQuarters);

        // Builds and caches both views of the previous edition before the miss.
        Assert.AreEqual(10, (await QueryAs(executor, database, db + "@base", "SELECT total FROM orders")).Single()["total"].LongValue);
        Assert.AreEqual(10, (await QueryAs(executor, database, db, "SELECT total FROM orders")).Single()["total"].LongValue);

        long committed = await MissACreateTable(executor, database);

        Assert.IsEmpty(await QueryAs(executor, database, db + missThrough, "SELECT id FROM extra"));

        Assert.AreEqual(committed, database.SharedSchema.SchemaVersion);
        Assert.IsTrue(database.SharedSchema.Tables.ContainsKey("extra"));
        Assert.AreEqual(ColumnType.Float64, database.SharedSchema.Tables["orders"].Columns!.Single(c => c.Name == "total").Type);

        await WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 20)");
        await WriteAs(executor, database, db, "INSERT INTO orders (id, total) VALUES (3, 30)");

        foreach (string previous in new[] { "", "@base" })
        {
            List<Dictionary<string, ColumnValue>> rows = await QueryAs(executor, database, db + previous, "SELECT id, total FROM orders ORDER BY id");
            Assert.That(rows.Select(r => r["total"].Type), Is.All.EqualTo(ColumnType.Integer64));
            Assert.That(rows.Select(r => r["total"].LongValue), Is.EqualTo(new[] { 10L, 20L, 30L }));
        }

        Assert.That(
            (await QueryAs(executor, database, db + "@v1", "SELECT id, total FROM orders ORDER BY id")).Select(r => r["total"].FloatValue),
            Is.EqualTo(new[] { 2.5, 5, 7.5 }));
    }

    /// <summary>
    /// A statement that holds a view while schema changes are applied takes the view of the same edition at the
    /// current version when it opens a table. Without that, the fence compares the head with the version that the
    /// view was built from, and each retry of the statement keeps the same view and meets the same refusal.
    /// </summary>
    [Test]
    public async Task OpenOfAStatementWithAnOldView_RefreshesTheView([Values(null, "base")] string? requested)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Block(executor, database, "v1", TotalToQuarters);

        EditionScope.EnterFrame(db, requested, tx: null);
        await EditionScope.AttachAsync(db, database);
        EditionView held = EditionScope.ViewFor(database)!;

        await Ddl(executor, database, "CREATE TABLE extra1 (id int64 PRIMARY KEY)");
        await Ddl(executor, database, "CREATE TABLE extra2 (id int64 PRIMARY KEY)");
        Assert.Greater(database.SharedSchema.SchemaVersion, held.BuiltAtVersion);

        // A name that only the current schema has.
        TableDescriptor added = await executor.OpenTableWithDescriptor(database, new OpenTableTicket(db, "extra2"));
        Assert.AreEqual("extra2", added.Name);

        TableDescriptor orders = await executor.OpenTableWithDescriptor(database, new OpenTableTicket(db, "orders"));
        Assert.AreEqual(ColumnType.Integer64, orders.Schema.Columns!.Single(c => c.Name == "total").Type);

        EditionView refreshed = EditionScope.ViewFor(database)!;
        Assert.AreEqual(database.SharedSchema.SchemaVersion, refreshed.BuiltAtVersion);
        Assert.AreEqual(held.IsImplicit, refreshed.IsImplicit);
    }

    /// <summary>
    /// A statement whose edition a completion or a rollback ended meanwhile is refused with the retryable code when it
    /// needs a newer catalog. It does not move to another edition.
    /// </summary>
    [Test]
    public async Task RefreshAfterTheMigrationEnded_IsRefused([Values("base", "v1")] string requested, [Values] bool completes)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Block(executor, database, "v1", TotalToQuarters);

        EditionScope.EnterFrame(db, requested, tx: null);
        await EditionScope.AttachAsync(db, database);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} {(completes ? "COMPLETE" : "ROLLBACK")} EDITION 'v1'");

        // The new edition stays the one that the shared schema serves after its completion.
        if (completes && requested == "v1")
        {
            Assert.IsFalse(await EditionScope.RefreshAsync(database));
            return;
        }

        CamusDBException e = await Refused(async () => await EditionScope.RefreshAsync(database));
        Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, e.Code);
    }
}
