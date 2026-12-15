/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The SQL that a trigger or a procedure runs inside the transaction of a statement, during a migration. It runs in the
/// edition of that transaction: a write that names the new edition, the previous edition or no edition fires a trigger
/// whose SQL resolves names in the same edition, and the transaction keeps one edition across the nested statements.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private const string AuditTriggerOnOrders =
        "CREATE TRIGGER audit ON orders AFTER INSERT, UPDATE LANGUAGE csharp AS $$\n" +
        "    await Sql.Set(\"op\", Operation.ToString())\n" +
        "             .Set(\"detail\", $\"{(NEW ?? OLD)!.id}\")\n" +
        "             .ExecuteAsync(\"INSERT INTO audit_log (op, detail) VALUES (@op, @detail)\");\n" +
        "$$";

    // The SQL names a table that only the new edition has.
    private const string RegionTriggerOnOrders =
        "CREATE TRIGGER region ON orders AFTER INSERT LANGUAGE csharp AS $$\n" +
        "    await Sql.Set(\"id\", NEW!.id).ExecuteAsync(\"INSERT INTO regions (id, name) VALUES (@id, 'from trigger')\");\n" +
        "$$";

    private const string RegionProcedure =
        "CREATE PROCEDURE note(id INT64) LANGUAGE csharp AS $$ " +
        "await Sql.Set(\"id\", id).ExecuteAsync(\"INSERT INTO regions (id, name) VALUES (@id, 'from call')\"); $$";

    /// <summary>
    /// A seeded database (<see cref="CreateSeededAsync"/>) on an engine with inline triggers and procedures on, and with
    /// the extension <c>Fixture.Good</c> loaded and installed when <paramref name="withGoodExtension"/> is set.
    /// </summary>
    private async Task<(string Db, DatabaseDescriptor Database, CommandExecutor Executor)> CreateTriggerDatabaseAsync(bool withGoodExtension = false)
    {
        CamusDBOptions options = Options with { InlineFunctionsEnabled = true, InlineTriggersEnabled = true, InlineProceduresEnabled = true };

        if (withGoodExtension)
            options = options with
            {
                ExtensionAssemblies = [Path.Combine(TestContext.CurrentContext.TestDirectory, "extension-fixtures", "Fixture.Good", "Fixture.Good.dll")],
            };

        CommandExecutor executor = CreateCommandExecutor(options);
        string db = "ed" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, executor);

        if (withGoodExtension)
            await Ddl(executor, database, "CREATE EXTENSION good");

        await Ddl(executor, database, "CREATE TABLE orders (id int64 PRIMARY KEY, total int64 NULL)");
        await Ddl(executor, database,
            "CREATE TABLE audit_log (id OID PRIMARY KEY DEFAULT (gen_id()), op STRING NULL, timing STRING NULL, tbl STRING NULL, detail STRING NULL)");

        return (db, database, executor);
    }

    private static async Task<List<string>> AuditDetails(CommandExecutor executor, DatabaseDescriptor database) =>
        (await Query(executor, database, "SELECT op, detail FROM audit_log"))
            .Select(row => row["op"].StrValue + " " + row["detail"].StrValue)
            .OrderBy(text => text, StringComparer.Ordinal)
            .ToList();

    private static async Task<List<long>> RegionIds(CommandExecutor executor, DatabaseDescriptor database, string name) =>
        (await QueryAs(executor, database, name, "SELECT id FROM regions"))
            .Select(row => row["id"].LongValue).OrderBy(id => id).ToList();

    /// <summary>
    /// The fault this file covers: a write that named an edition fired a trigger whose SQL ran with no edition, and the
    /// transaction refused it (<c>CADB0400</c>) because it was bound to the named edition. Each form of the request now
    /// writes, while the edition is <c>Active</c>, while it is held in <c>Completing</c>, and after the completion.
    /// </summary>
    [Test]
    public async Task TriggerSql_RunsInTheEditionOfTheWrite_InEachEditionState()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateTriggerDatabaseAsync();
        await Ddl(executor, database, AuditTriggerOnOrders);
        await Write(executor, database, "INSERT INTO orders (id, total) VALUES (1, 10)");

        await Block(executor, database, "v2",
            "ALTER TABLE orders RENAME TO customer_orders",
            "CREATE TABLE regions (id int64 PRIMARY KEY, name string NULL)");

        // Active.
        await WriteAs(executor, database, db + "@v2", "INSERT INTO customer_orders (id, total) VALUES (2, 20)");
        await WriteAs(executor, database, db + "@base", "UPDATE orders SET total = 11 WHERE id = 1");
        await WriteAs(executor, database, db, "INSERT INTO orders (id, total) VALUES (3, 30)");

        CollectionAssert.AreEqual(
            new[] { "Insert 1", "Insert 2", "Insert 3", "Update 1" },
            await AuditDetails(executor, database));

        // Completing: the contraction stops, the edition stays there, and the new edition and a request with no
        // edition still write.
        executor.EditionLifecycle.TestBeforeStep = step => step == "complete:contract"
            ? throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, "test: the contraction stops")
            : Task.CompletedTask;
        try
        {
            await Refused(() => Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v2'"));
        }
        finally
        {
            executor.EditionLifecycle.TestBeforeStep = null;
        }

        Assert.AreEqual("Completing", (await Editions(executor, database))["v2"]["state"].StrValue);

        await WriteAs(executor, database, db + "@v2", "INSERT INTO customer_orders (id, total) VALUES (4, 40)");
        await WriteAs(executor, database, db, "UPDATE customer_orders SET total = 21 WHERE id = 2");
        Assert.AreEqual(CamusDBErrorCodes.EditionNotSelectable,
            (await Refused(() => WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (9, 90)"))).Code);

        // Current.
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v2'");

        await WriteAs(executor, database, db + "@v2", "INSERT INTO customer_orders (id, total) VALUES (5, 50)");
        await WriteAs(executor, database, db, "INSERT INTO customer_orders (id, total) VALUES (6, 60)");

        CollectionAssert.AreEqual(
            new[] { "Insert 1", "Insert 2", "Insert 3", "Insert 4", "Insert 5", "Insert 6", "Update 1", "Update 2" },
            await AuditDetails(executor, database));
    }

    /// <summary>
    /// The SQL of a trigger resolves names in the edition of the write: a trigger that writes to a table that only the
    /// new edition has works for a write of the new edition, fails for a write of the previous edition, and works for a
    /// write with no edition, which finds a name of the new edition when the previous edition does not have it.
    /// </summary>
    [Test]
    public async Task TriggerSql_SeesTheTablesOfTheEditionOfTheWrite()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateTriggerDatabaseAsync();
        await Ddl(executor, database, RegionTriggerOnOrders);

        await Block(executor, database, "v2",
            "ALTER TABLE orders RENAME TO customer_orders",
            "CREATE TABLE regions (id int64 PRIMARY KEY, name string NULL)");

        await WriteAs(executor, database, db + "@v2", "INSERT INTO customer_orders (id, total) VALUES (2, 20)");

        CamusDBException refused = await Refused(() =>
            WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (3, 30)"));
        Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, refused.Code, refused.Message);
        StringAssert.Contains("regions", refused.Message);

        await WriteAs(executor, database, db, "INSERT INTO orders (id, total) VALUES (4, 40)");

        CollectionAssert.AreEqual(new long[] { 2, 4 }, await RegionIds(executor, database, db + "@v2"));
        CollectionAssert.AreEqual(
            new long[] { 2, 4 },
            (await QueryAs(executor, database, db + "@v2", "SELECT id FROM customer_orders")).Select(row => row["id"].LongValue).OrderBy(id => id).ToList(),
            "the refused write left no row");
    }

    /// <summary>
    /// A transaction that a write of the new edition bound keeps that edition after the statements that its trigger ran:
    /// a later statement of the new edition in the same transaction works, and one of the previous edition is refused.
    /// </summary>
    [Test]
    public async Task TriggerSql_KeepsTheTransactionInItsEdition()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateTriggerDatabaseAsync();
        await Ddl(executor, database, AuditTriggerOnOrders);

        await Block(executor, database, "v2", "ALTER TABLE orders RENAME TO customer_orders");

        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db + "@v2", "INSERT INTO customer_orders (id, total) VALUES (2, 20)", null));
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db + "@v2", "UPDATE customer_orders SET total = 21 WHERE id = 2", null));

            CamusDBException other = await Refused(() =>
                executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db + "@base", "UPDATE orders SET total = 22 WHERE id = 2", null)));
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, other.Code, other.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        CollectionAssert.IsEmpty(await AuditDetails(executor, database), "the transaction rolled back");
    }

    /// <summary>The DLL form of a trigger (<c>context.Sql</c>) uses the same session as an inline trigger.</summary>
    [Test]
    public async Task DllTriggerSql_RunsInTheEditionOfTheWrite()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateTriggerDatabaseAsync(withGoodExtension: true);
        await Ddl(executor, database, "CREATE TABLE t (id OID PRIMARY KEY DEFAULT (gen_id()), name STRING NOT NULL, wide STRING NULL)");
        await Ddl(executor, database, "CREATE TRIGGER audit ON t AFTER INSERT EXTERNAL NAME 'CamusDB.Fixtures.Good.AuditTrigger'");

        await Block(executor, database, "v2", "ALTER TABLE t RENAME TO things");

        await WriteAs(executor, database, db + "@v2", "INSERT INTO things (name) VALUES ('new')");
        await WriteAs(executor, database, db + "@base", "INSERT INTO t (name) VALUES ('previous')");
        await WriteAs(executor, database, db, "INSERT INTO t (name) VALUES ('none')");

        Dictionary<string, string?> tableByDetail = (await Query(executor, database, "SELECT tbl, detail FROM audit_log"))
            .ToDictionary(row => row["detail"].StrValue!, row => row["tbl"].StrValue, StringComparer.Ordinal);

        CollectionAssert.AreEquivalent(new[] { "new", "previous", "none" }, tableByDetail.Keys);
        Assert.AreEqual("things", tableByDetail["new"], "the trigger sees the table under its name in the edition of the write");
        Assert.AreEqual("t", tableByDetail["previous"]);
        Assert.AreEqual("t", tableByDetail["none"]);
    }

    /// <summary>
    /// The SQL of an inline procedure runs in the edition of the <c>CALL</c>: a procedure that writes to a table that only
    /// the new edition has works for a call of the new edition or with no edition, and fails for a call of the previous
    /// edition.
    /// </summary>
    [Test]
    public async Task ProcedureSql_RunsInTheEditionOfTheCall()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateTriggerDatabaseAsync();
        await Ddl(executor, database, RegionProcedure);

        await Block(executor, database, "v2",
            "ALTER TABLE orders RENAME TO customer_orders",
            "CREATE TABLE regions (id int64 PRIMARY KEY, name string NULL)");

        await WriteAs(executor, database, db + "@v2", "CALL note(1)");

        CamusDBException refused = await Refused(() => WriteAs(executor, database, db + "@base", "CALL note(2)"));
        Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, refused.Code, refused.Message);
        StringAssert.Contains("regions", refused.Message);

        await WriteAs(executor, database, db, "CALL note(3)");

        // A call in a transaction that an earlier statement bound to the new edition.
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db + "@v2", "INSERT INTO customer_orders (id, total) VALUES (7, 70)", null));
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db + "@v2", "CALL note(4)", null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        CollectionAssert.AreEqual(new long[] { 1, 3, 4 }, await RegionIds(executor, database, db + "@v2"));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v2'");

        await WriteAs(executor, database, db + "@v2", "CALL note(5)");
        await WriteAs(executor, database, db, "CALL note(6)");
        CollectionAssert.AreEqual(new long[] { 1, 3, 4, 5, 6 }, await RegionIds(executor, database, db));
    }
}
