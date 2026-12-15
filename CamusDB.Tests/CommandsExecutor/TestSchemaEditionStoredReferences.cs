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
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// References by id during a migration: the body of a view, and a foreign key, name a table and its columns by id. The
/// catalog of a request with no edition holds a changed table two times, once for each edition, under one id. A
/// reference must resolve to the object of the edition that its owner belongs to.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private static async Task<ColumnValue> TotalOf(CommandExecutor executor, DatabaseDescriptor database, string name, string from, int id = 1) =>
        (await QueryAs(executor, database, name, $"SELECT * FROM {from} WHERE id = {id}")).Single()["total"];

    private static void AssertPrevious(ColumnValue total, long expected, string what)
    {
        Assert.AreEqual(ColumnType.Integer64, total.Type, what);
        Assert.AreEqual(expected, total.LongValue, what);
    }

    private static void AssertNew(ColumnValue total, double expected, string what)
    {
        Assert.AreEqual(ColumnType.Float64, total.Type, what);
        Assert.AreEqual(expected, total.FloatValue, what);
    }

    /// <summary>
    /// The fault this test covers: the view body resolved the id of its table to the new name, so a request with no
    /// edition read the columns of the new edition through the view, and a write through the view was refused.
    /// </summary>
    [Test]
    public async Task ViewOverAChangedTable_WithNoEdition_ReadsAndWritesThePreviousEdition([Values] bool renamed)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE VIEW totals AS SELECT id, total FROM orders");
        await Ddl(executor, database, "CREATE VIEW outer_totals AS SELECT id, total FROM totals");

        await Block(executor, database, "v1", renamed ? [TotalToQuarters, "ALTER TABLE orders RENAME TO purchases"] : [TotalToQuarters]);

        foreach (string view in new[] { "totals", "outer_totals" })
        {
            AssertPrevious(await TotalOf(executor, database, db, view), 10, view);
            AssertPrevious(await TotalOf(executor, database, db + "@base", view), 10, view + "@base");
            AssertNew(await TotalOf(executor, database, db + "@v1", view), 2.5, view + "@v1");
        }

        await WriteAs(executor, database, db, "INSERT INTO totals (id, total) VALUES (2, 20)");
        await WriteAs(executor, database, db, "UPDATE outer_totals SET total = 12 WHERE id = 1");
        await WriteAs(executor, database, db, "INSERT INTO totals (id, total) VALUES (3, 30)");
        await WriteAs(executor, database, db, "DELETE FROM totals WHERE id = 3");

        Assert.That(
            (await QueryAs(executor, database, db + "@v1", "SELECT id, total FROM totals ORDER BY id")).Select(r => r["total"].FloatValue),
            Is.EqualTo(new[] { 3.0, 5.0 }));
        AssertPrevious(await TotalOf(executor, database, db + "@base", "orders"), 12, "orders");
    }

    /// <summary>
    /// The text of a view in the catalog of a request with no edition names the relations of the edition that the view
    /// belongs to, and never a hidden name.
    /// </summary>
    [Test]
    public async Task ShowCreateView_WithNoEdition_NamesTheRelationsOfItsEdition()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE VIEW totals AS SELECT id, total FROM orders");
        await Block(executor, database, "v1", TotalToQuarters, "ALTER TABLE orders RENAME TO purchases",
            "CREATE VIEW amounts AS SELECT id, total FROM totals", "CREATE VIEW direct AS SELECT id, total FROM purchases");

        async Task<string> Body(string view) =>
            (await QueryAs(executor, database, db, $"SHOW CREATE VIEW {view}")).Single()["create view"].StrValue!;

        Assert.That(await Body("totals"), Does.Contain("orders").And.Not.Contain("purchases"));
        Assert.That(await Body("direct"), Does.Contain("purchases").And.Not.Contain("orders"));
        Assert.That(await Body("amounts"), Does.Contain("totals").And.Not.Contain("#"));

        Assert.That((await QueryAs(executor, database, db, "SHOW VIEWS")).SelectMany(r => r.Values).Select(v => v.StrValue ?? ""),
            Has.None.Contains("#"));
    }

    /// <summary>
    /// A view that the block created or renamed was written for the new edition. A request with no edition finds it by
    /// its new name, and its body reads the new edition at every depth, through a view that both editions have too.
    /// </summary>
    [Test]
    public async Task ViewOfTheNewEdition_WithNoEdition_ReadsTheNewEdition([Values] bool renamed)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE VIEW totals AS SELECT id, total FROM orders");
        await Ddl(executor, database, "CREATE VIEW sums AS SELECT id, total FROM orders");

        string table = renamed ? "purchases" : "orders";
        List<string> statements = [TotalToQuarters];
        if (renamed)
            statements.Add("ALTER TABLE orders RENAME TO purchases");
        statements.Add($"CREATE VIEW direct AS SELECT id, total FROM {table}");
        statements.Add("CREATE VIEW nested AS SELECT id, total FROM totals");
        statements.Add("ALTER VIEW sums RENAME TO quarters");

        await Block(executor, database, "v1", [.. statements]);

        foreach (string view in new[] { "direct", "nested", "quarters" })
        {
            AssertNew(await TotalOf(executor, database, db + "@v1", view), 2.5, view + "@v1");
            AssertNew(await TotalOf(executor, database, db, view), 2.5, view);
        }

        AssertPrevious(await TotalOf(executor, database, db, "sums"), 10, "sums");
        AssertPrevious(await TotalOf(executor, database, db, "totals"), 10, "totals");
    }

    /// <summary>
    /// Two tables that the block gave each other's names. The name belongs to the previous edition for a request with
    /// no edition, and a view of the new edition still reads the table that it was written for.
    /// </summary>
    [Test]
    public async Task ViewsOverSwappedTables_WithNoEdition_ReadTheTableTheyWereWrittenFor()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE TABLE refunds (id int64 PRIMARY KEY, total int64 NULL)");
        await Write(executor, database, "INSERT INTO refunds (id, total) VALUES (1, 99)");
        await Ddl(executor, database, "CREATE VIEW totals AS SELECT id, total FROM orders");

        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO middle",
            "ALTER TABLE refunds RENAME TO orders",
            "ALTER TABLE middle RENAME TO refunds",
            "CREATE VIEW swapped AS SELECT id, total FROM orders");

        AssertPrevious(await TotalOf(executor, database, db, "orders"), 10, "orders");
        AssertPrevious(await TotalOf(executor, database, db, "totals"), 10, "totals");
        AssertPrevious(await TotalOf(executor, database, db, "swapped"), 99, "swapped");
        AssertPrevious(await TotalOf(executor, database, db + "@v1", "swapped"), 99, "swapped@v1");
        AssertPrevious(await TotalOf(executor, database, db + "@v1", "totals"), 10, "totals@v1");
    }

    /// <summary>
    /// A foreign key between two tables that the block renamed, over columns that it renamed. Each write with no
    /// edition meets the key, through the previous names and through the new ones. The key names its columns by id,
    /// so a plan that carries the names of the other edition reads no value from the row and checks nothing.
    /// </summary>
    [Test]
    public async Task ForeignKeyOfRenamedTables_HoldsForARequestWithNoEdition()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE TABLE parents (id int64 PRIMARY KEY, code int64 NOT NULL UNIQUE)");
        await Ddl(executor, database, "CREATE TABLE children (id int64 PRIMARY KEY, parent_code int64 REFERENCES parents (code))");
        await Write(executor, database, "INSERT INTO parents (id, code) VALUES (1, 100), (2, 200)");
        await Write(executor, database, "INSERT INTO children (id, parent_code) VALUES (1, 100)");

        await Block(executor, database, "v1",
            "ALTER TABLE parents RENAME COLUMN code TO ref",
            "ALTER TABLE parents RENAME TO owners",
            "ALTER TABLE children RENAME COLUMN parent_code TO owner_ref",
            "ALTER TABLE children RENAME TO items");

        foreach (string name in new[] { db, db + "@base" })
        {
            Assert.AreEqual(CamusDBErrorCodes.ForeignKeyViolation,
                (await Refused(() => WriteAs(executor, database, name, "INSERT INTO children (id, parent_code) VALUES (9, 900)"))).Code, name);
            Assert.AreEqual(CamusDBErrorCodes.ForeignKeyViolation,
                (await Refused(() => WriteAs(executor, database, name, "UPDATE children SET parent_code = 900 WHERE id = 1"))).Code, name);
            Assert.AreEqual(CamusDBErrorCodes.ForeignKeyRestrictDelete,
                (await Refused(() => WriteAs(executor, database, name, "DELETE FROM parents WHERE id = 1"))).Code, name);
            await Refused(() => WriteAs(executor, database, name, "UPDATE parents SET code = 101 WHERE id = 1"));
        }

        foreach (string name in new[] { db, db + "@v1" })
        {
            Assert.AreEqual(CamusDBErrorCodes.ForeignKeyViolation,
                (await Refused(() => WriteAs(executor, database, name, "INSERT INTO items (id, owner_ref) VALUES (9, 900)"))).Code, name);
            Assert.AreEqual(CamusDBErrorCodes.ForeignKeyViolation,
                (await Refused(() => WriteAs(executor, database, name, "UPDATE items SET owner_ref = 900 WHERE id = 1"))).Code, name);
            Assert.AreEqual(CamusDBErrorCodes.ForeignKeyRestrictDelete,
                (await Refused(() => WriteAs(executor, database, name, "DELETE FROM owners WHERE id = 1"))).Code, name);
            await Refused(() => WriteAs(executor, database, name, "UPDATE owners SET ref = 101 WHERE id = 1"));
        }

        // Keys that hold are accepted through every name.
        await WriteAs(executor, database, db, "INSERT INTO children (id, parent_code) VALUES (2, 200)");
        await WriteAs(executor, database, db, "INSERT INTO items (id, owner_ref) VALUES (3, 200)");
        await WriteAs(executor, database, db, "UPDATE children SET parent_code = 200 WHERE id = 1");
        await WriteAs(executor, database, db, "DELETE FROM parents WHERE id = 1");

        Assert.AreEqual(3, (await QueryAs(executor, database, db + "@v1", "SELECT id FROM items")).Count);
        Assert.AreEqual(1, (await QueryAs(executor, database, db + "@base", "SELECT id FROM parents")).Count);
    }
}
