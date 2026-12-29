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
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// ADD COLUMN and DROP COLUMN in an edition block, on a table of both editions. The column that the block adds
/// is hidden in the previous edition, and the column that it drops is hidden in the new edition. A hidden column
/// is not readable and has no name that SQL can spell, and each write keeps it: an insert gives it its default and
/// an update keeps its value. The completion drops a dropped column, and the rollback drops an added column.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private static List<string> ColumnsOf(List<Dictionary<string, ColumnValue>> rows) =>
        rows.Count == 0 ? [] : rows[0].Keys.OrderBy(k => k, System.StringComparer.Ordinal).ToList();

    private async Task<(string Db, DatabaseDescriptor Database, CommandExecutor Executor)> CreateItemsAsync()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE items (id int64 PRIMARY KEY, name string NULL, legacy string NULL, code string NOT NULL DEFAULT('c0'))");
        await Write(executor, database, "INSERT INTO items (id, name, legacy, code) VALUES (1, 'n1', 'L1', 'k1')");

        return (db, database, executor);
    }

    [Test]
    public async Task AddedColumn_IsHiddenFromThePreviousEdition_AndEachWriteKeepsIt()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1", "ALTER TABLE orders ADD COLUMN region string NOT NULL DEFAULT('eu')");

        // The new edition reads the column, filled for the existing row.
        List<Dictionary<string, ColumnValue>> v1 = await QueryAs(executor, database, db + "@v1", "SELECT * FROM orders");
        Assert.That(ColumnsOf(v1), Is.EqualTo(new[] { "id", "region", "total" }));
        Assert.AreEqual("eu", v1.Single()["region"].StrValue);

        // The previous edition and a request with no edition do not see it, and cannot name it.
        Assert.That(ColumnsOf(await QueryAs(executor, database, db + "@base", "SELECT * FROM orders")), Is.EqualTo(new[] { "id", "total" }));
        Assert.That(ColumnsOf(await QueryAs(executor, database, db, "SELECT * FROM orders")), Is.EqualTo(new[] { "id", "total" }));
        await Refused(() => QueryAs(executor, database, db + "@base", "SELECT region FROM orders"));
        await Refused(() => WriteAs(executor, database, db + "@base", "UPDATE orders SET region = 'us' WHERE id = 1"));

        List<string> fields = (await QueryAs(executor, database, db + "@base", "SHOW COLUMNS FROM orders")).Select(r => r["Field"].StrValue!).ToList();
        Assert.That(fields, Is.EquivalentTo(new[] { "id", "total" }));
        string create = (await QueryAs(executor, database, db + "@base", "SHOW CREATE TABLE orders")).Single()["Create Table"].StrValue!;
        Assert.That(create, Does.Not.Contain("region").And.Not.Contain("#"));
        Assert.That((await QueryAs(executor, database, db + "@v1", "SHOW CREATE TABLE orders")).Single()["Create Table"].StrValue, Does.Contain("region"));

        // An insert of the previous edition, with and with no column list, gives the column its default.
        await WriteAs(executor, database, db + "@base", "INSERT INTO orders VALUES (2, 20)");
        await WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (3, 30)");
        await WriteAs(executor, database, db + "@base", "INSERT INTO orders SELECT 4, 40");

        // A value of the new edition survives an update of the previous edition.
        await WriteAs(executor, database, db + "@v1", "INSERT INTO orders (id, total, region) VALUES (5, 50, 'us')");
        await WriteAs(executor, database, db + "@base", "UPDATE orders SET total = 51 WHERE id = 5");

        Dictionary<long, string?> regions = (await QueryAs(executor, database, db + "@v1", "SELECT id, region FROM orders"))
            .ToDictionary(r => r["id"].LongValue, r => r["region"].StrValue);
        Assert.That(regions, Is.EqualTo(new Dictionary<long, string?> { [1] = "eu", [2] = "eu", [3] = "eu", [4] = "eu", [5] = "us" }));
        Assert.AreEqual(51, (await QueryAs(executor, database, db + "@v1", "SELECT total FROM orders WHERE id = 5")).Single()["total"].LongValue);

        // A name qualified with the table name follows the same rule: each edition reads its own columns.
        await WriteAs(executor, database, db + "@v1", "UPDATE orders SET total = orders.total + 1 WHERE orders.region = 'us'");
        await WriteAs(executor, database, db + "@base", "UPDATE orders SET total = orders.total + 1 WHERE orders.id = 5");
        Assert.AreEqual(53, (await QueryAs(executor, database, db + "@base", "SELECT total FROM orders WHERE id = 5")).Single()["total"].LongValue);
        await Refused(() => WriteAs(executor, database, db + "@base", "UPDATE orders SET total = 0 WHERE orders.region = 'us'"));
        await Refused(() => WriteAs(executor, database, db + "@base", "DELETE FROM orders WHERE orders.region = 'us'"));

        // The refusal does not depend on a row: no order has the id 99.
        foreach (string sql in new[]
        {
            "UPDATE orders SET total = 0 WHERE id = 99 AND region = 'us'",
            "UPDATE orders SET total = length(region) WHERE id = 99",
            "DELETE FROM orders WHERE id = 99 AND region = 'us'",
            "INSERT INTO orders (id, total) SELECT id, total FROM orders WHERE id = 99 ON CONFLICT (id) DO UPDATE SET total = 0 WHERE region = 'us'",
            "INSERT INTO orders (id, region) SELECT id, 'us' FROM orders WHERE id = 99",
            "UPSERT INTO orders (id, region) SELECT id, 'us' FROM orders WHERE id = 99",
        })
        {
            await WriteAs(executor, database, db + "@v1", sql);
            await Refused(() => WriteAs(executor, database, db + "@base", sql));
        }

        // After the completion a request with no edition reads the column.
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
        Assert.That(ColumnsOf(await QueryAs(executor, database, db, "SELECT * FROM orders WHERE id = 5")), Is.EqualTo(new[] { "id", "region", "total" }));
    }

    [Test]
    public async Task AddedColumn_IsDropped_ByTheRollback()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1", "ALTER TABLE orders ADD COLUMN region string DEFAULT('eu')");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO orders (id, total, region) VALUES (2, 20, 'us')");

        ExecuteDDLSQLResult result = await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        Assert.That(result.Warning, Does.Contain("orders.region"));
        Assert.That(database.SharedSchema.Tables["orders"].Columns!.Select(c => c.Name), Is.EquivalentTo(new[] { "id", "total" }));
        Assert.That(ColumnsOf(await QueryAs(executor, database, db, "SELECT * FROM orders WHERE id = 2")), Is.EqualTo(new[] { "id", "total" }));
    }

    [Test]
    public async Task DroppedColumn_IsReadByThePreviousEdition_UntilTheCompletion()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        await Block(executor, database, "v1", "ALTER TABLE items DROP COLUMN legacy", "ALTER TABLE items DROP COLUMN code");

        Assert.That(ColumnsOf(await QueryAs(executor, database, db + "@v1", "SELECT * FROM items")), Is.EqualTo(new[] { "id", "name" }));
        await Refused(() => QueryAs(executor, database, db + "@v1", "SELECT legacy FROM items"));

        List<Dictionary<string, ColumnValue>> previous = await QueryAs(executor, database, db + "@base", "SELECT * FROM items");
        Assert.That(ColumnsOf(previous), Is.EqualTo(new[] { "code", "id", "legacy", "name" }));
        Assert.AreEqual("L1", previous.Single()["legacy"].StrValue);

        // A write of the new edition gives the dropped columns their defaults, and keeps them on an update.
        await WriteAs(executor, database, db + "@v1", "INSERT INTO items VALUES (2, 'n2')");
        await WriteAs(executor, database, db + "@v1", "UPDATE items SET name = 'x' WHERE id = 1");

        Dictionary<long, Dictionary<string, ColumnValue>> rows = (await QueryAs(executor, database, db + "@base", "SELECT * FROM items"))
            .ToDictionary(r => r["id"].LongValue);
        Assert.AreEqual("x", rows[1]["name"].StrValue);
        Assert.AreEqual("L1", rows[1]["legacy"].StrValue);
        Assert.AreEqual("k1", rows[1]["code"].StrValue);
        Assert.AreEqual(ColumnType.Null, rows[2]["legacy"].Type);
        Assert.AreEqual("c0", rows[2]["code"].StrValue);

        // An ordinary change of the table waits for the end of the edition.
        CamusDBException touched = await Refused(() => Ddl(executor, database, "ALTER TABLE items ADD COLUMN extra string NULL"));
        Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, touched.Code);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        Assert.That(database.SharedSchema.Tables["items"].Columns!.Select(c => c.Name), Is.EquivalentTo(new[] { "id", "name" }));
        Assert.That(ColumnsOf(await QueryAs(executor, database, db, "SELECT * FROM items WHERE id = 1")), Is.EqualTo(new[] { "id", "name" }));
    }

    [Test]
    public async Task DroppedColumn_GetsItsNameAndValuesBack_ByTheRollback()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        await Block(executor, database, "v1", "ALTER TABLE items DROP COLUMN legacy");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO items (id, name) VALUES (2, 'n2')");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        Assert.IsFalse(database.SharedSchema.Tables["items"].Columns!.Any(c => EditionNames.IsHidden(c.Name)));
        Dictionary<long, Dictionary<string, ColumnValue>> rows = (await QueryAs(executor, database, db, "SELECT * FROM items"))
            .ToDictionary(r => r["id"].LongValue);
        Assert.AreEqual("L1", rows[1]["legacy"].StrValue);
        Assert.AreEqual(ColumnType.Null, rows[2]["legacy"].Type);
    }

    [Test]
    public async Task ColumnRenamedAndNameTakenByANewColumn_EachEditionReadsItsOwnColumn()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        // Transactional DDL refuses ADD COLUMN with a default after another change of the same table in one
        // transaction, so the new column is nullable with no default.
        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME COLUMN total TO amount",
            "ALTER TABLE orders ADD COLUMN total string NULL");

        Dictionary<string, ColumnValue> v1 = (await QueryAs(executor, database, db + "@v1", "SELECT * FROM orders")).Single();
        Assert.AreEqual(10, v1["amount"].LongValue);
        Assert.AreEqual(ColumnType.Null, v1["total"].Type);

        Dictionary<string, ColumnValue> previous = (await QueryAs(executor, database, db + "@base", "SELECT * FROM orders")).Single();
        Assert.That(previous.Keys, Is.EquivalentTo(new[] { "id", "total" }));
        Assert.AreEqual(10, previous["total"].LongValue);

        await WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 20)");
        await WriteAs(executor, database, db + "@v1", "UPDATE orders SET total = 'checked' WHERE id = 2");

        Assert.AreEqual(20, (await QueryAs(executor, database, db + "@base", "SELECT total FROM orders WHERE id = 2")).Single()["total"].LongValue);
        Dictionary<string, ColumnValue> two = (await QueryAs(executor, database, db + "@v1", "SELECT amount, total FROM orders WHERE id = 2")).Single();
        Assert.AreEqual(20, two["amount"].LongValue);
        Assert.AreEqual("checked", two["total"].StrValue);
    }

    [Test]
    public async Task ColumnChangesInABlock_ThatAnEditionCannotWrite_AreRefused()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();
        await Ddl(executor, database, "CREATE TABLE tagged (id int64 PRIMARY KEY, tag string NOT NULL, label string NULL)");
        await Ddl(executor, database, "CREATE INDEX tagged_label ON tagged (label)");

        CamusDBException addNotNull = await Refused(() => Block(executor, database, "v1", "ALTER TABLE orders ADD COLUMN region string NOT NULL"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, addNotNull.Code);
        Assert.That(addNotNull.Message, Does.Contain("needs a DEFAULT"));

        CamusDBException dropNotNull = await Refused(() => Block(executor, database, "v1", "ALTER TABLE tagged DROP COLUMN tag"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, dropNotNull.Code);
        Assert.That(dropNotNull.Message, Does.Contain("NOT NULL with no default"));

        CamusDBException dropIndexed = await Refused(() => Block(executor, database, "v1", "ALTER TABLE tagged DROP COLUMN label"));
        Assert.That(dropIndexed.Message, Does.Contain("part of an index"));

        CamusDBException dropKey = await Refused(() => Block(executor, database, "v1", "ALTER TABLE tagged DROP COLUMN id"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, dropKey.Code);

        Assert.IsNull(database.SharedSchema.Editions?.Migration);
        Assert.IsFalse(database.SharedSchema.Tables.Values.SelectMany(t => t.Columns!).Any(c => EditionNames.IsHidden(c.Name)));
    }
}
