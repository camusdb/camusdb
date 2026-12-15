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

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>ADD COLUMN … USING (expr)</c> and <c>DROP COLUMN … DOWN USING (expr)</c> in an edition block. A write of the
/// edition that does not see the column gives it the value of the expression: an insert always, and an update when
/// it changed a column that the expression reads. The fill gives the added column the value for each older row.
/// The completion and the rollback clear the expressions of the columns that stay.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private static Dictionary<long, Dictionary<string, ColumnValue>> ById(List<Dictionary<string, ColumnValue>> rows) =>
        rows.ToDictionary(r => r["id"].LongValue);

    [Test]
    public async Task AddColumnUsing_IsComputedByThePreviousEdition_AndFilledForOlderRows()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        await Block(executor, database, "v1", "ALTER TABLE items ADD COLUMN shout string NOT NULL USING (upper(coalesce(name, legacy, 'none')))");

        // The fill computed the column for the row written before it.
        Assert.AreEqual("N1", (await QueryAs(executor, database, db + "@v1", "SELECT shout FROM items WHERE id = 1")).Single()["shout"].StrValue);

        // An insert of the previous edition computes it, with and with no column list.
        await WriteAs(executor, database, db + "@base", "INSERT INTO items (id, name) VALUES (2, 'n2')");
        await WriteAs(executor, database, db + "@base", "INSERT INTO items VALUES (3, NULL, 'l3', 'k3')");

        // An update of the previous edition that changes a column the expression reads computes it again.
        await WriteAs(executor, database, db + "@base", "UPDATE items SET name = 'renamed' WHERE id = 1");

        // A value that the new edition wrote stays through an update of an unrelated column.
        await WriteAs(executor, database, db + "@v1", "INSERT INTO items (id, name, shout) VALUES (4, 'n4', 'custom')");
        await WriteAs(executor, database, db + "@base", "UPDATE items SET code = 'k9' WHERE id = 4");

        // An upsert of the previous edition computes it on both of its paths.
        await WriteAs(executor, database, db + "@base", "INSERT INTO items (id, name) VALUES (5, 'n5') ON CONFLICT (id) DO UPDATE SET name = 'x'");
        await WriteAs(executor, database, db + "@base", "INSERT INTO items (id, name) VALUES (2, 'n2') ON CONFLICT (id) DO UPDATE SET name = 'again'");

        Dictionary<long, Dictionary<string, ColumnValue>> rows = ById(await QueryAs(executor, database, db + "@v1", "SELECT id, shout FROM items"));
        Assert.AreEqual("RENAMED", rows[1]["shout"].StrValue);
        Assert.AreEqual("AGAIN", rows[2]["shout"].StrValue);
        Assert.AreEqual("L3", rows[3]["shout"].StrValue);
        Assert.AreEqual("custom", rows[4]["shout"].StrValue);
        Assert.AreEqual("N5", rows[5]["shout"].StrValue);

        // The previous edition does not see the column.
        Assert.That(ColumnsOf(await QueryAs(executor, database, db + "@base", "SELECT * FROM items WHERE id = 1")), Is.EqualTo(new[] { "code", "id", "legacy", "name" }));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        TableColumnSchema shout = database.SharedSchema.Tables["items"].Columns!.Single(c => c.Name == "shout");
        Assert.IsNull(shout.UsingExpression);
        Assert.IsTrue(shout.NotNull);

        // After the completion a write that leaves the column out is refused by NOT NULL, as for any column.
        CamusDBException missing = await Refused(() => WriteAs(executor, database, db, "INSERT INTO items (id, name) VALUES (6, 'n6')"));
        Assert.AreEqual(CamusDBErrorCodes.NotNullViolation, missing.Code);
    }

    [Test]
    public async Task AddColumnUsing_WithADefault_FillsOlderRows_AndTheNewEditionGetsTheDefault()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1", "ALTER TABLE orders ADD COLUMN doubled int64 NOT NULL DEFAULT (0) USING (total * 2)");

        await WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 7)");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO orders (id, total) VALUES (3, 5)");

        Dictionary<long, Dictionary<string, ColumnValue>> rows = ById(await QueryAs(executor, database, db + "@v1", "SELECT id, doubled FROM orders"));
        Assert.AreEqual(20, rows[1]["doubled"].LongValue);
        Assert.AreEqual(14, rows[2]["doubled"].LongValue);
        Assert.AreEqual(0, rows[3]["doubled"].LongValue);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        TableColumnSchema doubled = database.SharedSchema.Tables["orders"].Columns!.Single(c => c.Name == "doubled");
        Assert.IsNull(doubled.UsingExpression);
        Assert.AreEqual(0, doubled.DefaultValue!.LongValue);
    }

    [Test]
    public async Task AlterColumnType_GivesEachEditionItsOwnColumn_AndTheCompletionKeepsTheNewType()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1", "ALTER TABLE orders ALTER COLUMN total TYPE string USING (CAST(total AS string)) DOWN USING (CAST(total AS int64))");

        // Each edition reads the column under its name, with its own type.
        Assert.AreEqual("10", (await QueryAs(executor, database, db + "@v1", "SELECT total FROM orders WHERE id = 1")).Single()["total"].StrValue);
        Assert.AreEqual(10, (await QueryAs(executor, database, db + "@base", "SELECT total FROM orders WHERE id = 1")).Single()["total"].LongValue);
        Assert.That(ColumnsOf(await QueryAs(executor, database, db + "@v1", "SELECT * FROM orders")), Is.EqualTo(new[] { "id", "total" }));
        Assert.That(ColumnsOf(await QueryAs(executor, database, db + "@base", "SELECT * FROM orders")), Is.EqualTo(new[] { "id", "total" }));

        // A write of each edition computes the column of the other edition.
        await WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 7)");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO orders (id, total) VALUES (3, '42')");
        await WriteAs(executor, database, db + "@base", "UPDATE orders SET total = 8 WHERE id = 2");
        await WriteAs(executor, database, db + "@v1", "UPDATE orders SET total = '9' WHERE id = 1");

        Dictionary<long, Dictionary<string, ColumnValue>> newer = ById(await QueryAs(executor, database, db + "@v1", "SELECT id, total FROM orders"));
        Assert.AreEqual("9", newer[1]["total"].StrValue);
        Assert.AreEqual("8", newer[2]["total"].StrValue);
        Assert.AreEqual("42", newer[3]["total"].StrValue);

        Dictionary<long, Dictionary<string, ColumnValue>> older = ById(await QueryAs(executor, database, db + "@base", "SELECT id, total FROM orders"));
        Assert.AreEqual(9, older[1]["total"].LongValue);
        Assert.AreEqual(8, older[2]["total"].LongValue);
        Assert.AreEqual(42, older[3]["total"].LongValue);

        // A value that the down expression cannot convert fails the write of the new edition.
        CamusDBException failed = await Refused(() => WriteAs(executor, database, db + "@v1", "INSERT INTO orders (id, total) VALUES (4, 'many')"));
        Assert.AreEqual(CamusDBErrorCodes.ComputedColumnValueInvalid, failed.Code);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        List<TableColumnSchema> columns = database.SharedSchema.Tables["orders"].Columns!;
        Assert.That(columns.Select(c => c.Name), Is.EqualTo(new[] { "id", "total" }));
        Assert.AreEqual(ColumnType.String, columns[1].Type);
        Assert.IsNull(columns[1].UsingExpression);

        Dictionary<long, Dictionary<string, ColumnValue>> after = ById(await QueryAs(executor, database, db, "SELECT id, total FROM orders"));
        Assert.AreEqual("9", after[1]["total"].StrValue);
        Assert.AreEqual("42", after[3]["total"].StrValue);
    }

    [Test]
    public async Task SetNotNullUsing_ReplacesNullForTheNewEdition_AndThePreviousEditionKeepsWritingNull()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Write(executor, database, "INSERT INTO orders (id, total) VALUES (2, NULL)");

        CamusDBException outside = await Refused(() => Ddl(executor, database, "ALTER TABLE orders ALTER COLUMN total SET NOT NULL USING (coalesce(total, 0))"));
        Assert.That(outside.Message, Does.Contain("BEGIN EDITION"));

        CamusDBException plain = await Refused(() => Block(executor, database, "v1", "ALTER TABLE orders ALTER COLUMN total SET NOT NULL"));
        Assert.AreEqual(CamusDBErrorCodes.StatementNotAllowedInTransaction, plain.Code);

        CamusDBException already = await Refused(() => Block(executor, database, "v1", "ALTER TABLE orders ALTER COLUMN id SET NOT NULL USING (id)"));
        Assert.That(already.Message, Does.Contain("NOT NULL already"));

        await Block(executor, database, "v1", "ALTER TABLE orders ALTER COLUMN total SET NOT NULL USING (coalesce(total, 0))");

        // A NULL of the previous edition reads 0 in the new edition, and a value of the new edition reads the same
        // in the previous edition.
        await WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (3, NULL)");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO orders (id, total) VALUES (4, 40)");

        CamusDBException notNull = await Refused(() => WriteAs(executor, database, db + "@v1", "INSERT INTO orders (id, total) VALUES (5, NULL)"));
        Assert.AreEqual(CamusDBErrorCodes.NotNullViolation, notNull.Code);

        Dictionary<long, Dictionary<string, ColumnValue>> newer = ById(await QueryAs(executor, database, db + "@v1", "SELECT id, total FROM orders"));
        Assert.AreEqual(10, newer[1]["total"].LongValue);
        Assert.AreEqual(0, newer[2]["total"].LongValue);
        Assert.AreEqual(0, newer[3]["total"].LongValue);
        Assert.AreEqual(40, newer[4]["total"].LongValue);

        Dictionary<long, Dictionary<string, ColumnValue>> older = ById(await QueryAs(executor, database, db + "@base", "SELECT id, total FROM orders"));
        Assert.AreEqual(ColumnType.Null, older[2]["total"].Type);
        Assert.AreEqual(ColumnType.Null, older[3]["total"].Type);
        Assert.AreEqual(40, older[4]["total"].LongValue);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        TableColumnSchema total = database.SharedSchema.Tables["orders"].Columns!.Single(c => c.Name == "total");
        Assert.IsTrue(total.NotNull);
        Assert.AreEqual(ColumnType.Integer64, total.Type);
        Assert.IsNull(total.UsingExpression);
        Assert.AreEqual(0, ById(await QueryAs(executor, database, db, "SELECT id, total FROM orders"))[3]["total"].LongValue);
    }

    [Test]
    public async Task AlterColumnType_Rollback_KeepsTheOldColumnAndItsValues()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        await Block(executor, database, "v1", "ALTER TABLE items ALTER COLUMN code TYPE string(8) USING (upper(code)) DOWN USING (lower(code))");

        // The constant default converts to the new type, and the new edition uses it.
        await WriteAs(executor, database, db + "@v1", "INSERT INTO items (id, name) VALUES (2, 'n2')");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO items (id, name, code) VALUES (3, 'n3', 'NEW')");

        Assert.AreEqual("K1", (await QueryAs(executor, database, db + "@v1", "SELECT code FROM items WHERE id = 1")).Single()["code"].StrValue);

        Dictionary<long, Dictionary<string, ColumnValue>> older = ById(await QueryAs(executor, database, db + "@base", "SELECT id, code FROM items"));
        Assert.AreEqual("k1", older[1]["code"].StrValue);
        Assert.AreEqual("c0", older[2]["code"].StrValue);
        Assert.AreEqual("new", older[3]["code"].StrValue);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        List<TableColumnSchema> columns = database.SharedSchema.Tables["items"].Columns!;
        Assert.That(columns.Select(c => c.Name), Is.EquivalentTo(new[] { "id", "name", "legacy", "code" }));
        TableColumnSchema code = columns.Single(c => c.Name == "code");
        Assert.IsNull(code.MaxLength);
        Assert.IsNull(code.UsingExpression);

        Dictionary<long, Dictionary<string, ColumnValue>> rows = ById(await QueryAs(executor, database, db, "SELECT id, code FROM items"));
        Assert.AreEqual("k1", rows[1]["code"].StrValue);
        Assert.AreEqual("c0", rows[2]["code"].StrValue);
        Assert.AreEqual("new", rows[3]["code"].StrValue);
    }

    [Test]
    public async Task AlterColumnType_OnAColumnThatTheCompletionCannotDrop_IsRefused()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        await Ddl(executor, database, "CREATE INDEX items_name ON items (name)");
        await Ddl(executor, database, "CREATE TABLE stamped (id int64 PRIMARY KEY, at datetime NULL DEFAULT (now()), expires datetime NULL)");
        await Ddl(executor, database, "ALTER TABLE stamped SET (ttl_expiration_expression = 'expires')");

        async Task<string> RefusedBlock(string sql)
        {
            CamusDBException e = await Refused(() => Block(executor, database, "v1", sql));
            Assert.IsNull(database.SharedSchema.Editions?.Migration);
            return e.Message;
        }

        CamusDBException outside = await Refused(() => Ddl(executor, database, "ALTER TABLE items ALTER COLUMN legacy TYPE string(4) USING (legacy) DOWN USING (legacy)"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, outside.Code);
        Assert.That(outside.Message, Does.Contain("BEGIN EDITION"));

        Assert.That(await RefusedBlock("ALTER TABLE items ALTER COLUMN id TYPE string USING (CAST(id AS string)) DOWN USING (CAST(id AS int64))"), Does.Contain("primary key"));
        Assert.That(await RefusedBlock("ALTER TABLE items ALTER COLUMN legacy TYPE string USING (legacy) DOWN USING (legacy)"), Does.Contain("already has this type"));
        Assert.That(await RefusedBlock("ALTER TABLE items ALTER COLUMN code TYPE int64 USING (length(code)) DOWN USING (CAST(code AS string))"), Does.Contain("default"));
        Assert.That(await RefusedBlock("ALTER TABLE items ALTER COLUMN legacy TYPE int64 USING (legacy) DOWN USING (CAST(legacy AS string))"), Does.Contain("cannot be stored"));
        Assert.That(await RefusedBlock("ALTER TABLE items ALTER COLUMN legacy TYPE int64 USING (length(legacy)) DOWN USING (legacy)"), Does.Contain("cannot be stored"));
        Assert.That(await RefusedBlock("ALTER TABLE stamped ALTER COLUMN at TYPE string USING (CAST(at AS string)) DOWN USING (CAST(at AS datetime))"), Does.Contain("function default"));
        Assert.That(await RefusedBlock("ALTER TABLE stamped ALTER COLUMN expires TYPE string USING (CAST(expires AS string)) DOWN USING (CAST(expires AS datetime))"), Does.Contain("TTL"));

        Assert.That(database.SharedSchema.Tables["items"].Columns!.Select(c => c.Name), Is.EquivalentTo(new[] { "id", "name", "legacy", "code" }));
        Assert.IsFalse(database.SharedSchema.Tables["items"].Columns!.Any(c => c.UsingExpression is not null));
    }

    [Test]
    public async Task DropColumnDownUsing_IsComputedByTheNewEdition_AndTheRollbackKeepsTheValues()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        await Block(executor, database, "v1", "ALTER TABLE items DROP COLUMN code DOWN USING (upper(name))");

        Assert.That(ColumnsOf(await QueryAs(executor, database, db + "@v1", "SELECT * FROM items")), Is.EqualTo(new[] { "id", "legacy", "name" }));

        // An insert of the new edition computes the dropped column; an update computes it again only when it changes
        // a column that the expression reads.
        await WriteAs(executor, database, db + "@v1", "INSERT INTO items (id, name) VALUES (2, 'n2')");
        await WriteAs(executor, database, db + "@v1", "UPDATE items SET name = 'abc' WHERE id = 1");
        await WriteAs(executor, database, db + "@v1", "UPDATE items SET legacy = 'z' WHERE id = 2");

        Dictionary<long, Dictionary<string, ColumnValue>> previous = ById(await QueryAs(executor, database, db + "@base", "SELECT id, code FROM items"));
        Assert.AreEqual("ABC", previous[1]["code"].StrValue);
        Assert.AreEqual("N2", previous[2]["code"].StrValue);

        // The column is NOT NULL: a NULL from the expression fails the write and names the expression.
        CamusDBException failed = await Refused(() => WriteAs(executor, database, db + "@v1", "INSERT INTO items (id) VALUES (3)"));
        Assert.AreEqual(CamusDBErrorCodes.ComputedColumnValueInvalid, failed.Code);
        Assert.That(failed.Message, Does.Contain("DOWN USING").And.Contain("'v1'").And.Contain("'items'").And.Contain("'code'"));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        TableColumnSchema code = database.SharedSchema.Tables["items"].Columns!.Single(c => c.Name == "code");
        Assert.IsNull(code.UsingExpression);

        Dictionary<long, Dictionary<string, ColumnValue>> rows = ById(await QueryAs(executor, database, db, "SELECT id, code FROM items"));
        Assert.AreEqual("ABC", rows[1]["code"].StrValue);
        Assert.AreEqual("N2", rows[2]["code"].StrValue);
        Assert.IsFalse(rows.ContainsKey(3));
    }

    [Test]
    public async Task Rollback_OfABlockThatAddsAndDropsColumns_KeepsTheValuesOfTheDroppedColumn()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        await Block(executor, database, "v1",
            "ALTER TABLE items DROP COLUMN legacy",
            "ALTER TABLE items ADD COLUMN extra string NULL");

        await WriteAs(executor, database, db + "@base", "INSERT INTO items (id, name, legacy) VALUES (2, 'n2', 'L2')");

        // The rollback drops the added column with a row rewrite while the dropped column has a hidden name.
        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        Dictionary<long, Dictionary<string, ColumnValue>> rows = ById(await QueryAs(executor, database, db, "SELECT id, legacy FROM items"));
        Assert.AreEqual("L1", rows[1]["legacy"].StrValue);
        Assert.AreEqual("L2", rows[2]["legacy"].StrValue);
    }

    [Test]
    public async Task AddColumnUsing_ThatFailsOnARow_FailsTheWriteOrTheBlock()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1", "ALTER TABLE orders ADD COLUMN ratio int64 NULL USING (100 / total)");
        Assert.AreEqual(10, (await QueryAs(executor, database, db + "@v1", "SELECT ratio FROM orders WHERE id = 1")).Single()["ratio"].LongValue);

        CamusDBException divided = await Refused(() => WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 0)"));
        Assert.AreEqual(CamusDBErrorCodes.ComputedColumnValueInvalid, divided.Code);
        Assert.That(divided.Message, Does.Contain("USING").And.Contain("'base'").And.Contain("'ratio'").And.Contain("Division by zero"));

        // The fill fails on a row that the expression cannot compute, and the block takes the column back.
        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");
        await Write(executor, database, "INSERT INTO orders (id, total) VALUES (3, 0)");

        CamusDBException fill = await Refused(() => Block(executor, database, "v2", "ALTER TABLE orders ADD COLUMN ratio int64 NULL USING (100 / total)"));
        Assert.AreEqual(CamusDBErrorCodes.ComputedColumnValueInvalid, fill.Code);
        Assert.That(database.SharedSchema.Tables["orders"].Columns!.Select(c => c.Name), Is.EquivalentTo(new[] { "id", "total" }));
        Assert.IsNull(database.SharedSchema.Editions?.Migration);
    }

    [Test]
    public async Task ColumnExpressions_ThatNoWriteCouldCompute_AreRefused()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        async Task<CamusDBException> RefusedBlock(params string[] statements)
        {
            CamusDBException e = await Refused(() => Block(executor, database, "v1", statements));
            Assert.IsNull(database.SharedSchema.Editions?.Migration);
            return e;
        }

        CamusDBException outside = await Refused(() => Ddl(executor, database, "ALTER TABLE items ADD COLUMN shout string NULL USING (upper(name))"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, outside.Code);
        Assert.That(outside.Message, Does.Contain("BEGIN EDITION"));

        CamusDBException outsideDrop = await Refused(() => Ddl(executor, database, "ALTER TABLE items DROP COLUMN legacy DOWN USING (name)"));
        Assert.That(outsideDrop.Message, Does.Contain("BEGIN EDITION"));

        CamusDBException create = await Refused(() => Ddl(executor, database, "CREATE TABLE other (id int64 PRIMARY KEY, x int64 NULL USING (id))"));
        Assert.That(create.Message, Does.Contain("CREATE TABLE"));

        Assert.That((await RefusedBlock("ALTER TABLE items ADD COLUMN serial int64 GENERATED ALWAYS AS IDENTITY USING (id)")).Message, Does.Contain("sequence"));
        Assert.That((await RefusedBlock("ALTER TABLE items ADD COLUMN noise float64 NULL USING (random())")).Message, Does.Contain("cannot be part of a USING expression"));
        Assert.That((await RefusedBlock("ALTER TABLE items ADD COLUMN flag bool NULL USING (name)")).Message, Does.Contain("cannot be stored"));
        Assert.That((await RefusedBlock("ALTER TABLE items ADD COLUMN shout string NULL USING (upper(missing))")).Message, Does.Contain("does not exist"));
        Assert.That((await RefusedBlock("ALTER TABLE items DROP COLUMN legacy DOWN USING (legacy)")).Message, Does.Contain("itself"));

        Assert.That((await RefusedBlock(
            "CREATE TABLE fresh (id int64 PRIMARY KEY, a string NULL)",
            "ALTER TABLE fresh ADD COLUMN b string NULL USING (a)")).Message, Does.Contain("created in this edition block"));

        Assert.That((await RefusedBlock(
            "ALTER TABLE items ADD COLUMN added string NULL",
            "ALTER TABLE items ADD COLUMN shout string NULL USING (upper(added))")).Message, Does.Contain("added in this edition block"));

        Assert.That((await RefusedBlock(
            "ALTER TABLE items ADD COLUMN shout string NULL USING (upper(name))",
            "ALTER TABLE items DROP COLUMN name")).Message, Does.Contain("USING expression of column 'shout' reads it"));

        Assert.IsFalse(database.SharedSchema.Tables["items"].Columns!.Any(c => EditionNames.IsHidden(c.Name) || c.UsingExpression is not null));
        Assert.That(database.SharedSchema.Tables["items"].Columns!.Select(c => c.Name), Is.EquivalentTo(new[] { "id", "name", "legacy", "code" }));
    }

    /// <summary>
    /// A type change whose expressions lose information: <c>down(up(x))</c> differs from <c>x</c>. A write of either
    /// edition that does not set the changed column keeps both stored values, so neither edition reads a value that
    /// went through both expressions. A write of the changed column sets the other side through its expression.
    /// </summary>
    [Test]
    public async Task LossyTypeChange_AnUpdateOfAnotherColumn_KeepsTheValueOfEachEdition()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        await Ddl(executor, database, "CREATE TABLE prices (id int64 PRIMARY KEY, amount float64 NOT NULL, note string NULL)");
        await Write(executor, database, "INSERT INTO prices (id, amount, note) VALUES (1, 10.75, 'a')");

        await Block(executor, database, "v1",
            "ALTER TABLE prices ALTER COLUMN amount TYPE int64 USING (CAST(amount AS int64)) DOWN USING (CAST(amount AS float64))");

        long converted = (await QueryAs(executor, database, db + "@v1", "SELECT amount FROM prices WHERE id = 1")).Single()["amount"].LongValue;
        Assert.AreNotEqual(10.75, (double)converted, "precondition: the conversion loses the fraction");

        async Task<(double Previous, long New)> Amounts()
        {
            double previous = (await QueryAs(executor, database, db + "@base", "SELECT amount FROM prices WHERE id = 1")).Single()["amount"].FloatValue;
            long next = (await QueryAs(executor, database, db + "@v1", "SELECT amount FROM prices WHERE id = 1")).Single()["amount"].LongValue;
            return (previous, next);
        }

        await WriteAs(executor, database, db + "@v1", "UPDATE prices SET note = 'b' WHERE id = 1");
        Assert.AreEqual((10.75, converted), await Amounts(), "a new-edition update of another column keeps the previous value");

        await WriteAs(executor, database, db + "@base", "UPDATE prices SET note = 'c' WHERE id = 1");
        Assert.AreEqual((10.75, converted), await Amounts(), "a previous-edition update of another column keeps the new value");

        await WriteAs(executor, database, db + "@v1", "UPDATE prices SET amount = 12 WHERE id = 1");
        Assert.AreEqual((12.0, 12L), await Amounts(), "a write of the column sets the other side through its expression");
    }
}
