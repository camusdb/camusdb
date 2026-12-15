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
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The objects that depend on a column that an edition block changes: the indexes, the CHECK constraints and the
/// views that read it, and the dependents that a type change refuses.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    /// <summary>
    /// A rollback gives a renamed column its previous name through a hidden name. A CHECK that reads the column must
    /// keep its condition through both renames, and read the column again under its previous name.
    /// </summary>
    [Test]
    public async Task Rollback_OfARenamedColumnThatACheckReads_KeepsTheCheck()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        string db = database.Name;

        await Ddl(executor, database, "CREATE TABLE limits (id int64 PRIMARY KEY, val int64 NULL, CHECK (val > 0))");
        await Block(executor, database, "v1", "ALTER TABLE limits RENAME COLUMN val TO amount");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        Assert.AreEqual("RolledBack", (await Editions(executor, database))["v1"]["state"].StrValue);

        await Write(executor, database, "INSERT INTO limits (id, val) VALUES (1, 10)");
        CamusDBException e = await Refused(() => Write(executor, database, "INSERT INTO limits (id, val) VALUES (2, -10)"));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, e.Code);

        Assert.AreEqual(1, (await QueryAs(executor, database, db, "SELECT val FROM limits")).Count);
    }

    private const string AmountToString =
        "ALTER TABLE prices ALTER COLUMN amount TYPE string USING (CAST(amount AS string)) DOWN USING (CAST(amount AS int64))";

    /// <summary>A table with a plain index and a covering index over the column that the type change changes.</summary>
    private async Task<(string Db, DatabaseDescriptor Database, CommandExecutor Executor)> CreatePricesAsync()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE prices (id int64 PRIMARY KEY, sku string NULL, amount int64 NULL)");
        await Ddl(executor, database, "CREATE INDEX prices_amount ON prices (amount)");
        await Ddl(executor, database, "CREATE INDEX prices_sku ON prices (sku) INCLUDE (amount)");
        await Write(executor, database, "INSERT INTO prices (id, sku, amount) VALUES (1, 'a', 10), (2, 'b', 20)");

        return (db, database, executor);
    }

    private static async Task<List<string>> IndexNames(CommandExecutor executor, DatabaseDescriptor database, string name, string table) =>
        (await QueryAs(executor, database, name, "SHOW INDEXES FROM " + table))
            .Select(row => row["Key_name"].StrValue!).OrderBy(n => n, StringComparer.Ordinal).ToList();

    private static async Task<string> ExplainAs(CommandExecutor executor, DatabaseDescriptor database, string name, string sql) =>
        string.Join("\n", (await QueryAs(executor, database, name, "EXPLAIN " + sql))
            .Select(row => row["node"].StrValue + "(" + row["detail"].StrValue + ")"));

    private static async Task<long[]> IdsAs(CommandExecutor executor, DatabaseDescriptor database, string name, string sql) =>
        (await QueryAs(executor, database, name, sql)).Select(row => row["id"].LongValue).OrderBy(id => id).ToArray();

    /// <summary>
    /// A type change copies each index of the column over the new column. Each edition finds the index under its
    /// name, reads its own column through it, and sees the writes of the other edition through it.
    /// </summary>
    [Test]
    public async Task TypeChange_OfAnIndexedColumn_CopiesTheIndex_AndEachEditionReadsItsOwn()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Block(executor, database, "v1", AmountToString);

        string[] names = ["prices_amount", "prices_sku", "~pk"];
        CollectionAssert.AreEqual(names, await IndexNames(executor, database, db + "@base", "prices"));
        CollectionAssert.AreEqual(names, await IndexNames(executor, database, db + "@v1", "prices"));

        StringAssert.Contains("prices_amount", await ExplainAs(executor, database, db + "@base", "SELECT id FROM prices WHERE amount = 10"));
        StringAssert.Contains("prices_amount", await ExplainAs(executor, database, db + "@v1", "SELECT id FROM prices WHERE amount = '10'"));

        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@base", "SELECT id FROM prices WHERE amount = 10"));
        CollectionAssert.AreEqual(new long[] { 2 }, await IdsAs(executor, database, db + "@v1", "SELECT id FROM prices WHERE amount = '20'"));

        // A hint names the index of the edition of the request.
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@base", "SELECT id FROM prices@{FORCE_INDEX=prices_amount} WHERE amount = 10"));
        CollectionAssert.AreEqual(new long[] { 2 }, await IdsAs(executor, database, db + "@v1", "SELECT id FROM prices@{FORCE_INDEX=prices_amount} WHERE amount = '20'"));
        StringAssert.Contains("prices_amount", await ExplainAs(executor, database, db + "@v1", "SELECT id FROM prices@{FORCE_INDEX=prices_amount} WHERE amount = '20'"));

        // Each write keeps both indexes: the original over the old column and the copy over the new one.
        await WriteAs(executor, database, db + "@base", "INSERT INTO prices (id, sku, amount) VALUES (3, 'c', 30)");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO prices (id, sku, amount) VALUES (4, 'd', '40')");
        await WriteAs(executor, database, db + "@v1", "UPDATE prices SET amount = '11' WHERE id = 1");

        CollectionAssert.AreEqual(new long[] { 4 }, await IdsAs(executor, database, db + "@base", "SELECT id FROM prices WHERE amount = 40"));
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@base", "SELECT id FROM prices WHERE amount = 11"));
        CollectionAssert.AreEqual(new long[] { 3 }, await IdsAs(executor, database, db + "@v1", "SELECT id FROM prices WHERE amount = '30'"));
        Assert.AreEqual("40", (await QueryAs(executor, database, db + "@v1", "SELECT amount FROM prices WHERE sku = 'd'")).Single()["amount"].StrValue);
        Assert.AreEqual(30, (await QueryAs(executor, database, db + "@base", "SELECT amount FROM prices WHERE sku = 'c'")).Single()["amount"].LongValue);

        List<Dictionary<string, ColumnValue>> changes = await Query(executor, database, "SHOW EDITION 'v1'");
        Assert.That(changes.Select(row => row["kind"].StrValue), Is.SupersetOf(new[] { "replaced_index", "copied_index" }));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        TableSchema prices = database.SharedSchema.Tables["prices"];
        Assert.That(prices.Indexes!.Select(i => i.Name), Is.EquivalentTo(names));
        Assert.That(prices.Columns!.Select(c => c.Name), Is.EquivalentTo(new[] { "id", "sku", "amount" }));
        Assert.AreEqual(ColumnType.String, prices.Columns!.Single(c => c.Name == "amount").Type);

        CollectionAssert.AreEqual(names, await IndexNames(executor, database, db, "prices"));
        StringAssert.Contains("prices_amount", await ExplainAs(executor, database, db, "SELECT id FROM prices WHERE amount = '30'"));
        CollectionAssert.AreEqual(new long[] { 3 }, await IdsAs(executor, database, db, "SELECT id FROM prices WHERE amount = '30'"));
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db, "SELECT id FROM prices WHERE amount = '11'"));
        Assert.AreEqual("40", (await QueryAs(executor, database, db, "SELECT amount FROM prices WHERE sku = 'd'")).Single()["amount"].StrValue);
    }

    /// <summary>
    /// The index renames of a migration are part of the edition data, so after a reopen each edition still finds its
    /// own index under the name, and the completion still drops the original.
    /// </summary>
    [Test]
    public async Task TypeChange_IndexCopies_SurviveAReopen()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Ddl(executor, database, "COMMENT ON INDEX prices.prices_amount IS 'by amount'");
        await Block(executor, database, "v1", AmountToString);

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        database = await executor.OpenDatabase(db);

        string[] names = ["prices_amount", "prices_sku", "~pk"];
        CollectionAssert.AreEqual(names, await IndexNames(executor, database, db + "@base", "prices"));
        CollectionAssert.AreEqual(names, await IndexNames(executor, database, db + "@v1", "prices"));
        StringAssert.Contains("prices_amount", await ExplainAs(executor, database, db + "@base", "SELECT id FROM prices WHERE amount = 10"));
        StringAssert.Contains("prices_amount", await ExplainAs(executor, database, db + "@v1", "SELECT id FROM prices WHERE amount = '10'"));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        TableIndexSchema copy = database.SharedSchema.Tables["prices"].Indexes!.Single(i => i.Name == "prices_amount");
        Assert.AreEqual("by amount", copy.Comment);
        Assert.That(database.SharedSchema.Tables["prices"].Indexes!.Select(i => i.Name), Is.EquivalentTo(names));
        CollectionAssert.AreEqual(new long[] { 2 }, await IdsAs(executor, database, db, "SELECT id FROM prices WHERE amount = '20'"));
    }

    /// <summary>The rollback of a type change drops the index copies and gives each index its name back.</summary>
    [Test]
    public async Task Rollback_OfATypeChange_DropsTheIndexCopies_AndRestoresTheIndexes()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Block(executor, database, "v1", AmountToString);
        await WriteAs(executor, database, db + "@v1", "INSERT INTO prices (id, sku, amount) VALUES (3, 'c', '30')");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        TableSchema prices = database.SharedSchema.Tables["prices"];
        Assert.That(prices.Indexes!.Select(i => i.Name), Is.EquivalentTo(new[] { "prices_amount", "prices_sku", "~pk" }));
        Assert.That(prices.Columns!.Select(c => c.Name), Is.EquivalentTo(new[] { "id", "sku", "amount" }));
        Assert.AreEqual(ColumnType.Integer64, prices.Columns!.Single(c => c.Name == "amount").Type);

        StringAssert.Contains("prices_amount", await ExplainAs(executor, database, db, "SELECT id FROM prices WHERE amount = 30"));
        CollectionAssert.AreEqual(new long[] { 3 }, await IdsAs(executor, database, db, "SELECT id FROM prices WHERE amount = 30"));
        await Write(executor, database, "INSERT INTO prices (id, sku, amount) VALUES (4, 'd', 40)");
        CollectionAssert.AreEqual(new long[] { 4 }, await IdsAs(executor, database, db, "SELECT id FROM prices WHERE amount = 40"));
    }

    /// <summary>
    /// A unique index is copied as a unique index. When the new values break it, the copy fails, the statement fails
    /// with the duplicate, and the block leaves nothing behind.
    /// </summary>
    [Test]
    public async Task TypeChange_WhoseNewValuesBreakAUniqueIndex_FailsTheBlock_AndLeavesNothing()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE tags (id int64 PRIMARY KEY, label string(8) NULL)");
        await Ddl(executor, database, "CREATE UNIQUE INDEX tags_label ON tags (label)");
        await Write(executor, database, "INSERT INTO tags (id, label) VALUES (1, 'a'), (2, 'A')");

        CamusDBException e = await Refused(() => Block(executor, database, "v1",
            "ALTER TABLE tags ALTER COLUMN label TYPE string(16) USING (upper(label)) DOWN USING (lower(label))"));

        Assert.AreEqual(CamusDBErrorCodes.DuplicateUniqueKeyValue, e.Code);
        Assert.That(e.Message, Does.Contain("copy of index 'tags_label'"));

        Assert.IsNull(database.SharedSchema.Editions?.Migration);
        TableSchema tags = database.SharedSchema.Tables["tags"];
        Assert.That(tags.Indexes!.Select(i => i.Name), Is.EquivalentTo(new[] { "tags_label", "~pk" }));
        Assert.That(tags.Columns!.Select(c => c.Name), Is.EquivalentTo(new[] { "id", "label" }));
    }

    /// <summary>
    /// A block that ends without a commit takes the copies of its type change out of the shared schema one at a time,
    /// and statements run between two of these changes. No state in between holds an index over a column that is
    /// gone: such an index has no name for its key, and a table with an index over an expression of the column cannot
    /// be opened. The copies are removed by the rollback of the block, or by the resume of the coordinator when the
    /// block lost the DDL lock and nothing rolled it back.
    /// </summary>
    [Test]
    public async Task TypeChange_OfABlockThatEndsWithNoCommit_RemovesEachIndexCopyBeforeItsColumn([Values] bool byTheResume)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE tags (id int64 PRIMARY KEY, label string(8) NULL)");
        await Ddl(executor, database, "CREATE INDEX tags_label ON tags (label)");
        await Ddl(executor, database, "CREATE INDEX tags_lower ON tags ((lower(label)))");
        await Write(executor, database, "INSERT INTO tags (id, label) VALUES (1, 'Ab'), (2, 'Cd')");

        KvTransaction block = await OpenBlock(executor, database, "v1",
            "ALTER TABLE tags ALTER COLUMN label TYPE string(16) USING (label) DOWN USING (label)");

        TableSchema Tags() => database.SharedSchema.Tables["tags"];
        Assert.AreEqual(3, Tags().Columns!.Count, "the copy of the column is staged");
        Assert.AreEqual(5, Tags().Indexes!.Count, "and the copies of both indexes");

        int changes = 0;
        List<string> broken = [];

        executor.Catalogs.TestFailCheckpointOf = entry =>
        {
            changes++;
            HashSet<string> columns = [IndexKeyExpression.ColumnIdMarker, .. Tags().Columns!.Select(c => c.Id)];

            foreach (TableIndexSchema index in Tags().Indexes!)
            {
                IEnumerable<string> read = (index.ColumnIds ?? []).Concat((index.KeyExpressions ?? []).SelectMany(e => e.ColumnIds));
                if (read.Any(id => !columns.Contains(id)))
                    broken.Add($"{index.Name} after {entry.Op} {entry.FromVersion}->{entry.ToVersion}");
            }

            return false;
        };

        try
        {
            if (byTheResume)
            {
                await ((TransactionSchemaOverlay)block.SchemaChanges!).ReleaseDdlLockForTestsAsync();
                await executor.ResumeCoordinatorForTests.ResumeJobsAsync(database);
            }
            else
                await database.Transactions.RollbackAsync(block);
        }
        finally
        {
            executor.Catalogs.TestFailCheckpointOf = null;
        }

        Assert.Greater(changes, 2, "each copy left by a change of its own");
        CollectionAssert.IsEmpty(broken);
        Assert.AreEqual(2, Tags().Columns!.Count);
        Assert.AreEqual(3, Tags().Indexes!.Count);

        await database.Transactions.RollbackIfNotCompletedAsync(block);
        await Write(executor, database, "INSERT INTO tags (id, label) VALUES (3, 'Ef')");
        Assert.AreEqual(3, (await Query(executor, database, "SELECT id FROM tags")).Count);
    }

    /// <summary>An expression index is copied with its expression typed again for the new column.</summary>
    [Test]
    public async Task TypeChange_CopiesAnExpressionIndex()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE tags (id int64 PRIMARY KEY, label string(8) NULL)");
        await Ddl(executor, database, "CREATE INDEX tags_lower ON tags ((lower(label)))");
        await Write(executor, database, "INSERT INTO tags (id, label) VALUES (1, 'Ab'), (2, 'Cd')");

        await Block(executor, database, "v1", "ALTER TABLE tags ALTER COLUMN label TYPE string(16) USING (label) DOWN USING (label)");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO tags (id, label) VALUES (3, 'EfGh')");

        StringAssert.Contains("tags_lower", await ExplainAs(executor, database, db + "@v1", "SELECT id FROM tags WHERE lower(label) = 'efgh'"));
        CollectionAssert.AreEqual(new long[] { 3 }, await IdsAs(executor, database, db + "@v1", "SELECT id FROM tags WHERE lower(label) = 'efgh'"));
        CollectionAssert.AreEqual(new long[] { 3 }, await IdsAs(executor, database, db + "@base", "SELECT id FROM tags WHERE lower(label) = 'efgh'"));
        CollectionAssert.AreEqual(new long[] { 2 }, await IdsAs(executor, database, db + "@base", "SELECT id FROM tags WHERE lower(label) = 'cd'"));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db, "SELECT id FROM tags WHERE lower(label) = 'ab'"));
        Assert.That(database.SharedSchema.Tables["tags"].Indexes!.Select(i => i.Name), Is.EquivalentTo(new[] { "tags_lower", "~pk" }));
    }

    /// <summary>
    /// A CHECK reads the column of each edition by name. A value that a write computes for the hidden column of the
    /// pair must meet it too, because the other edition reads that value under the name.
    /// </summary>
    [Test]
    public async Task TypeChange_OfAColumnThatACheckReads_ChecksTheValuesOfBothEditions()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE limits (id int64 PRIMARY KEY, val int64 NULL, CHECK (val > 0))");
        await Write(executor, database, "INSERT INTO limits (id, val) VALUES (1, 10)");

        await Block(executor, database, "v1",
            "ALTER TABLE limits ALTER COLUMN val TYPE float64 USING (CAST(val AS float64) - 5) DOWN USING (CAST(val AS int64) + 5)");

        Assert.AreEqual(5.0, (await QueryAs(executor, database, db + "@v1", "SELECT val FROM limits WHERE id = 1")).Single()["val"].FloatValue);

        CamusDBException own = await Refused(() => WriteAs(executor, database, db + "@v1", "INSERT INTO limits (id, val) VALUES (2, -1.5)"));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, own.Code);

        CamusDBException ownBase = await Refused(() => WriteAs(executor, database, db + "@base", "INSERT INTO limits (id, val) VALUES (2, -1)"));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, ownBase.Code);

        // 3 meets the CHECK of the previous edition, and its new value 3 - 5 breaks the CHECK of the new one.
        CamusDBException computed = await Refused(() => WriteAs(executor, database, db + "@base", "INSERT INTO limits (id, val) VALUES (2, 3)"));
        Assert.AreEqual(CamusDBErrorCodes.ComputedColumnValueInvalid, computed.Code);
        Assert.That(computed.Message, Does.Contain("CHECK"));

        await WriteAs(executor, database, db + "@base", "INSERT INTO limits (id, val) VALUES (2, 8)");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO limits (id, val) VALUES (3, 2.0)");
        Assert.AreEqual(7, (await QueryAs(executor, database, db + "@base", "SELECT val FROM limits WHERE id = 3")).Single()["val"].LongValue);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        Assert.That(database.SharedSchema.Tables["limits"].CheckConstraints!.Single().Expression, Does.Contain("val"));
        CamusDBException after = await Refused(() => Write(executor, database, "INSERT INTO limits (id, val) VALUES (4, -2.5)"));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, after.Code);
        await Write(executor, database, "INSERT INTO limits (id, val) VALUES (4, 2.5)");
    }

    /// <summary>The rollback of a type change keeps the CHECK on the old column.</summary>
    [Test]
    public async Task Rollback_OfATypeChange_KeepsTheCheckOnTheOldColumn()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE limits (id int64 PRIMARY KEY, val int64 NULL, CHECK (val > 0))");
        await Block(executor, database, "v1",
            "ALTER TABLE limits ALTER COLUMN val TYPE float64 USING (CAST(val AS float64)) DOWN USING (CAST(val AS int64))");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        TableSchema limits = database.SharedSchema.Tables["limits"];
        Assert.AreEqual("val > 0", limits.CheckConstraints!.Single().Expression);
        Assert.AreEqual(ColumnType.Integer64, limits.Columns!.Single(c => c.Name == "val").Type);

        CamusDBException e = await Refused(() => Write(executor, database, "INSERT INTO limits (id, val) VALUES (1, -1)"));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, e.Code);
        await Write(executor, database, "INSERT INTO limits (id, val) VALUES (1, 1)");
    }

    /// <summary>
    /// A view reads the column of the edition of the request. The completion moves the view to the new column, with
    /// the new type in its column list.
    /// </summary>
    [Test]
    public async Task TypeChange_OfAColumnThatAViewReads_EachEditionReadsItsColumn_AndTheCompletionMovesTheView()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Ddl(executor, database, "CREATE VIEW cheap AS SELECT id, amount FROM prices WHERE id < 10 WITH CHECK OPTION");

        await Block(executor, database, "v1", AmountToString);

        Assert.AreEqual(ColumnType.Integer64, (await QueryAs(executor, database, db + "@base", "SELECT amount FROM cheap WHERE id = 1")).Single()["amount"].Type);
        Assert.AreEqual("10", (await QueryAs(executor, database, db + "@v1", "SELECT amount FROM cheap WHERE id = 1")).Single()["amount"].StrValue);

        // A write through the updatable view writes the column of the edition, and the other edition reads its value.
        await WriteAs(executor, database, db + "@v1", "INSERT INTO cheap (id, amount) VALUES (5, '50')");
        await WriteAs(executor, database, db + "@base", "UPDATE cheap SET amount = 60 WHERE id = 2");
        Assert.AreEqual(50, (await QueryAs(executor, database, db + "@base", "SELECT amount FROM prices WHERE id = 5")).Single()["amount"].LongValue);
        Assert.AreEqual("60", (await QueryAs(executor, database, db + "@v1", "SELECT amount FROM cheap WHERE id = 2")).Single()["amount"].StrValue);

        CamusDBException outside = await Refused(() => WriteAs(executor, database, db + "@v1", "INSERT INTO cheap (id, amount) VALUES (50, '1')"));
        Assert.AreEqual(CamusDBErrorCodes.ViewCheckOptionViolated, outside.Code, outside.Message);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        Assert.AreEqual("60", (await QueryAs(executor, database, db, "SELECT amount FROM cheap WHERE id = 2")).Single()["amount"].StrValue);

        ViewDefinition definition = database.SharedSchema.Views["cheap"].Definition!;
        Assert.AreEqual(ColumnType.String, definition.Columns!.Single(c => c.Name == "amount").Type);
        string newId = database.SharedSchema.Tables["prices"].Columns!.Single(c => c.Name == "amount").Id;
        Assert.That(definition.DependsOnColumnIds, Does.Contain(newId));
    }

    /// <summary>Each dependent that cannot move to the new column refuses the type change before any work.</summary>
    [Test]
    public async Task TypeChange_OfAColumnWithADependentThatCannotMove_IsRefused()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE nums (id int64 PRIMARY KEY, label string NULL, doc jsonb NULL, tag string NULL, CHECK (tag <> 'x'))");
        await Ddl(executor, database, "CREATE INDEX nums_label ON nums ((coalesce(label, label)))");
        await Ddl(executor, database, "CREATE INVERTED INDEX nums_doc ON nums (doc)");
        await Ddl(executor, database, "CREATE TABLE parent (id int64 PRIMARY KEY)");
        await Ddl(executor, database, "CREATE TABLE child (id int64 PRIMARY KEY, parent_id int64 NULL REFERENCES parent(id))");
        await Ddl(executor, database, "CREATE TABLE totals (id int64 PRIMARY KEY, total int64 NULL)");
        await Ddl(executor, database, "CREATE MATERIALIZED VIEW total_view AS SELECT id, total FROM totals");

        async Task<CamusDBException> RefusedBlock(string sql)
        {
            CamusDBException e = await Refused(() => Block(executor, database, "v1", sql));
            Assert.IsNull(database.SharedSchema.Editions?.Migration);
            return e;
        }

        // The key of the copy would be a jsonb value, which has no ordered key form.
        CamusDBException expression = await RefusedBlock("ALTER TABLE nums ALTER COLUMN label TYPE jsonb USING (CAST(label AS jsonb)) DOWN USING (CAST(label AS string))");
        Assert.AreEqual(CamusDBErrorCodes.InvalidIndexExpression, expression.Code, expression.Message);
        Assert.That(expression.Message, Does.Contain("copy of index 'nums_label'"));

        CamusDBException gin = await RefusedBlock("ALTER TABLE nums ALTER COLUMN doc TYPE string USING (CAST(doc AS string)) DOWN USING (CAST(doc AS jsonb))");
        Assert.That(gin.Message, Does.Contain("GIN index 'nums_doc'"));

        CamusDBException check = await RefusedBlock("ALTER TABLE nums ALTER COLUMN tag TYPE int64 USING (length(tag)) DOWN USING (CAST(tag AS string))");
        Assert.AreEqual(CamusDBErrorCodes.DependentObjectsExist, check.Code, check.Message);
        Assert.That(check.Message, Does.Contain("CHECK constraint"));

        CamusDBException foreignKey = await RefusedBlock("ALTER TABLE child ALTER COLUMN parent_id TYPE string USING (CAST(parent_id AS string)) DOWN USING (CAST(parent_id AS int64))");
        Assert.AreEqual(CamusDBErrorCodes.DependentObjectsExist, foreignKey.Code, foreignKey.Message);
        Assert.That(foreignKey.Message, Does.Contain("foreign key"));

        CamusDBException materialized = await RefusedBlock("ALTER TABLE totals ALTER COLUMN total TYPE string USING (CAST(total AS string)) DOWN USING (CAST(total AS int64))");
        Assert.AreEqual(CamusDBErrorCodes.DependentObjectsExist, materialized.Code, materialized.Message);
        Assert.That(materialized.Message, Does.Contain("materialized view 'total_view'"));

        Assert.That(database.SharedSchema.Tables["nums"].Indexes!.Select(i => i.Name), Is.EquivalentTo(new[] { "nums_label", "nums_doc", "~pk" }));
    }

    /// <summary>
    /// An update that changes another column that a CHECK reads keeps the stored value of the hidden column of the
    /// pair, and that value must still meet the CHECK in the other edition. The update is refused when it does not.
    /// </summary>
    [Test]
    public async Task TypeChange_AnUpdateOfAnotherCheckInput_ChecksTheStoredValueOfTheOtherEdition()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database,
            "CREATE TABLE limits (id int64 PRIMARY KEY, val int64 NULL, floorval int64 NULL, ceilval int64 NULL, " +
            "CHECK (val > floorval), CHECK (val < ceilval))");
        await Write(executor, database, "INSERT INTO limits (id, val, floorval, ceilval) VALUES (1, 10, 1, 100)");

        await Block(executor, database, "v1",
            "ALTER TABLE limits ALTER COLUMN val TYPE float64 USING (CAST(val AS float64) - 5) DOWN USING (CAST(val AS int64) + 5)");

        // The previous edition reads 10 and the new edition reads 5: 7 is below 10 and above 5.
        CamusDBException fromBase = await Refused(() => WriteAs(executor, database, db + "@base", "UPDATE limits SET floorval = 7 WHERE id = 1"));
        Assert.AreEqual(CamusDBErrorCodes.ComputedColumnValueInvalid, fromBase.Code, fromBase.Message);
        Assert.That(fromBase.Message, Does.Contain("CHECK"));

        // 8 is above 5 and below 10.
        CamusDBException fromNew = await Refused(() => WriteAs(executor, database, db + "@v1", "UPDATE limits SET ceilval = 8 WHERE id = 1"));
        Assert.AreEqual(CamusDBErrorCodes.ComputedColumnValueInvalid, fromNew.Code, fromNew.Message);

        await WriteAs(executor, database, db + "@base", "UPDATE limits SET floorval = 2 WHERE id = 1");

        // A value of the new edition that the old type cannot hold exactly stays as it is through an update of
        // another column in the previous edition.
        await WriteAs(executor, database, db + "@v1", "UPDATE limits SET val = 5.5 WHERE id = 1");
        await WriteAs(executor, database, db + "@base", "UPDATE limits SET floorval = 3 WHERE id = 1");
        Assert.AreEqual(5.5, (await QueryAs(executor, database, db + "@v1", "SELECT val FROM limits WHERE id = 1")).Single()["val"].FloatValue);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        Dictionary<string, ColumnValue> row = (await Query(executor, database, "SELECT val, floorval, ceilval FROM limits WHERE id = 1")).Single();
        Assert.AreEqual(5.5, row["val"].FloatValue);
        Assert.AreEqual(3, row["floorval"].LongValue);
        Assert.AreEqual(100, row["ceilval"].LongValue);
    }

    /// <summary>The same rule in the rollback direction: the previous edition keeps only values that meet its CHECK.</summary>
    [Test]
    public async Task TypeChange_AnUpdateOfAnotherCheckInput_KeepsTheRollbackValid()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE limits (id int64 PRIMARY KEY, val int64 NULL, ceilval int64 NULL, CHECK (val < ceilval))");
        await Write(executor, database, "INSERT INTO limits (id, val, ceilval) VALUES (1, 10, 100)");

        await Block(executor, database, "v1",
            "ALTER TABLE limits ALTER COLUMN val TYPE float64 USING (CAST(val AS float64) - 5) DOWN USING (CAST(val AS int64) + 5)");

        CamusDBException e = await Refused(() => WriteAs(executor, database, db + "@v1", "UPDATE limits SET ceilval = 8 WHERE id = 1"));
        Assert.AreEqual(CamusDBErrorCodes.ComputedColumnValueInvalid, e.Code, e.Message);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        Dictionary<string, ColumnValue> row = (await Query(executor, database, "SELECT val, ceilval FROM limits WHERE id = 1")).Single();
        Assert.AreEqual(10, row["val"].LongValue);
        Assert.AreEqual(100, row["ceilval"].LongValue);
    }

    /// <summary>
    /// A rename of the new column of a type change in the same block: the CHECK follows the new name in the new
    /// edition, reads the old column in the previous edition, and reads the old column again after a rollback and a
    /// reopen.
    /// </summary>
    [Test]
    public async Task TypeChange_ThenARename_KeepTheCheckInBothEditions_AndAfterTheRollback()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE limits (id int64 PRIMARY KEY, val int64 NULL, CHECK (val > 0))");

        await Block(executor, database, "v1",
            "ALTER TABLE limits ALTER COLUMN val TYPE float64 USING (CAST(val AS float64)) DOWN USING (CAST(val AS int64))",
            "ALTER TABLE limits RENAME COLUMN val TO price");

        CamusDBException newEdition = await Refused(() => WriteAs(executor, database, db + "@v1", "INSERT INTO limits (id, price) VALUES (1, -1.5)"));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, newEdition.Code, newEdition.Message);

        CamusDBException previous = await Refused(() => WriteAs(executor, database, db + "@base", "INSERT INTO limits (id, val) VALUES (1, -1)"));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, previous.Code, previous.Message);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        Assert.AreEqual("val > 0", database.SharedSchema.Tables["limits"].CheckConstraints!.Single().Expression);
        await Write(executor, database, "INSERT INTO limits (id, val) VALUES (1, 1)");
        CamusDBException after = await Refused(() => Write(executor, database, "INSERT INTO limits (id, val) VALUES (2, -1)"));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, after.Code, after.Message);

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        database = await executor.OpenDatabase(db);

        CamusDBException reopened = await Refused(() => Write(executor, database, "INSERT INTO limits (id, val) VALUES (2, -1)"));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, reopened.Code, reopened.Message);
    }

    /// <summary>
    /// A type change adds and fills its column on the shared table, so it must come before any other change of the
    /// table in the block. The refusal names the type change.
    /// </summary>
    [Test]
    public async Task TypeChange_AfterAnotherChangeOfTheTableInTheBlock_IsRefused()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE limits (id int64 PRIMARY KEY, val int64 NULL, CHECK (val > 0))");

        CamusDBException e = await Refused(() => Block(executor, database, "v1",
            "ALTER TABLE limits RENAME COLUMN val TO price",
            "ALTER TABLE limits ALTER COLUMN price TYPE float64 USING (CAST(price AS float64)) DOWN USING (CAST(price AS int64))"));

        Assert.AreEqual(CamusDBErrorCodes.StatementNotAllowedInTransaction, e.Code, e.Message);
        Assert.That(e.Message, Does.Contain("ALTER COLUMN").And.Contain("before the other changes"));
        Assert.IsNull(database.SharedSchema.Editions?.Migration);
    }

    /// <summary>
    /// A view that computes a value from the column cannot read the new type: the statement is refused and names the
    /// view. A view that only returns the column moves to the new type at the completion.
    /// </summary>
    [Test]
    public async Task TypeChange_OfAColumnThatAViewComputesFrom_IsRefused()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE VIEW raised AS SELECT id, total + 1 AS raised FROM orders");

        const string ToString = "ALTER TABLE orders ALTER COLUMN total TYPE string USING (CAST(total AS string)) DOWN USING (CAST(total AS int64))";

        CamusDBException e = await Refused(() => Block(executor, database, "v1", ToString));
        Assert.AreEqual(CamusDBErrorCodes.DependentObjectsExist, e.Code, e.Message);
        Assert.That(e.Message, Does.Contain("view 'raised'"));
        Assert.IsNull(database.SharedSchema.Editions?.Migration);
        Assert.AreEqual(11, (await Query(executor, database, "SELECT raised FROM raised")).Single()["raised"].LongValue);

        await Ddl(executor, database, "DROP VIEW raised");
        await Ddl(executor, database, "CREATE VIEW plain AS SELECT id, total FROM orders");
        await Ddl(executor, database, "CREATE VIEW outer_plain AS SELECT id, total FROM plain");

        await Block(executor, database, "v1", ToString);
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        Assert.AreEqual("10", (await Query(executor, database, "SELECT total FROM outer_plain")).Single()["total"].StrValue);
    }

    /// <summary>A view over a view that computes from the column is refused too.</summary>
    [Test]
    public async Task TypeChange_OfAColumnThatAViewOverAViewComputesFrom_IsRefused()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE VIEW plain AS SELECT id, total FROM orders");
        await Ddl(executor, database, "CREATE VIEW doubled AS SELECT id, total * 2 AS doubled FROM plain");

        CamusDBException e = await Refused(() => Block(executor, database, "v1",
            "ALTER TABLE orders ALTER COLUMN total TYPE string USING (CAST(total AS string)) DOWN USING (CAST(total AS int64))"));
        Assert.AreEqual(CamusDBErrorCodes.DependentObjectsExist, e.Code, e.Message);
        Assert.That(e.Message, Does.Contain("view 'doubled'"));
    }

    /// <summary>
    /// A materialized view that reads the column through an ordinary view is refused. A materialized view that reads
    /// only another column of that view is not.
    /// </summary>
    [Test]
    public async Task TypeChange_OfAColumnThatAMaterializedViewReadsThroughAView_IsRefused()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE VIEW totals AS SELECT id, total FROM orders");
        await Ddl(executor, database, "CREATE MATERIALIZED VIEW summarytotals AS SELECT id, total FROM totals");

        const string ToString = "ALTER TABLE orders ALTER COLUMN total TYPE string USING (CAST(total AS string)) DOWN USING (CAST(total AS int64))";

        CamusDBException e = await Refused(() => Block(executor, database, "v1", ToString));
        Assert.AreEqual(CamusDBErrorCodes.DependentObjectsExist, e.Code, e.Message);
        Assert.That(e.Message, Does.Contain("materialized view 'summarytotals'"));

        await Ddl(executor, database, "DROP MATERIALIZED VIEW summarytotals");
        await Ddl(executor, database, "CREATE MATERIALIZED VIEW summaryids AS SELECT id FROM totals");

        await Block(executor, database, "v1", ToString);
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        await Ddl(executor, database, "REFRESH MATERIALIZED VIEW summaryids");
        Assert.AreEqual(1, (await Query(executor, database, "SELECT id FROM summaryids")).Count);
    }

    /// <summary>The completion moves the column references of a view body, and leaves its string literals as they are.</summary>
    [Test]
    public async Task TypeChange_Completion_KeepsTheLiteralsOfAViewBody()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        string oldId = database.SharedSchema.Tables["orders"].Columns!.Single(c => c.Name == "total").Id;
        string label = "__camus_col_" + oldId;

        await Ddl(executor, database, $"CREATE VIEW labeled AS SELECT id, total, '{label}' AS label FROM orders");
        Assert.AreEqual(label, (await Query(executor, database, "SELECT label FROM labeled")).Single()["label"].StrValue);

        await Block(executor, database, "v1",
            "ALTER TABLE orders ALTER COLUMN total TYPE string USING (CAST(total AS string)) DOWN USING (CAST(total AS int64))");
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        Dictionary<string, ColumnValue> row = (await Query(executor, database, "SELECT total, label FROM labeled")).Single();
        Assert.AreEqual(label, row["label"].StrValue);
        Assert.AreEqual("10", row["total"].StrValue);
    }

    /// <summary>
    /// The index copies of a type change count against the index limit of the table, as <c>CREATE INDEX</c> does: the
    /// table holds each old index and its copy until the completion. A table with room for the copies takes the
    /// change.
    /// </summary>
    [Test]
    public async Task TypeChange_WhoseIndexCopiesPassTheIndexLimit_IsRefused()
    {
        CommandExecutor executor = CreateCommandExecutor(Options with { MaxIndexesPerTable = 3 });
        string db = "ed" + Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, executor);

        await Ddl(executor, database, "CREATE TABLE prices (id int64 PRIMARY KEY, sku string NULL, amount int64 NULL)");
        await Ddl(executor, database, "CREATE INDEX prices_amount ON prices (amount)");
        await Ddl(executor, database, "CREATE INDEX prices_sku ON prices (sku) INCLUDE (amount)");
        await Write(executor, database, "INSERT INTO prices (id, sku, amount) VALUES (1, 'a', 10)");

        CamusDBException refused = await Refused(() => Block(executor, database, "v1", AmountToString));
        Assert.AreEqual(CamusDBErrorCodes.SchemaLimitExceeded, refused.Code);
        Assert.That(refused.Message, Does.Contain("copies 2 index(es)").And.Contain("maximum of 3"));
        Assert.IsNull(database.SharedSchema.Editions?.Migrating);

        await Ddl(executor, database, "DROP INDEX prices_sku ON prices");
        await Block(executor, database, "v1", AmountToString);
        Assert.AreEqual(EditionState.Active, database.SharedSchema.Editions!.Find("v1")!.State);
    }
}
