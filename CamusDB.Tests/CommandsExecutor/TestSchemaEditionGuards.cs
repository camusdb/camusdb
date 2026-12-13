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
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The rules that keep the data of both editions correct at the edges of a migration: typed row requests, the new
/// name of a renamed table for a request with no edition, the stored type of a value that an expression reads, the
/// column order of a type change, references to the objects that a migration created, open readers at the
/// completion, and two staged changes of one table in one block.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private const string ConvertTotalToString =
        "ALTER TABLE orders ALTER COLUMN total TYPE string USING (CAST(total AS string)) DOWN USING (CAST(total AS int64))";

    private static Dictionary<string, ColumnValue> OrderRow(long id, long total) => new()
    {
        ["id"] = new ColumnValue(ColumnType.Integer64, id),
        ["total"] = new ColumnValue(ColumnType.Integer64, total),
    };

    private static QueryTicket AllRows(KvTransaction tx, string name, string table) =>
        new(tx, name, table, index: null, projection: null, filters: null, where: null, orderBy: null, limit: null, offset: null, parameters: null);

    private static async Task<List<long>> Ids(IAsyncEnumerable<QueryResultRow> cursor)
    {
        List<long> ids = [];
        await foreach (QueryResultRow row in cursor)
            ids.Add(row.Row["id"].LongValue);

        ids.Sort();
        return ids;
    }

    /// <summary>
    /// A typed row request uses the edition selection of a SQL statement. Its database name can name an edition, and
    /// in a transaction that a statement bound to an edition it reads and writes the tables of that edition. A typed
    /// request for another edition is refused before it writes, as a SQL statement is. The previous edition and the
    /// new edition each have a table named <c>orders</c> here.
    /// </summary>
    [Test]
    public async Task TypedRequests_UseTheEditionOfTheirTransaction()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO purchases",
            "CREATE TABLE orders (id int64 PRIMARY KEY, total int64 NULL)");

        // A SQL read binds the transaction to the previous edition; the typed insert and query follow it.
        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db + "@base", "SELECT id, total FROM orders", null));
            Assert.That(await Ids(cursor), Is.EqualTo(new long[] { 1 }));

            await executor.Insert(new InsertTicket(tx, db + "@base", "orders", [OrderRow(2, 20)]));

            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> typed) = await executor.Query(AllRows(tx, db + "@base", "orders"));
            Assert.That(await Ids(typed), Is.EqualTo(new long[] { 1, 2 }));

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        // A typed request with no edition reads another catalog during the migration, so it is refused in a
        // transaction that a statement bound to the previous edition.
        tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db + "@base", "SELECT id FROM orders", null));
            await Ids(cursor);

            CamusDBException refused = await Refused(() => executor.Insert(new InsertTicket(tx, db, "orders", [OrderRow(3, 30)])));
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused.Code);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        // A typed request binds the transaction first; the SQL statement and a typed delete follow it.
        tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            await executor.Insert(new InsertTicket(tx, db + "@base", "orders", [OrderRow(4, 40)]));

            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db + "@base", "SELECT id FROM orders", null));
            Assert.That(await Ids(cursor), Is.EqualTo(new long[] { 1, 2, 4 }));

            await executor.Delete(new DeleteTicket(tx, db + "@base", "orders", where: null,
                filters: [new QueryFilter("id", "=", new ColumnValue(ColumnType.Integer64, 2L))]));

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        // A SQL statement for the new edition is refused in a transaction that a typed request bound.
        tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> typed) = await executor.Query(AllRows(tx, db + "@base", "orders"));
            await Ids(typed);

            CamusDBException refused = await Refused(() =>
                executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db + "@v1", "SELECT id FROM orders", null)));
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused.Code);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        // The rows went to the table of the previous edition only.
        Assert.That((await QueryAs(executor, database, db + "@base", "SELECT id FROM orders")).Select(r => r["id"].LongValue).Order(),
            Is.EqualTo(new long[] { 1, 4 }));
        Assert.IsEmpty(await QueryAs(executor, database, db + "@v1", "SELECT id FROM orders"));

        // A typed request for the new edition in a transaction of its own reaches the new table.
        tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.Insert(new InsertTicket(tx, db + "@v1", "orders", [OrderRow(7, 70)]));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(70, (await QueryAs(executor, database, db + "@v1", "SELECT total FROM orders")).Single()["total"].LongValue);
        Assert.AreEqual(2, (await QueryAs(executor, database, db + "@base", "SELECT id FROM orders")).Count);
    }

    /// <summary>
    /// A request with no edition finds a renamed table under its new name, with the column names of the new edition,
    /// and writes there as the previous edition: each insert and update computes the column that the block added
    /// with <c>USING</c>, and a value for that column is refused.
    /// </summary>
    [Test]
    public async Task RequestWithNoEdition_WritesThroughTheNewNameOfARenamedTable_AsThePreviousEdition()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1",
            "ALTER TABLE orders ADD COLUMN doubled int64 NOT NULL DEFAULT (0) USING (total * 2)",
            "ALTER TABLE orders RENAME TO purchases");

        await Write(executor, database, "INSERT INTO purchases (id, total) VALUES (2, 7)");
        await Write(executor, database, "INSERT INTO orders (id, total) VALUES (3, 9)");
        await Write(executor, database, "UPDATE purchases SET total = 8 WHERE id = 1");

        Dictionary<long, long> doubled = (await QueryAs(executor, database, db + "@v1", "SELECT id, doubled FROM purchases"))
            .ToDictionary(r => r["id"].LongValue, r => r["doubled"].LongValue);
        Assert.That(doubled, Is.EqualTo(new Dictionary<long, long> { [1] = 16, [2] = 14, [3] = 18 }));

        // The new name reads with the names of the new edition.
        Assert.AreEqual(14, (await Query(executor, database, "SELECT doubled FROM purchases WHERE id = 2")).Single()["doubled"].LongValue);

        CamusDBException insert = await Refused(() => Write(executor, database, "INSERT INTO purchases (id, total, doubled) VALUES (4, 1, 5)"));
        Assert.AreEqual(CamusDBErrorCodes.ComputedColumnValueInvalid, insert.Code);

        CamusDBException update = await Refused(() => Write(executor, database, "UPDATE purchases SET doubled = 5 WHERE id = 1"));
        Assert.AreEqual(CamusDBErrorCodes.ComputedColumnValueInvalid, update.Code);

        // The new edition names the column and writes it.
        await WriteAs(executor, database, db + "@v1", "INSERT INTO purchases (id, total, doubled) VALUES (5, 1, 99)");
        Assert.AreEqual(99, (await QueryAs(executor, database, db + "@v1", "SELECT doubled FROM purchases WHERE id = 5")).Single()["doubled"].LongValue);
    }

    /// <summary>
    /// The expression reads each value as its column stores it. A FLOAT32 column rounds the value that the statement
    /// gives, so the expression must see the rounded value, on the insert, the update and the update of an upsert.
    /// </summary>
    [Test]
    public async Task Expression_ReadsTheStoredValueOfItsSourceColumn()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE tax (id int64 PRIMARY KEY, price float32 NULL)");
        await Write(executor, database, "INSERT INTO tax (id, price) VALUES (1, 5)");
        await Block(executor, database, "v1", "ALTER TABLE tax ADD COLUMN precise float64 USING (CAST(price AS float64))");

        await WriteAs(executor, database, db + "@base", "UPDATE tax SET price = 16777217 WHERE id = 1");
        await WriteAs(executor, database, db + "@base", "INSERT INTO tax (id, price) VALUES (2, 16777219)");
        await WriteAs(executor, database, db + "@base", "INSERT INTO tax (id, price) VALUES (2, 1) ON CONFLICT (id) DO UPDATE SET price = 16777221");

        foreach (Dictionary<string, ColumnValue> row in await QueryAs(executor, database, db + "@v1", "SELECT id, precise, CAST(price AS float64) AS stored FROM tax"))
            Assert.AreEqual(row["stored"].FloatValue, row["precise"].FloatValue, $"row {row["id"].LongValue}");
    }

    /// <summary>
    /// The new column of a type change takes the place of the old column in the column list, so an insert with no
    /// column list fills the columns in the order the table declared them: in the new edition, after the completion,
    /// and after a reopen.
    /// </summary>
    [Test]
    public async Task TypeChange_KeepsTheColumnOrder_ThroughTheCompletionAndAReopen()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateItemsAsync();

        await Block(executor, database, "v1", "ALTER TABLE items ALTER COLUMN name SET NOT NULL USING (coalesce(name, 'unknown'))");

        await WriteAs(executor, database, db + "@v1", "INSERT INTO items VALUES (2, 'person', 'prior', 'tag')");
        await WriteAs(executor, database, db + "@base", "INSERT INTO items VALUES (3, 'p3', 'l3', 'c3')");
        await AssertItem(executor, database, db + "@v1", 2, "person", "prior", "tag");
        await AssertItem(executor, database, db + "@v1", 3, "p3", "l3", "c3");
        Assert.That(await ColumnOrder(executor, database, db + "@v1"), Is.EqualTo(new[] { "id", "name", "legacy", "code" }));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
        await Write(executor, database, "INSERT INTO items VALUES (4, 'p4', 'l4', 'c4')");
        await AssertItem(executor, database, db, 4, "p4", "l4", "c4");

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        database = await executor.OpenDatabase(db);

        await Write(executor, database, "INSERT INTO items VALUES (5, 'p5', 'l5', 'c5')");
        await AssertItem(executor, database, db, 2, "person", "prior", "tag");
        await AssertItem(executor, database, db, 5, "p5", "l5", "c5");
        Assert.That(await ColumnOrder(executor, database, db), Is.EqualTo(new[] { "id", "name", "legacy", "code" }));
    }

    private static async Task AssertItem(CommandExecutor executor, DatabaseDescriptor database, string name, long id, string itemName, string legacy, string code)
    {
        Dictionary<string, ColumnValue> row = (await QueryAs(executor, database, name, $"SELECT name, legacy, code FROM items WHERE id = {id}")).Single();
        Assert.AreEqual((itemName, legacy, code), (row["name"].StrValue, row["legacy"].StrValue, row["code"].StrValue), $"row {id}");
    }

    private static async Task<List<string>> ColumnOrder(CommandExecutor executor, DatabaseDescriptor database, string name) =>
        (await QueryAs(executor, database, name, "SHOW COLUMNS FROM items")).Select(r => r["Field"].StrValue!).ToList();

    /// <summary>
    /// While an edition is active, a definition outside the block cannot read an object that the block created: a
    /// view of a created column, a foreign key to a created table, and a column default that draws from a created
    /// sequence. The rollback drops those objects, and the definition would then read nothing. The rollback then
    /// leaves the catalog with no broken reference, and after a completion the same definitions are accepted.
    /// </summary>
    [Test]
    public async Task ActiveEdition_RefusesADefinitionThatReadsAnObjectTheBlockCreated()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE others (id int64 PRIMARY KEY, pid int64 NULL)");

        await Block(executor, database, "v1",
            ConvertTotalToString,
            "ALTER TABLE notes ADD COLUMN tag string NULL",
            "CREATE TABLE parent (id int64 PRIMARY KEY)",
            "CREATE SEQUENCE seq");

        string[] refusedDefinitions =
        [
            "CREATE VIEW vtotal AS SELECT total FROM orders",
            "CREATE VIEW vnotes AS SELECT * FROM notes",
            "CREATE TABLE child (id int64 PRIMARY KEY, pid int64, FOREIGN KEY (pid) REFERENCES parent(id))",
            "CREATE TABLE counts (id int64 PRIMARY KEY, counter int64 DEFAULT (nextval('seq')))",
            "ALTER TABLE others ADD CONSTRAINT others_parent FOREIGN KEY (pid) REFERENCES parent(id)",
        ];

        foreach (string sql in refusedDefinitions)
        {
            CamusDBException refused = await Refused(() => Ddl(executor, database, sql));
            Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, refused.Code, sql);
        }

        // A definition that reads only objects of both editions is accepted.
        await Ddl(executor, database, "CREATE VIEW vids AS SELECT id FROM orders");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");
        Assert.AreEqual(1, (await Query(executor, database, "SELECT * FROM vids")).Count);
        Assert.AreEqual(10, (await Query(executor, database, "SELECT total FROM orders")).Single()["total"].LongValue);

        // A second migration creates the same objects, and its completion makes them ordinary objects.
        await Block(executor, database, "v2", "CREATE TABLE parent (id int64 PRIMARY KEY)", "CREATE SEQUENCE seq");
        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v2'");

        await Ddl(executor, database, "CREATE TABLE child (id int64 PRIMARY KEY, pid int64, FOREIGN KEY (pid) REFERENCES parent(id))");
        await Ddl(executor, database, "CREATE TABLE counts (id int64 PRIMARY KEY, counter int64 DEFAULT (nextval('seq')))");
        await Write(executor, database, "INSERT INTO counts (id) VALUES (1)");
        Assert.AreEqual(1, (await Query(executor, database, "SELECT counter FROM counts")).Count);
    }

    /// <summary>
    /// While a rollback that stopped halfway is RollingBack, a schema statement waits for the job to end, except a
    /// drop of a relation that the migration did not touch, or of a constraint of such a table. That drop takes no
    /// name the job gives back and removes a dependent that can stop the job.
    /// </summary>
    [Test]
    public async Task StoppedRollback_AcceptsADropOfAnUntouchedRelation_AndRefusesOtherSchemaChanges()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE others (id int64 PRIMARY KEY, n int64 NULL, CONSTRAINT others_n CHECK (n > 0))");
        await Ddl(executor, database, "CREATE TABLE spare (id int64 PRIMARY KEY)");
        await Block(executor, database, "v1", "ALTER TABLE orders RENAME TO purchases", "CREATE TABLE parent (id int64 PRIMARY KEY)");

        executor.EditionLifecycle.TestBeforeStep = step => step == "rollback:drop"
            ? throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, "test: the rollback stops")
            : Task.CompletedTask;
        try
        {
            await Refused(() => Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'"));
        }
        finally
        {
            executor.EditionLifecycle.TestBeforeStep = null;
        }

        Assert.AreEqual("RollingBack", (await Editions(executor, database))["v1"]["state"].StrValue);

        foreach (string sql in new[] { "CREATE TABLE ledger (id int64 PRIMARY KEY)", "DROP TABLE parent", "DROP TABLE purchases" })
        {
            CamusDBException refused = await Refused(() => Ddl(executor, database, sql));
            Assert.AreEqual(CamusDBErrorCodes.EditionMigrationActive, refused.Code, sql);
        }

        await Ddl(executor, database, "ALTER TABLE others DROP CONSTRAINT others_n");
        await Ddl(executor, database, "DROP TABLE spare");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");
        Assert.That(await Tables(executor, database), Is.EqualTo(new[] { "notes", "orders", "others" }));
        Assert.IsNull(database.SharedSchema.Tables["others"].CheckConstraints?.Find(c => c.Name == "others_n"));
    }

    /// <summary>
    /// The completion does not wait for a transaction that reads the table through the previous edition, and does not
    /// stop on its row locks: the drop of the retired column changes the schema only, and the rows keep the cell. The
    /// open cursor reads the values of its edition to its end, at Read Committed and at Serializable. The next
    /// statement of the transaction is refused, because its edition is retired.
    /// </summary>
    [TestCase(CamusIsolationLevel.ReadCommitted)]
    [TestCase(CamusIsolationLevel.Serializable)]
    public async Task Completion_WithAnOpenReaderOfThePreviousEdition_Finishes_AndTheReaderKeepsItsValues(CamusIsolationLevel isolation)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Write(executor, database, "INSERT INTO orders (id, total) VALUES (2, 20), (3, 30)");
        await Block(executor, database, "v1", "ALTER TABLE orders DROP COLUMN total");

        KvTransaction tx = await database.Transactions.BeginAsync(isolation);
        tx.MarkSessionOwned();
        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db + "@base", "SELECT id, total FROM orders", null));

            await using IAsyncEnumerator<QueryResultRow> rows = cursor.GetAsyncEnumerator();
            Dictionary<long, long> seen = [];

            Assert.IsTrue(await rows.MoveNextAsync());
            seen[rows.Current.Row["id"].LongValue] = rows.Current.Row["total"].LongValue;

            await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
            Assert.AreEqual(EditionState.Current, database.SharedSchema.Editions!.Find("v1")!.State);
            Assert.IsFalse(database.SharedSchema.Tables["orders"].Columns!.Exists(c => c.Name.Contains("total", StringComparison.OrdinalIgnoreCase) || EditionNames.IsHidden(c.Name)));

            while (await rows.MoveNextAsync())
                seen[rows.Current.Row["id"].LongValue] = rows.Current.Row["total"].LongValue;

            Assert.That(seen, Is.EqualTo(new Dictionary<long, long> { [1] = 10, [2] = 20, [3] = 30 }));

            await Refused(() => executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db + "@base", "SELECT id FROM orders", null)));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.That((await Query(executor, database, "SELECT * FROM orders")).Select(r => r.Keys.Order(StringComparer.Ordinal).ToArray()).First(),
            Is.EqualTo(new[] { "id" }));
    }

    /// <summary>
    /// A type change keeps the name of the NOT NULL constraint of its column: after the completion, or the rollback,
    /// a statement that names the constraint finds it.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task TypeChange_KeepsTheNameOfTheNotNullConstraint(bool complete)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE invoice (id int64 PRIMARY KEY, total int64 CONSTRAINT nn_amt NOT NULL)");
        await Write(executor, database, "INSERT INTO invoice (id, total) VALUES (1, 5)");
        await Block(executor, database, "v1", ConvertTotalToString.Replace("orders", "invoice"));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} {(complete ? "COMPLETE" : "ROLLBACK")} EDITION 'v1'");

        TableColumnSchema total = database.SharedSchema.Tables["invoice"].Columns!.Single(c => c.Name == "total");
        Assert.AreEqual("nn_amt", total.NotNullConstraintName);
        Assert.IsTrue(total.NotNull);

        await Ddl(executor, database, "ALTER TABLE invoice DROP CONSTRAINT nn_amt");
        Assert.IsFalse(database.SharedSchema.Tables["invoice"].Columns!.Single(c => c.Name == "total").NotNull);
    }

    /// <summary>
    /// The reverse expression that a type change writes when the statement gives none reads the column by its quoted
    /// name, so a column whose name is a reserved word converts back too.
    /// </summary>
    [Test]
    public async Task TypeChange_OfAColumnNamedWithAReservedWord_ConvertsBack()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE t (id int64 PRIMARY KEY, `select` int64 NULL)");
        await Block(executor, database, "v1", "ALTER TABLE t ALTER COLUMN `select` SET NOT NULL USING (coalesce(`select`, 0))");

        await WriteAs(executor, database, db + "@v1", "INSERT INTO t VALUES (2, 22)");
        Assert.AreEqual(22, (await QueryAs(executor, database, db + "@base", "SELECT `select` FROM t WHERE id = 2")).Single()["select"].LongValue);
    }

    /// <summary>
    /// A block can add two columns with <c>USING</c> to one table. The second add runs on the shared table, which has
    /// the first column at its staged state; the block keeps reading the first column, both are filled, and the
    /// previous edition computes both.
    /// </summary>
    [Test]
    public async Task Block_AddsTwoColumnsWithExpressions_ToOneTable()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "BEGIN EDITION 'v1'", null));
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "ALTER TABLE orders ADD COLUMN doubled int64 USING (total * 2)", null));
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "ALTER TABLE orders ADD COLUMN tripled int64 USING (total * 3)", null));

            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, "SELECT doubled, tripled FROM orders", null));
            await foreach (QueryResultRow row in cursor)
                Assert.AreEqual((20L, 30L), (row.Row["doubled"].LongValue, row.Row["tripled"].LongValue));

            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        await WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 7)");

        Dictionary<long, (long, long)> rows = (await QueryAs(executor, database, db + "@v1", "SELECT id, doubled, tripled FROM orders"))
            .ToDictionary(r => r["id"].LongValue, r => (r["doubled"].LongValue, r["tripled"].LongValue));
        Assert.That(rows, Is.EqualTo(new Dictionary<long, (long, long)> { [1] = (20, 30), [2] = (14, 21) }));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
        Assert.AreEqual(2, (await Query(executor, database, "SELECT doubled, tripled FROM orders")).Count);
    }

    /// <summary>
    /// An update of the previous edition reads the inputs of an expression only when it computes the expression
    /// again. An update of an unrelated column, on a row of the current layout, fetches no out-of-line value that only
    /// the expression reads; an update of the source column computes the expression from the new value. A row of an
    /// older layout decodes every column, so the first update writes the row under the current layout.
    /// </summary>
    [Test]
    public async Task UpdateOfAnUnrelatedColumn_FetchesNoLargeExpressionInput()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Ddl(executor, database, "CREATE TABLE docs (id int64 PRIMARY KEY, body string NULL, hits int64 NULL)");
        await Write(executor, database, $"INSERT INTO docs (id, body, hits) VALUES (1, '{Incompressible(6000)}', 0)");
        await Block(executor, database, "v1", "ALTER TABLE docs ADD COLUMN size int64 USING (length(body))");
        Assert.AreEqual(6000, (await QueryAs(executor, database, db + "@v1", "SELECT size FROM docs")).Single()["size"].LongValue);

        // The update below runs on the table of the previous edition, which has a store of its own.
        await QueryAs(executor, database, db + "@base", "SELECT id FROM docs");
        EditionView view = (await database.EditionViewAsync(isImplicit: false, database.SharedSchema.Editions!))!;
        TableDescriptor previous = await view.TableDescriptors["docs"].Task;

        await WriteAs(executor, database, db + "@base", "UPDATE docs SET hits = 1 WHERE id = 1");

        long before = previous.Store.LargeValueFetchCalls;
        await WriteAs(executor, database, db + "@base", "UPDATE docs SET hits = 2 WHERE id = 1");
        Assert.AreEqual(before, previous.Store.LargeValueFetchCalls, "the update does not compute the expression, so it does not read body");

        await WriteAs(executor, database, db + "@base", "UPDATE docs SET body = 'short' WHERE id = 1");
        Dictionary<string, ColumnValue> row = (await QueryAs(executor, database, db + "@v1", "SELECT size, hits FROM docs")).Single();
        Assert.AreEqual((5L, 2L), (row["size"].LongValue, row["hits"].LongValue));
    }

    private static readonly Random TextRandom = new(7);

    private static string Incompressible(int length)
    {
        const string alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        char[] chars = new char[length];
        lock (TextRandom)
        {
            for (int i = 0; i < length; i++)
                chars[i] = alphabet[TextRandom.Next(alphabet.Length)];
        }

        return new string(chars);
    }

    /// <summary>
    /// The first request on a database that this engine has not loaded resolves its edition against the records that
    /// the load reads. With no edition during an active migration it reads the previous edition, here a table that
    /// shares its name with a table of the new edition.
    /// </summary>
    [Test]
    public async Task FirstRequestAfterAClose_ReadsThePreviousEdition()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1",
            "ALTER TABLE orders RENAME TO purchases",
            "CREATE TABLE orders (id int64 PRIMARY KEY, total int64 NULL)");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO orders (id, total) VALUES (1, 99)");

        await executor.CloseDatabase(new CloseDatabaseTicket(db));

        KvTransaction tx = KvTransaction.CreateReadOnly();
        (DatabaseDescriptor reopened, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, "SELECT total FROM orders", null));

        List<long> totals = [];
        await foreach (QueryResultRow row in cursor)
            totals.Add(row.Row["total"].LongValue);

        Assert.That(totals, Is.EqualTo(new long[] { 10 }));
        Assert.AreEqual(99, (await QueryAs(executor, reopened, db + "@v1", "SELECT total FROM orders")).Single()["total"].LongValue);
    }
}
