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
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>ALTER TABLE t RENAME INDEX a TO b</c> in an edition block: each edition finds the index under its own name, in a
/// <c>FORCE_INDEX</c> hint, in <c>SHOW INDEXES</c> and in <c>SHOW RANGES</c>, until the completion or the rollback.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private const string HintOld = "SELECT id FROM prices@{FORCE_INDEX=prices_amount} WHERE amount = 10";

    private const string HintNew = "SELECT id FROM prices@{FORCE_INDEX=prices_by_amount} WHERE amount = 10";

    private const string RenameAmountIndex = "ALTER TABLE prices RENAME INDEX prices_amount TO prices_by_amount";

    /// <summary>The key space that <c>SHOW RANGES FROM INDEX prices@{index}</c> reports for the request name.</summary>
    private static async Task<string> RangesKeySpace(CommandExecutor executor, DatabaseDescriptor database, string name, string index) =>
        (await QueryAs(executor, database, name, $"SHOW RANGES FROM INDEX prices@{index}"))
            .Select(row => row["key_space"].StrValue!).Distinct().Single();

    private static async Task RequireUnknownKey(Func<Task> statement, string index)
    {
        CamusDBException e = await Refused(statement);
        Assert.AreEqual(CamusDBErrorCodes.UnknownKey, e.Code, e.Message);
        StringAssert.Contains(index, e.Message);
    }

    /// <summary>
    /// The previous edition finds the index under its previous name and the new edition under the new name. A request
    /// with no edition reads the previous edition. The two names reach one index, so a write through one edition is
    /// found through the hint of the other.
    /// </summary>
    [Test]
    public async Task RenameIndex_InABlock_EachEditionFindsTheIndexUnderItsOwnName()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        // The same text before the block, so a plan or a result of the shared schema is in the caches.
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db, HintOld));
        string keySpace = await RangesKeySpace(executor, database, db, "prices_amount");

        await Block(executor, database, "v1", RenameAmountIndex);

        // The previous edition, by name and with no edition.
        foreach (string name in new[] { db + "@base", db })
        {
            CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, name, HintOld), name);
            StringAssert.Contains("prices_amount", await ExplainAs(executor, database, name, HintOld), name);
            CollectionAssert.AreEqual(new[] { "prices_amount", "prices_sku", "~pk" }, await IndexNames(executor, database, name, "prices"), name);
            Assert.AreEqual(keySpace, await RangesKeySpace(executor, database, name, "prices_amount"), name);
            await RequireUnknownKey(() => QueryAs(executor, database, name, HintNew), "prices_by_amount");
        }

        // The new edition.
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@v1", HintNew));
        StringAssert.Contains("prices_by_amount", await ExplainAs(executor, database, db + "@v1", HintNew));
        CollectionAssert.AreEqual(new[] { "prices_by_amount", "prices_sku", "~pk" }, await IndexNames(executor, database, db + "@v1", "prices"));
        Assert.AreEqual(keySpace, await RangesKeySpace(executor, database, db + "@v1", "prices_by_amount"));
        await RequireUnknownKey(() => QueryAs(executor, database, db + "@v1", HintOld), "prices_amount");

        // One index: each edition finds the write of the other through its own name.
        await WriteAs(executor, database, db + "@base", "INSERT INTO prices (id, sku, amount) VALUES (3, 'c', 30)");
        await WriteAs(executor, database, db + "@v1", "INSERT INTO prices (id, sku, amount) VALUES (4, 'd', 40)");
        CollectionAssert.AreEqual(new long[] { 4 }, await IdsAs(executor, database, db + "@base", "SELECT id FROM prices@{FORCE_INDEX=prices_amount} WHERE amount = 40"));
        CollectionAssert.AreEqual(new long[] { 3 }, await IdsAs(executor, database, db + "@v1", "SELECT id FROM prices@{FORCE_INDEX=prices_by_amount} WHERE amount = 30"));

        Dictionary<string, ColumnValue> change = (await Query(executor, database, "SHOW EDITION 'v1'")).Single(row => row["kind"].StrValue == "renamed_index");
        Assert.AreEqual("prices_by_amount", change["name"].StrValue);
        Assert.AreEqual("prices_amount", change["previous_name"].StrValue);

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");

        // After the completion the new name is the only name, for each request.
        Assert.That(database.SharedSchema.Tables["prices"].Indexes!.Select(i => i.Name), Is.EquivalentTo(new[] { "prices_by_amount", "prices_sku", "~pk" }));
        foreach (string name in new[] { db, db + "@v1" })
        {
            CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, name, HintNew), name);
            await RequireUnknownKey(() => QueryAs(executor, database, name, HintOld), "prices_amount");
        }
    }

    /// <summary>The rollback gives the index its previous name back, and the new name stops resolving.</summary>
    [Test]
    public async Task RenameIndex_InABlock_TheRollbackGivesThePreviousNameBack()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Block(executor, database, "v1", RenameAmountIndex);
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@v1", HintNew));
        await WriteAs(executor, database, db + "@v1", "INSERT INTO prices (id, sku, amount) VALUES (3, 'c', 10)");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        Assert.That(database.SharedSchema.Tables["prices"].Indexes!.Select(i => i.Name), Is.EquivalentTo(new[] { "prices_amount", "prices_sku", "~pk" }));
        CollectionAssert.AreEqual(new long[] { 1, 3 }, await IdsAs(executor, database, db, HintOld));
        await RequireUnknownKey(() => QueryAs(executor, database, db, HintNew), "prices_by_amount");
    }

    /// <summary>
    /// A statement of the new edition reads the shared schema and can put its result in the result cache. A rename of
    /// an index does not change the version of the table, and the rollback evicts no entry. The key of the entry holds
    /// the index that the hint finds, so after the rollback the same text does not get the cached rows. It gets what a
    /// run gives: the unknown-index error, or the rows when the shape of the statement ignores an unknown hint.
    /// </summary>
    [TestCase("SELECT id FROM orders {cache=hint} WHERE id IN (SELECT id FROM prices@{FORCE_INDEX=prices_by_amount} WHERE amount = 10)", true, TestName = "RenameIndex_InABlock_AfterTheRollback_ACachedResultDoesNotAnswerAHintOnTheNewName(subquery)")]
    [TestCase("SELECT id FROM prices {cache=hint} WHERE id IN (SELECT id FROM prices@{FORCE_INDEX=prices_by_amount} WHERE amount = 10)", true, TestName = "RenameIndex_InABlock_AfterTheRollback_ACachedResultDoesNotAnswerAHintOnTheNewName(table read two times)")]
    [TestCase("SELECT p.id FROM orders o {cache=hint} JOIN (SELECT id FROM prices@{FORCE_INDEX=prices_by_amount} WHERE amount = 10) AS p ON p.id = o.id", true, TestName = "RenameIndex_InABlock_AfterTheRollback_ACachedResultDoesNotAnswerAHintOnTheNewName(derived table)")]
    [TestCase("SELECT p.id FROM orders o {cache=hint} JOIN prices p @{FORCE_INDEX=prices_by_amount} ON p.amount = o.total", false, TestName = "RenameIndex_InABlock_AfterTheRollback_ACachedResultDoesNotAnswerAHintOnTheNewName(join)")]
    public async Task RenameIndex_InABlock_AfterTheRollback_ACachedResultDoesNotAnswerAHintOnTheNewName(string cached, bool unknownHintFails)
    {
        nextEngineResultCache = new CamusDB.Core.Cache.QueryResultCache(Options, sweepIntervalMs: -1);
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Block(executor, database, "v1", RenameAmountIndex);
        await WarmAsync(executor, db + "@v1", cached);
        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        if (unknownHintFails)
        {
            await RequireUnknownKey(() => CachedIdsAs(executor, db, cached), "prices_by_amount");
        }
        else
        {
            (long[] ids, CamusDB.Core.Cache.CacheMetadataHolder outcome) = await CachedIdsAs(executor, db, cached);
            Assert.AreEqual(CamusDB.Core.Cache.QueryCacheStatus.Miss, outcome.Status, $"{outcome.Status}/{outcome.BypassReason}");
            CollectionAssert.AreEqual(new long[] { 1 }, ids);
        }

        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db, HintOld));
    }

    /// <summary>
    /// The rollback gives a column its previous name back, and that changes the version of the table. A cached result of
    /// a statement that names the column by its new name is therefore not found, and the run refuses the name.
    /// </summary>
    [Test]
    public async Task RenameColumn_InABlock_AfterTheRollback_ACachedResultDoesNotAnswerTheNewName()
    {
        nextEngineResultCache = new CamusDB.Core.Cache.QueryResultCache(Options, sweepIntervalMs: -1);
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        const string Cached = "SELECT id FROM orders {cache=hint} WHERE id IN (SELECT p.id FROM prices p WHERE p.price = 10)";

        await Block(executor, database, "v1", "ALTER TABLE prices RENAME COLUMN amount TO price");
        await WarmAsync(executor, db + "@v1", Cached);
        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        CamusDBException e = await Refused(() => CachedIdsAs(executor, db, Cached));
        Assert.AreEqual(CamusDBErrorCodes.UnknownColumn, e.Code, e.Message);
    }

    /// <summary>
    /// Reads <paramref name="sql"/> until the cache serves it, so a check after a schema change cannot pass because
    /// nothing was cached. The statement returns the row 1.
    /// </summary>
    private static async Task WarmAsync(CommandExecutor executor, string name, string sql)
    {
        await CachedIdsAs(executor, name, sql);
        (long[] ids, CamusDB.Core.Cache.CacheMetadataHolder hit) = await CachedIdsAs(executor, name, sql);

        Assert.AreEqual(CamusDB.Core.Cache.QueryCacheStatus.Hit, hit.Status, $"{hit.Status}/{hit.BypassReason}");
        CollectionAssert.AreEqual(new long[] { 1 }, ids);
    }

    /// <summary>
    /// Runs an autocommit read that can use the result cache, and gives its ids and its cache outcome. The transaction
    /// has a snapshot, as the server makes it: in cluster mode a read with no snapshot stores no result.
    /// </summary>
    private static async Task<(long[] Ids, CamusDB.Core.Cache.CacheMetadataHolder Meta)> CachedIdsAs(CommandExecutor executor, string name, string sql)
    {
        CamusDB.Core.Cache.CacheMetadataHolder meta = new();
        DatabaseDescriptor opened = await executor.OpenDatabase(
            CamusDB.Core.Catalogs.Editions.EditionScope.SplitDatabaseName(name, executor.Options.MaxIdentifierLength, out _));
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(opened.Transactions.BeginReadOnly(), name, sql, null), meta);

        List<long> ids = [];
        await foreach (QueryResultRow row in cursor)
            ids.Add(row.Row.Values.Single().LongValue);

        return (ids.OrderBy(id => id).ToArray(), meta);
    }

    /// <summary>The previous name is edition data, so it survives a reopen of the database.</summary>
    [Test]
    public async Task RenameIndex_InABlock_SurvivesAReopen()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Block(executor, database, "v1", RenameAmountIndex);

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        database = await executor.OpenDatabase(db);

        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@base", HintOld));
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db, HintOld));
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@v1", HintNew));
        await RequireUnknownKey(() => QueryAs(executor, database, db + "@v1", HintOld), "prices_amount");

        await Lifecycle(executor, database, $"ALTER DATABASE {db} COMPLETE EDITION 'v1'");
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db, HintNew));
    }

    /// <summary>
    /// Two indexes that swap names in a block: each edition finds each index under its own name, and the rollback gives
    /// each index its previous name, through a moving name, so neither name is taken when the other one needs it.
    /// </summary>
    [Test]
    public async Task RenameIndex_TwoIndexesThatSwapNames_EachEditionFindsItsOwn_AndTheRollbackSwapsBack()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Block(executor, database, "v1",
            "ALTER TABLE prices RENAME INDEX prices_amount TO swap_tmp",
            "ALTER TABLE prices RENAME INDEX prices_sku TO prices_amount",
            "ALTER TABLE prices RENAME INDEX swap_tmp TO prices_sku");

        const string ByAmount = "SELECT id FROM prices@{FORCE_INDEX=%} WHERE amount = 20";
        const string BySku = "SELECT id FROM prices@{FORCE_INDEX=%} WHERE sku = 'b'";

        StringAssert.Contains("prices_amount", await ExplainAs(executor, database, db + "@base", ByAmount.Replace("%", "prices_amount")));
        CollectionAssert.AreEqual(new long[] { 2 }, await IdsAs(executor, database, db + "@base", ByAmount.Replace("%", "prices_amount")));
        CollectionAssert.AreEqual(new long[] { 2 }, await IdsAs(executor, database, db + "@base", BySku.Replace("%", "prices_sku")));
        CollectionAssert.AreEqual(new long[] { 2 }, await IdsAs(executor, database, db + "@v1", ByAmount.Replace("%", "prices_sku")));
        CollectionAssert.AreEqual(new long[] { 2 }, await IdsAs(executor, database, db + "@v1", BySku.Replace("%", "prices_amount")));

        // One name is a different index in each edition: the new edition is the shared schema, and the previous edition
        // is its view.
        TableSchema shared = database.SharedSchema.Tables["prices"];
        Assert.AreEqual("amount", KeyColumnOf(shared, "prices_sku"));
        Assert.AreEqual("sku", KeyColumnOf(shared, "prices_amount"));

        CamusDB.Core.Catalogs.Editions.EditionView view = (await database.EditionViewAsync(isImplicit: false, database.SharedSchema.Editions!))!;
        TableSchema previous = view.Schema.Tables["prices"];
        Assert.AreEqual("amount", KeyColumnOf(previous, "prices_amount"));
        Assert.AreEqual("sku", KeyColumnOf(previous, "prices_sku"));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v1'");

        shared = database.SharedSchema.Tables["prices"];
        Assert.AreEqual("amount", KeyColumnOf(shared, "prices_amount"));
        Assert.AreEqual("sku", KeyColumnOf(shared, "prices_sku"));
        CollectionAssert.AreEqual(new long[] { 2 }, await IdsAs(executor, database, db, ByAmount.Replace("%", "prices_amount")));
    }

    /// <summary>The name of the first key column of the index <paramref name="indexName"/>, from its column id.</summary>
    private static string KeyColumnOf(TableSchema table, string indexName)
    {
        string columnId = table.Indexes!.Single(i => i.Name == indexName).ColumnIds![0];
        return table.Columns!.Single(c => c.Id == columnId).Name;
    }

    /// <summary>A rename and a rename back in one block leave no edition data for the index.</summary>
    [Test]
    public async Task RenameIndex_AndBackInOneBlock_LeavesNoEditionData()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Block(executor, database, "v1",
            RenameAmountIndex,
            "ALTER TABLE prices RENAME INDEX prices_by_amount TO prices_amount");

        Assert.IsEmpty(database.SharedSchema.Editions!.Migration!.RenamedIndexes);
        Assert.False((await Query(executor, database, "SHOW EDITION 'v1'")).Any(row => row["kind"].StrValue == "renamed_index"));
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@v1", HintOld));
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@base", HintOld));
    }

    /// <summary>
    /// A type change runs on the shared table, so in a transaction it must come before the other changes to that table.
    /// A block that renames an index and then changes the type of its column is refused with that rule, and leaves
    /// nothing. The other order works (<see cref="ATypeChange_ThenARenameOfTheIndexCopy_EachEditionFindsItsOwnIndex"/>).
    /// </summary>
    [Test]
    public async Task RenameIndex_ThenATypeChangeOfItsColumn_IsRefused_AndLeavesNothing()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        CamusDBException e = await Refused(() => Block(executor, database, "v1", RenameAmountIndex, AmountToString));
        StringAssert.Contains("Run the statement before the other changes to the table", e.Message);

        Assert.Null(database.SharedSchema.Editions?.Find("v1"));
        Assert.That(database.SharedSchema.Tables["prices"].Indexes!.Select(i => i.Name), Is.EquivalentTo(new[] { "prices_amount", "prices_sku", "~pk" }));
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db, HintOld));
    }

    /// <summary>
    /// A type change, then a rename of the copy that took the name of the index. The previous edition finds the original
    /// under its name and does not see the copy. The new edition finds the copy under the new name.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task ATypeChange_ThenARenameOfTheIndexCopy_EachEditionFindsItsOwnIndex(bool complete)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Block(executor, database, "v1", AmountToString, RenameAmountIndex);

        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@base", HintOld));
        CollectionAssert.AreEqual(new[] { "prices_amount", "prices_sku", "~pk" }, await IndexNames(executor, database, db + "@base", "prices"));
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db + "@v1", "SELECT id FROM prices@{FORCE_INDEX=prices_by_amount} WHERE amount = '10'"));
        CollectionAssert.AreEqual(new[] { "prices_by_amount", "prices_sku", "~pk" }, await IndexNames(executor, database, db + "@v1", "prices"));

        await Lifecycle(executor, database, $"ALTER DATABASE {db} {(complete ? "COMPLETE" : "ROLLBACK")} EDITION 'v1'");

        TableSchema prices = database.SharedSchema.Tables["prices"];
        Assert.That(prices.Indexes!.Select(i => i.Name), Is.EquivalentTo(complete
            ? new[] { "prices_by_amount", "prices_sku", "~pk" }
            : new[] { "prices_amount", "prices_sku", "~pk" }));
        Assert.AreEqual(complete ? ColumnType.String : ColumnType.Integer64, prices.Columns!.Single(c => c.Name == "amount").Type);
    }

    /// <summary>
    /// An index of a table that the block created needs no edition data: the previous edition does not see the table.
    /// The rename is an ordinary rename.
    /// </summary>
    [Test]
    public async Task RenameIndex_OfATableThatTheBlockCreated_IsAnOrdinaryRename()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        await Block(executor, database, "v1",
            "CREATE TABLE ledger (id int64 PRIMARY KEY, amount int64 NULL)",
            "CREATE INDEX ledger_amount ON ledger (amount)",
            "ALTER TABLE ledger RENAME INDEX ledger_amount TO ledger_by_amount");

        Assert.IsEmpty(database.SharedSchema.Editions!.Migration!.RenamedIndexes);
        CollectionAssert.AreEqual(new[] { "ledger_by_amount", "~pk" }, await IndexNames(executor, database, db + "@v1", "ledger"));
    }

    /// <summary>
    /// A block refuses the rename of an index that cannot have one name in each edition: an index with no id stores its
    /// entries under its name, and an index with a hidden name belongs to the migration.
    /// </summary>
    [TestCase(null, "legacy", "its entries are stored under its name")]
    [TestCase("I1", "#retired_iI1", "belongs to the migration")]
    public void RenameIndex_InABlock_OfAnIndexThatCannotHaveTwoNames_IsRefused(string? indexId, string indexName, string reason)
    {
        Schema schema = new();
        TableSchema table = new()
        {
            Id = "T1",
            Name = "t",
            Columns = [new TableColumnSchema("c1", "id", ColumnType.Integer64, notNull: true, defaultValue: null)],
        };
        table.Indexes = [new TableIndexSchema(indexId, indexName, ["c1"], IndexType.Multi, SchemaElementState.Public)];
        schema.Tables.Add("t", table);

        NodeAst ast = new(NodeType.AlterTableRenameIndex,
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "t"),
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, indexName),
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, "renamed"),
            null, null, null, null, null);

        CamusDBException e = Assert.Throws<CamusDBException>(() => EditionLifecycleService.RequireAllowedInBlock(schema, ast))!;
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, e.Code);
        StringAssert.Contains(reason, e.Message);
    }

    /// <summary>The block keeps the rule of an ordinary rename: the new name must be free in the table.</summary>
    [Test]
    public async Task RenameIndex_InABlock_ToANameThatAnotherIndexHas_IsRefused()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        CamusDBException e = await Refused(() => Block(executor, database, "v1", "ALTER TABLE prices RENAME INDEX prices_amount TO prices_sku"));
        StringAssert.Contains("prices_sku", e.Message);

        Assert.Null(database.SharedSchema.Editions?.Find("v1"));
        CollectionAssert.AreEqual(new long[] { 1 }, await IdsAs(executor, database, db, HintOld));
    }
}
