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
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A CHECK constraint names its columns in SQL text, so a RENAME COLUMN must rewrite the constraint and a
/// DROP COLUMN must not leave one behind. A condition over a missing column passes every row (the
/// evaluator reads the column as NULL), so a stale constraint stops being enforced with no error, and its
/// <c>SHOW CREATE TABLE</c> text no longer replays.
///
/// <para>Cluster mode here; <see cref="TestCheckConstraintColumnChangesStandalone"/> runs every case in
/// standalone mode.</para>
/// </summary>
public class TestCheckConstraintColumnChanges : SetOperationsTestBase
{
    private const string CheckViolation = CamusDBErrorCodes.CheckConstraintViolation;

    private static async Task<DatabaseDescriptor> Reopen(CommandExecutor executor, string dbname)
    {
        await executor.CloseDatabase(new CloseDatabaseTicket(dbname));
        return await executor.OpenDatabase(dbname);
    }

    private static async Task<string> ShowCreate(CommandExecutor executor, DatabaseDescriptor database, string dbname, string table)
    {
        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, "SHOW CREATE TABLE " + table);
        return rows[0].Row["Create Table"].StrValue!;
    }

    private static async Task<CamusDBException> WriteFails(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql, string code)
    {
        CamusDBException? ex = null;
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
        }
        catch (CamusDBException caught)
        {
            ex = caught;
        }

        // A failed write keeps its row locks until the transaction ends.
        await database.Transactions.RollbackIfNotCompletedAsync(tx);

        Assert.IsNotNull(ex, sql + " was expected to fail");
        Assert.AreEqual(code, ex!.Code, sql + ": " + ex.Message);
        return ex;
    }

    private static async Task<CamusDBException> DdlFails(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql, string code)
    {
        CamusDBException? ex = null;
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
        }
        catch (CamusDBException caught)
        {
            ex = caught;
        }

        await database.Transactions.RollbackIfNotCompletedAsync(tx);

        Assert.IsNotNull(ex, sql + " was expected to fail");
        Assert.AreEqual(code, ex!.Code, sql + ": " + ex.Message);
        return ex;
    }

    private static CheckConstraintSchema Check(DatabaseDescriptor database, string table, string name) =>
        database.Schema.Tables[table].CheckConstraints!.Single(c => c.Name == name);

    [Test]
    public async Task AColumnLevelCheck_IsEnforcedByTheNewName_AfterARename()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE chk (id INT64 PRIMARY KEY NOT NULL, a INT64 NOT NULL CHECK (a > 0))");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO chk (id, a) VALUES (1, 5)");

        await ExecDdl(executor, database, dbname, "ALTER TABLE chk RENAME COLUMN a TO b");

        await WriteFails(executor, database, dbname, "INSERT INTO chk (id, b) VALUES (2, -5)", CheckViolation);
        await WriteFails(executor, database, dbname, "UPDATE chk SET b = -7 WHERE id = 1", CheckViolation);

        Assert.AreEqual(1, await ExecNonQuery(executor, database, dbname, "INSERT INTO chk (id, b) VALUES (3, 9)"));
        CollectionAssert.AreEqual(new long?[] { 5, 9 }, await Longs(executor, database, dbname, "SELECT b FROM chk ORDER BY id", "b"));

        string ddl = await ShowCreate(executor, database, dbname, "chk");
        StringAssert.Contains("CHECK (b > 0)", ddl);
        StringAssert.DoesNotContain("(a > 0)", ddl);

        CheckConstraintSchema check = Check(database, "chk", "chk_a_check");
        CollectionAssert.AreEqual(new[] { "b" }, check.ReferencedColumns);
    }

    [Test]
    public async Task ATableLevelCheckOverTwoColumns_IsEnforced_AfterEitherColumnIsRenamed()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname,
            "CREATE TABLE rng (id INT64 PRIMARY KEY NOT NULL, lo INT64, hi INT64, CONSTRAINT rng_order CHECK (lo < hi AND lo >= 0))");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO rng (id, lo, hi) VALUES (1, 1, 10)");

        await ExecDdl(executor, database, dbname, "ALTER TABLE rng RENAME COLUMN lo TO low");
        await WriteFails(executor, database, dbname, "INSERT INTO rng (id, low, hi) VALUES (2, 20, 10)", CheckViolation);
        await WriteFails(executor, database, dbname, "UPDATE rng SET low = 50 WHERE id = 1", CheckViolation);
        await WriteFails(executor, database, dbname, "UPDATE rng SET low = -1 WHERE id = 1", CheckViolation);

        await ExecDdl(executor, database, dbname, "ALTER TABLE rng RENAME COLUMN hi TO high");
        await WriteFails(executor, database, dbname, "UPDATE rng SET high = 0 WHERE id = 1", CheckViolation);
        Assert.AreEqual(1, await ExecNonQuery(executor, database, dbname, "UPDATE rng SET high = 2 WHERE id = 1"));

        StringAssert.Contains("CHECK ((low < high) AND (low >= 0))", await ShowCreate(executor, database, dbname, "rng"));
        CollectionAssert.AreEquivalent(new[] { "low", "high" }, Check(database, "rng", "rng_order").ReferencedColumns);
    }

    [Test]
    public async Task ACheckThatCallsAFunction_IsEnforced_AfterARename_AndTheFunctionNameIsKept()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        // The column is named like the function, so the rename must change the argument only.
        await ExecDdl(executor, database, dbname,
            "CREATE TABLE fn (id INT64 PRIMARY KEY NOT NULL, length STRING, CONSTRAINT fn_len CHECK (length(length) > 0))");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO fn (id, length) VALUES (1, 'x')");

        await ExecDdl(executor, database, dbname, "ALTER TABLE fn RENAME COLUMN length TO title");

        await WriteFails(executor, database, dbname, "INSERT INTO fn (id, title) VALUES (2, '')", CheckViolation);
        await WriteFails(executor, database, dbname, "UPDATE fn SET title = '' WHERE id = 1", CheckViolation);

        StringAssert.Contains("CHECK (length(title) > 0)", await ShowCreate(executor, database, dbname, "fn"));
    }

    [Test]
    public async Task ARenameToAKeyword_WritesTheNameInBackquotes_AndStaysEnforced()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE kw (id INT64 PRIMARY KEY NOT NULL, a INT64 CHECK (a > 0))");

        await ExecDdl(executor, database, dbname, "ALTER TABLE kw RENAME COLUMN a TO `order`");

        await WriteFails(executor, database, dbname, "INSERT INTO kw (id, `order`) VALUES (1, -1)", CheckViolation);
        StringAssert.Contains("CHECK (`order` > 0)", await ShowCreate(executor, database, dbname, "kw"));

        database = await Reopen(executor, dbname);
        await WriteFails(executor, database, dbname, "INSERT INTO kw (id, `order`) VALUES (1, -1)", CheckViolation);
    }

    [Test]
    public async Task ARenameOfAColumnTheCheckDoesNotRead_LeavesTheCheckAsItWas()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE other (id INT64 PRIMARY KEY NOT NULL, a INT64 CHECK (a > 0), note STRING)");
        CheckConstraintSchema before = Check(database, "other", "other_a_check");

        await ExecDdl(executor, database, dbname, "ALTER TABLE other RENAME COLUMN note TO label");

        Assert.AreSame(before, Check(database, "other", "other_a_check"));
        await WriteFails(executor, database, dbname, "INSERT INTO other (id, a, label) VALUES (1, -1, 'x')", CheckViolation);
    }

    [Test]
    public async Task ARenamedCheck_IsEnforced_AfterAReopen()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname,
            "CREATE TABLE ro (id INT64 PRIMARY KEY NOT NULL, a INT64 CHECK (a > 0), s STRING, CHECK (length(s) < 5))");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO ro (id, a, s) VALUES (1, 1, 'ab')");

        await ExecDdl(executor, database, dbname, "ALTER TABLE ro RENAME COLUMN a TO b");
        await ExecDdl(executor, database, dbname, "ALTER TABLE ro RENAME COLUMN s TO t");
        database = await Reopen(executor, dbname);

        await WriteFails(executor, database, dbname, "INSERT INTO ro (id, b, t) VALUES (2, -5, 'x')", CheckViolation);
        await WriteFails(executor, database, dbname, "INSERT INTO ro (id, b, t) VALUES (2, 5, 'toolong')", CheckViolation);
        await WriteFails(executor, database, dbname, "UPDATE ro SET b = -7 WHERE id = 1", CheckViolation);

        string ddl = await ShowCreate(executor, database, dbname, "ro");
        StringAssert.Contains("CHECK (b > 0)", ddl);
        StringAssert.Contains("CHECK (length(t) < 5)", ddl);
    }

    [Test]
    public async Task ShowCreateTable_AfterARename_Replays_AndTheCopyEnforcesTheCheck()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE src (id INT64 PRIMARY KEY NOT NULL, a INT64 NOT NULL CHECK (a > 0))");
        await ExecDdl(executor, database, dbname, "ALTER TABLE src RENAME COLUMN a TO b");

        string ddl = await ShowCreate(executor, database, dbname, "src");
        await ExecDdl(executor, database, dbname, ddl.Replace("`src`", "`copy`", StringComparison.Ordinal));

        await WriteFails(executor, database, dbname, "INSERT INTO copy (id, b) VALUES (1, -5)", CheckViolation);
        Assert.AreEqual(1, await ExecNonQuery(executor, database, dbname, "INSERT INTO copy (id, b) VALUES (1, 5)"));
    }

    [Test]
    public async Task DropColumn_ThatACheckReads_IsRefused_WithTheConstraintName()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE dc (id INT64 PRIMARY KEY NOT NULL, a INT64, b INT64, CHECK (a > 0))");
        var version = database.Schema.Tables["dc"].Version;

        CamusDBException ex = await DdlFails(executor, database, dbname, "ALTER TABLE dc DROP COLUMN a", CamusDBErrorCodes.DependentObjectsExist);
        StringAssert.Contains("dc_check1", ex.Message);

        // Nothing changed: the column is there and the constraint is enforced.
        Assert.AreEqual(version, database.Schema.Tables["dc"].Version);
        Assert.IsTrue(database.Schema.Tables["dc"].Columns!.Any(c => c.Name == "a"));
        await WriteFails(executor, database, dbname, "INSERT INTO dc (id, a, b) VALUES (1, -1, 1)", CheckViolation);

        // A column the check does not read drops, and the check stays.
        await ExecDdl(executor, database, dbname, "ALTER TABLE dc DROP COLUMN b");
        await WriteFails(executor, database, dbname, "INSERT INTO dc (id, a) VALUES (1, -1)", CheckViolation);

        // Once the constraint is gone, the column drops.
        await ExecDdl(executor, database, dbname, "ALTER TABLE dc DROP CONSTRAINT dc_check1");
        await ExecDdl(executor, database, dbname, "ALTER TABLE dc DROP COLUMN a");
        StringAssert.DoesNotContain("CHECK", await ShowCreate(executor, database, dbname, "dc"));
    }

    [Test]
    public async Task DropColumn_ThatACheckReadsInsideAFunction_IsRefused()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname,
            "CREATE TABLE dcf (id INT64 PRIMARY KEY NOT NULL, s STRING, CONSTRAINT dcf_len CHECK (length(s) > 0))");

        CamusDBException ex = await DdlFails(executor, database, dbname, "ALTER TABLE dcf DROP COLUMN s", CamusDBErrorCodes.DependentObjectsExist);
        StringAssert.Contains("dcf_len", ex.Message);
    }

    /// <summary>
    /// The drop apply, for an entry that reached the log without the service's check (an older proposer,
    /// or a race with ADD CONSTRAINT): the constraint goes with the column, the others stay, and the
    /// published list is a new list.
    /// </summary>
    [Test]
    public void WithoutChecksReading_DropsOnlyTheConstraintsThatReadTheColumn()
    {
        CheckConstraintSchema readsA = new() { Name = "c1", Expression = "a > 0", ReferencedColumns = ["a"] };
        CheckConstraintSchema readsB = new() { Name = "c2", Expression = "length(b) > 0", ReferencedColumns = ["b"] };
        CheckConstraintSchema readsBoth = new() { Name = "c3", Expression = "A < b", ReferencedColumns = ["A", "b"] };
        List<CheckConstraintSchema> checks = [readsA, readsB, readsBoth];

        List<CheckConstraintSchema>? kept = CheckConstraintColumnRules.WithoutChecksReading(checks, "a");
        Assert.IsNotNull(kept);
        CollectionAssert.AreEqual(new[] { readsB }, kept);
        Assert.AreEqual(3, checks.Count);

        Assert.IsNull(CheckConstraintColumnRules.WithoutChecksReading(checks, "c"));
        Assert.IsNull(CheckConstraintColumnRules.WithoutChecksReading(null, "a"));
    }

    /// <summary>
    /// The rename never changes a published constraint: the proposer's dry run applies to a clone that
    /// shares these objects with the live schema.
    /// </summary>
    [Test]
    public void WithColumnRenamed_BuildsNewConstraints_AndLeavesThePublishedOnesUnchanged()
    {
        CheckConstraintSchema readsA = new() { Name = "c1", Expression = "a > 0 AND a < 10", ReferencedColumns = ["a"] };
        readsA.ParsedCondition = SQLParserProcessor.ParseCondition(readsA.Expression);
        CheckConstraintSchema readsB = new() { Name = "c2", Expression = "b > 0", ReferencedColumns = ["b"] };
        List<CheckConstraintSchema> checks = [readsA, readsB];

        List<CheckConstraintSchema>? renamed = CheckConstraintColumnRules.WithColumnRenamed(checks, "a", "z");

        Assert.IsNotNull(renamed);
        Assert.AreEqual(2, renamed!.Count);
        Assert.AreEqual("(z > 0) AND (z < 10)", renamed[0].Expression);
        CollectionAssert.AreEqual(new[] { "z" }, renamed[0].ReferencedColumns);
        Assert.IsNotNull(renamed[0].ParsedCondition);
        Assert.AreSame(readsB, renamed[1]);

        Assert.AreEqual("a > 0 AND a < 10", readsA.Expression);
        CollectionAssert.AreEqual(new[] { "a" }, readsA.ReferencedColumns);

        Assert.IsNull(CheckConstraintColumnRules.WithColumnRenamed(checks, "q", "r"));
    }

    /// <summary>
    /// The edition lifecycle gives a column a hidden name, which no SQL text can hold. A plain rename to it cannot
    /// render the condition. The rename rule of a table puts the id token of the column in the text and the hidden
    /// name in the parsed condition, and a rename back to a name that SQL can hold takes the token out again.
    /// </summary>
    [Test]
    public void RenamesFor_AHiddenName_KeepsTheTextParseable_AndTheConditionOnTheColumn()
    {
        TableColumnSchema val = new("c7", "val", ColumnType.Integer64, notNull: false, defaultValue: null);
        CheckConstraintSchema check = new() { Name = "c1", Expression = "val > 0", ReferencedColumns = ["val"] };
        check.ParsedCondition = SQLParserProcessor.ParseCondition(check.Expression);
        TableSchema table = new() { Id = "t1", Name = "limits", Columns = [val], CheckConstraints = [check] };

        Assert.Throws<CamusDBException>(() => CheckConstraintColumnRules.WithColumnRenamed(table.CheckConstraints, "val", "#moving_c7"));

        List<CheckConstraintSchema>? hidden = CheckConstraintColumnRules.RenamesFor(table, val, "#moving_c7");

        Assert.IsNotNull(hidden);
        Assert.AreEqual("__camus_col_c7 > 0", hidden![0].Expression);
        Assert.AreEqual("#moving_c7", hidden[0].ParsedCondition!.leftAst!.yytext);
        CollectionAssert.AreEqual(new[] { "#moving_c7" }, hidden[0].ReferencedColumns);

        TableColumnSchema moved = val.WithName("#moving_c7");
        table.Columns = [moved];
        table.CheckConstraints = hidden;

        // A load of the stored text finds the hidden name again from the token.
        Assert.AreEqual("#moving_c7", CheckConstraintColumnRules.ParseResolved(hidden[0].Expression, table).leftAst!.yytext);

        List<CheckConstraintSchema>? back = CheckConstraintColumnRules.RenamesFor(table, moved, "val");

        Assert.IsNotNull(back);
        Assert.AreEqual("val > 0", back![0].Expression);
        Assert.AreEqual("val", back[0].ParsedCondition!.leftAst!.yytext);
    }

    /// <summary>
    /// <c>ALTER COLUMN … TYPE</c> in an edition block swaps the names of the old column and of its new column. A rename
    /// of either column of the pair to a hidden name keeps the condition, so the condition reads the column that holds
    /// the name after the swap.
    /// </summary>
    [Test]
    public void RenamesFor_AColumnOfATypeChangePair_KeepsTheCondition()
    {
        TableColumnSchema old = new("c1", "amount", ColumnType.Integer64, notNull: false, defaultValue: null);
        TableColumnSchema replacement = new("c2", "#type_cc1", ColumnType.String, notNull: false, defaultValue: null,
            usingExpression: new ColumnUsingExpression("CAST(__camus_col_c1 AS string)", ColumnType.String, ["c1"], ColumnUsingDirection.Up, "base", "amount", replacesColumnId: "c1"));
        CheckConstraintSchema check = new() { Name = "c1", Expression = "amount IS NOT NULL", ReferencedColumns = ["amount"] };
        TableSchema table = new() { Id = "t1", Name = "orders", Columns = [old, replacement], CheckConstraints = [check] };

        Assert.IsTrue(CheckConstraintColumnRules.IsPairColumn(table, old));
        Assert.IsTrue(CheckConstraintColumnRules.IsPairColumn(table, replacement));
        Assert.IsNull(CheckConstraintColumnRules.RenamesFor(table, old, "#retired_cc1"));
    }
}

/// <summary>Every case of <see cref="TestCheckConstraintColumnChanges"/> in standalone mode.</summary>
public sealed class TestCheckConstraintColumnChangesStandalone : TestCheckConstraintColumnChanges
{
    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        CommandValidator validator = new(options);
        CatalogsManager catalogsManager = new(logger);
        return new(validator, catalogsManager, logger, options,
            sharedNode: SharedNode, registry: sharedRegistry!, isClusterMode: false);
    }
}
