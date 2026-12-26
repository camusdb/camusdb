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
using System.Text;
using System.Text.RegularExpressions;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A CHECK condition and a view body are stored as SQL text and parsed again, so a name that is a keyword
/// must keep its backquotes in that text. Without them most keywords make the text invalid, and
/// <c>true</c>, <c>false</c> and <c>null</c> make it read a literal in place of the column, with no error.
///
/// <para>Cluster mode here; <see cref="TestKeywordNamesInStoredSqlStandalone"/> runs every case in
/// standalone mode.</para>
/// </summary>
public class TestKeywordNamesInStoredSql : SetOperationsTestBase
{
    private const string CheckViolation = CamusDBErrorCodes.CheckConstraintViolation;

    private static async Task<DatabaseDescriptor> Reopen(CommandExecutor executor, string dbname)
    {
        await executor.CloseDatabase(new CloseDatabaseTicket(dbname));
        return await executor.OpenDatabase(dbname);
    }

    private static async Task<string> ShowCreate(CommandExecutor executor, DatabaseDescriptor database, string dbname, string kind, string name)
    {
        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, $"SHOW CREATE {kind} {name}");
        return rows[0].Row.First(cell => cell.Key.StartsWith("create ", StringComparison.OrdinalIgnoreCase)).Value.StrValue!;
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

    // ── CHECK constraints ──────────────────────────────────────────────────────

    [Test]
    public async Task AColumnLevelCheck_OnAKeywordColumn_IsEnforced_AndItsDdlReplays()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname,
            "CREATE TABLE src (id INT64 PRIMARY KEY NOT NULL, `order` STRING CHECK (`order` IN ('a', 'b')))");

        Assert.AreEqual(1, await ExecNonQuery(executor, database, dbname, "INSERT INTO src (id, `order`) VALUES (1, 'a')"));
        await WriteFails(executor, database, dbname, "INSERT INTO src (id, `order`) VALUES (2, 'c')", CheckViolation);
        await WriteFails(executor, database, dbname, "UPDATE src SET `order` = 'c' WHERE id = 1", CheckViolation);

        string ddl = await ShowCreate(executor, database, dbname, "TABLE", "src");
        StringAssert.Contains("CHECK (`order` IN ('a', 'b'))", ddl);

        await ExecDdl(executor, database, dbname, ddl.Replace("`src`", "`copy`", StringComparison.Ordinal));
        await WriteFails(executor, database, dbname, "INSERT INTO copy (id, `order`) VALUES (1, 'c')", CheckViolation);

        database = await Reopen(executor, dbname);
        await WriteFails(executor, database, dbname, "INSERT INTO src (id, `order`) VALUES (2, 'c')", CheckViolation);
        await WriteFails(executor, database, dbname, "INSERT INTO copy (id, `order`) VALUES (1, 'c')", CheckViolation);
    }

    [Test]
    public async Task ACheckOnAColumnNamedLikeALiteral_ReadsTheColumn()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await ExecDdl(executor, database, dbname, "CREATE TABLE k1 (id INT64 PRIMARY KEY NOT NULL, `true` BOOL CHECK (`true`))");
        await ExecDdl(executor, database, dbname, "CREATE TABLE k2 (id INT64 PRIMARY KEY NOT NULL, `true` BOOL CHECK (`true` = false))");
        await ExecDdl(executor, database, dbname, "CREATE TABLE k3 (id INT64 PRIMARY KEY NOT NULL, `null` STRING CHECK (`null` IN ('a')))");
        await ExecDdl(executor, database, dbname, "CREATE TABLE k4 (id INT64 PRIMARY KEY NOT NULL, `False` BOOL CHECK (NOT `False`))");

        for (int round = 0; round < 2; round++)
        {
            await WriteFails(executor, database, dbname, "INSERT INTO k1 (id, `true`) VALUES (1, false)", CheckViolation);
            await WriteFails(executor, database, dbname, "INSERT INTO k2 (id, `true`) VALUES (1, true)", CheckViolation);
            await WriteFails(executor, database, dbname, "INSERT INTO k3 (id, `null`) VALUES (1, 'zzz')", CheckViolation);
            await WriteFails(executor, database, dbname, "INSERT INTO k4 (id, `False`) VALUES (1, true)", CheckViolation);

            // The second round reads the constraints from the stored text.
            database = await Reopen(executor, dbname);
        }

        Assert.AreEqual(1, await ExecNonQuery(executor, database, dbname, "INSERT INTO k1 (id, `true`) VALUES (1, true)"));
        Assert.AreEqual(1, await ExecNonQuery(executor, database, dbname, "INSERT INTO k2 (id, `true`) VALUES (1, false)"));
        Assert.AreEqual(1, await ExecNonQuery(executor, database, dbname, "INSERT INTO k3 (id, `null`) VALUES (1, 'a')"));
        Assert.AreEqual(1, await ExecNonQuery(executor, database, dbname, "INSERT INTO k4 (id, `False`) VALUES (1, false)"));

        StringAssert.Contains("CHECK (`true`)", await ShowCreate(executor, database, dbname, "TABLE", "k1"));
        StringAssert.Contains("CHECK (`true` = false)", await ShowCreate(executor, database, dbname, "TABLE", "k2"));
        StringAssert.Contains("CHECK (`null` IN ('a'))", await ShowCreate(executor, database, dbname, "TABLE", "k3"));
        StringAssert.Contains("CHECK (NOT `False`)", await ShowCreate(executor, database, dbname, "TABLE", "k4"));
    }

    [Test]
    public async Task ATableLevelCheck_AndAnAddedCheck_OnKeywordColumns_AreEnforced()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname,
            "CREATE TABLE tl (id INT64 PRIMARY KEY NOT NULL, `group` INT64, `index` INT64, `date` STRING, " +
            "CONSTRAINT c4 CHECK (`group` < `index`))");

        await WriteFails(executor, database, dbname, "INSERT INTO tl (id, `group`, `index`) VALUES (1, 5, 2)", CheckViolation);
        Assert.AreEqual(1, await ExecNonQuery(executor, database, dbname, "INSERT INTO tl (id, `group`, `index`, `date`) VALUES (1, 1, 2, 'd')"));

        await ExecDdl(executor, database, dbname, "ALTER TABLE tl ADD CONSTRAINT c5 CHECK (length(`date`) <> 3)");
        await WriteFails(executor, database, dbname, "UPDATE tl SET `date` = 'abc' WHERE id = 1", CheckViolation);

        string ddl = await ShowCreate(executor, database, dbname, "TABLE", "tl");
        StringAssert.Contains("CHECK (`group` < `index`)", ddl);
        StringAssert.Contains("CHECK (length(`date`) <> 3)", ddl);
    }

    [Test]
    public async Task TwoRenames_OnTheColumnsOfOneCheck_Succeed_WhenTheFirstNewNameIsAKeyword()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE rn (id INT64 PRIMARY KEY NOT NULL, a INT64, b INT64, CHECK (a < b))");

        await ExecDdl(executor, database, dbname, "ALTER TABLE rn RENAME COLUMN a TO `order`");
        await ExecDdl(executor, database, dbname, "ALTER TABLE rn RENAME COLUMN b TO c");

        StringAssert.Contains("CHECK (`order` < c)", await ShowCreate(executor, database, dbname, "TABLE", "rn"));
        await WriteFails(executor, database, dbname, "INSERT INTO rn (id, `order`, c) VALUES (1, 9, 1)", CheckViolation);

        await ExecDdl(executor, database, dbname, "ALTER TABLE rn RENAME COLUMN `order` TO `true`");
        database = await Reopen(executor, dbname);

        StringAssert.Contains("CHECK (`true` < c)", await ShowCreate(executor, database, dbname, "TABLE", "rn"));
        await WriteFails(executor, database, dbname, "INSERT INTO rn (id, `true`, c) VALUES (1, 9, 1)", CheckViolation);
    }

    /// <summary>One table with a column for each word of the lexer, and a check on each column.</summary>
    [Test]
    public async Task EachWordOfTheLexer_CanNameACheckedColumn()
    {
        List<string> words = LexerWords();
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        StringBuilder create = new("CREATE TABLE src (id INT64 PRIMARY KEY NOT NULL");
        foreach (string word in words)
            create.Append(", `").Append(word).Append("` STRING CHECK (`").Append(word).Append("` <> 'x')");
        create.Append(')');

        await ExecDdl(executor, database, dbname, create.ToString());

        string ddl = await ShowCreate(executor, database, dbname, "TABLE", "src");
        await ExecDdl(executor, database, dbname, ddl.Replace("`src`", "`copy`", StringComparison.Ordinal));

        foreach (string word in words)
        {
            foreach (string table in new[] { "src", "copy" })
            {
                CamusDBException ex = await WriteFails(
                    executor, database, dbname, $"INSERT INTO {table} (id, `{word}`) VALUES (1, 'x')", CheckViolation);
                StringAssert.Contains($"src_{word}_check", ex.Message);
            }
        }
    }

    // ── Views ──────────────────────────────────────────────────────────────────

    [TestCase("SELECT id, `order` FROM `table`")]
    [TestCase("SELECT * FROM `table`")]
    [TestCase("SELECT id AS `order` FROM `table`")]
    [TestCase("SELECT id AS `true`, `true` AS `null` FROM `table`")]
    [TestCase("SELECT id, true AS `true`, CAST(NULL AS STRING) AS `null` FROM `table`")]
    [TestCase("SELECT id FROM `table` WHERE `order` = 'a'")]
    [TestCase("SELECT `select`.id, `select`.`order` FROM `table` AS `select` WHERE `select`.`true`")]
    [TestCase("SELECT d.id FROM (SELECT id, `true` AS `null`, `true` FROM `table`) AS d WHERE `null` AND `true`")]
    [TestCase("SELECT `from`.id FROM (SELECT id, `true` FROM `table`) AS `from`(id, `false`) WHERE NOT `from`.`false`")]
    [TestCase("SELECT `order` AS `group`, COUNT(*) AS `limit` FROM `table` GROUP BY `order` ORDER BY `group`")]
    [TestCase("SELECT `order` AS `null`, MAX(id) AS m FROM `table` GROUP BY `order` HAVING `null` = 'a'")]
    [TestCase("WITH `with` AS (SELECT id, `true` FROM `table`) SELECT id FROM `with` WHERE `true` = false")]
    [TestCase("WITH RECURSIVE `union` (`null`) AS (SELECT 1 UNION ALL SELECT `null` + 1 FROM `union` WHERE `null` < 3) SELECT `null` FROM `union`")]
    [TestCase("SELECT `in`.`index` FROM generate_series(1, 3) AS `in`(`index`)")]
    [TestCase("SELECT `as`.`true` FROM (VALUES (true), (false)) AS `as`(`true`) WHERE `as`.`true`")]
    [TestCase("SELECT a.id FROM `table` AS a INNER JOIN `table` AS `left` ON a.id = `left`.id AND `left`.`true`")]
    [TestCase("SELECT a.id FROM `table` AS a WHERE EXISTS (SELECT 1 FROM (SELECT id AS `null` FROM `table`) AS s WHERE `null` = a.id AND a.id > 1)")]
    public async Task AViewWithKeywordNames_GivesTheRowsOfItsQuery_AndItsDdlReplays(string query)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE `table` (id INT64 PRIMARY KEY NOT NULL, `order` STRING, `true` BOOL)");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO `table` (id, `order`, `true`) VALUES (1, 'a', true), (2, 'b', false), (3, 'a', true)");

        List<string> expected = await SortedRows(executor, database, dbname, query);
        Assert.IsNotEmpty(expected, "the query must give rows, or the comparison proves nothing");

        await ExecDdl(executor, database, dbname, "CREATE VIEW v AS " + query);
        CollectionAssert.AreEqual(expected, await SortedRows(executor, database, dbname, "SELECT * FROM v"));

        string ddl = await ShowCreate(executor, database, dbname, "VIEW", "v");
        await ExecDdl(executor, database, dbname, ddl.Replace("VIEW `v`", "VIEW `v2`", StringComparison.Ordinal));
        CollectionAssert.AreEqual(expected, await SortedRows(executor, database, dbname, "SELECT * FROM v2"), ddl);

        // The replayed view has the same text, so a second replay gives the same view.
        Assert.AreEqual(ddl, (await ShowCreate(executor, database, dbname, "VIEW", "v2")).Replace("VIEW `v2`", "VIEW `v`", StringComparison.Ordinal));

        // A materialized view also has a generated row key, so its columns are read by name.
        List<QueryResultRow> names = await ExecQuery(executor, database, dbname, "SELECT * FROM v LIMIT 1");
        string columns = string.Join(", ", names[0].Row.Keys.Select(name => "`" + name + "`"));

        await ExecDdl(executor, database, dbname, "CREATE MATERIALIZED VIEW mv AS " + query);
        CollectionAssert.AreEqual(expected, await SortedRows(executor, database, dbname, $"SELECT {columns} FROM mv"));
        string materialized = await ShowCreate(executor, database, dbname, "MATERIALIZED VIEW", "mv");
        await ExecDdl(executor, database, dbname, materialized.Replace("VIEW `mv`", "VIEW `mv2`", StringComparison.Ordinal));
        CollectionAssert.AreEqual(expected, await SortedRows(executor, database, dbname, $"SELECT {columns} FROM mv2"), materialized);

        database = await Reopen(executor, dbname);
        CollectionAssert.AreEqual(expected, await SortedRows(executor, database, dbname, "SELECT * FROM v"));
    }

    [Test]
    public async Task AViewKeepsItsRows_WhenAColumnItReadsIsRenamedToAKeyword()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL, a BOOL)");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO t (id, a) VALUES (1, true), (2, false)");
        await ExecDdl(executor, database, dbname, "CREATE VIEW v AS SELECT id AS n FROM t WHERE id > 0");
        await ExecDdl(executor, database, dbname, "ALTER TABLE t RENAME TO `select`");

        string ddl = await ShowCreate(executor, database, dbname, "VIEW", "v");
        StringAssert.Contains("FROM `select` AS t", ddl);

        await ExecDdl(executor, database, dbname, ddl.Replace("VIEW `v`", "VIEW `v2`", StringComparison.Ordinal));
        CollectionAssert.AreEqual(new long?[] { 1, 2 }, await SortedLongs(executor, database, dbname, "SELECT n FROM v2", "n"));
    }

    /// <summary>
    /// A stored body holds column ids in place of column names. The name of a function and the target type of
    /// a CAST must stay names: a column can have the same name, and a rename of that column must not change
    /// the call or the cast.
    /// </summary>
    [Test]
    public async Task AViewKeepsItsCallsAndCasts_WhenAColumnWithTheSameNameIsRenamedOrDropped()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY NOT NULL, length STRING, upper STRING, bigint STRING, json STRING)");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO t (id, length, upper, bigint) VALUES (1, 'abc', 'x', '1'), (2, 'abcd', 'y', '2')");
        await ExecDdl(executor, database, dbname, "CREATE VIEW v AS SELECT id AS n, upper(length) AS u FROM t WHERE length(length) = 3");
        await ExecDdl(executor, database, dbname, "CREATE VIEW c AS SELECT CAST(bigint AS bigint) AS n FROM t WHERE CAST('1' AS json) IS NOT NULL");
        await ExecDdl(executor, database, dbname, "CREATE MATERIALIZED VIEW mv AS SELECT id AS n FROM t WHERE length(length) = 3");

        await ExecDdl(executor, database, dbname, "ALTER TABLE t RENAME COLUMN length TO `order`");
        await ExecDdl(executor, database, dbname, "ALTER TABLE t RENAME COLUMN bigint TO `text`");
        await ExecDdl(executor, database, dbname, "ALTER TABLE t DROP COLUMN upper");
        await ExecDdl(executor, database, dbname, "ALTER TABLE t DROP COLUMN json");

        StringAssert.EndsWith(
            "AS SELECT CAST(`text` AS bigint) AS n FROM t WHERE CAST('1' AS json) IS NOT NULL",
            await ShowCreate(executor, database, dbname, "VIEW", "c"));
        CollectionAssert.AreEqual(new long?[] { 1, 2 }, await SortedLongs(executor, database, dbname, "SELECT n FROM c", "n"));

        StringAssert.EndsWith(
            "AS SELECT id AS n, upper(`order`) AS u FROM t WHERE length(`order`) = 3",
            await ShowCreate(executor, database, dbname, "VIEW", "v"));
        CollectionAssert.AreEqual(new long?[] { 1 }, await Longs(executor, database, dbname, "SELECT n FROM v", "n"));

        await ExecNonQuery(executor, database, dbname, "INSERT INTO t (id, `order`) VALUES (3, 'xyz')");
        await ExecDdl(executor, database, dbname, "REFRESH MATERIALIZED VIEW mv");
        CollectionAssert.AreEqual(new long?[] { 1, 3 }, await SortedLongs(executor, database, dbname, "SELECT n FROM mv", "n"));
    }

    // ── Other stored or printed text ───────────────────────────────────────────

    [Test]
    public async Task ShowCreateSequence_Replays_WhenTheNameIsAKeyword()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE SEQUENCE `order` START WITH 5");

        string ddl = await ShowCreate(executor, database, dbname, "SEQUENCE", "`order`");
        StringAssert.StartsWith("CREATE SEQUENCE `order` START WITH 5", ddl);

        await ExecDdl(executor, database, dbname, "DROP SEQUENCE `order`");
        await ExecDdl(executor, database, dbname, ddl);
        Assert.AreEqual(ddl, await ShowCreate(executor, database, dbname, "SEQUENCE", "`order`"));
    }

    [Test]
    public async Task AnExpressionIndex_OnAKeywordColumn_IsUsed_AndItsDdlReplays()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE src (id INT64 PRIMARY KEY NOT NULL, `order` STRING, `true` INT64)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX lower_order ON src (lower(`order`))");
        await ExecDdl(executor, database, dbname, "CREATE INDEX true_neg ON src ((`true` * -1))");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO src (id, `order`, `true`) VALUES (1, 'A', 3), (2, 'B', 4)");

        foreach ((string predicate, string index, long id) in new[] { ("lower(`order`) = 'b'", "lower_order", 2L), ("`true` * -1 = -3", "true_neg", 1L) })
        {
            List<QueryResultRow> plan = await ExecQuery(executor, database, dbname, "EXPLAIN SELECT id FROM src WHERE " + predicate);
            StringAssert.Contains(index, string.Join('\n', plan.SelectMany(r => r.Row.Values).Select(v => v.StrValue)));
            CollectionAssert.AreEqual(new long?[] { id }, await Longs(executor, database, dbname, "SELECT id FROM src WHERE " + predicate, "id"));
        }

        string ddl = await ShowCreate(executor, database, dbname, "TABLE", "src");
        StringAssert.Contains("(lower(`order`))", ddl);
        await ExecDdl(executor, database, dbname, ddl.Replace("`src`", "`copy`", StringComparison.Ordinal));
    }

    /// <summary>
    /// The planner compares two index expressions by their text, so a column named <c>true</c> and the
    /// literal must not give the same text: the scan of the one would answer a query on the other.
    /// </summary>
    [Test]
    public void TheCanonicalText_KeepsAColumnNamedLikeALiteralApartFromTheLiteral()
    {
        static string? Text(string sql) => IndexExpressionBinder.Canonical(SQLParserProcessor.ParseCondition(sql), static name => name);

        Assert.AreNotEqual(Text("a = true"), Text("a = `true`"));
        Assert.AreNotEqual(Text("a IN (NULL, 1)"), Text("a IN (`null`, 1)"));
        Assert.AreEqual(Text("LOWER(`Order`)"), Text("lower(`order`)"));
    }

    /// <summary>
    /// The text of a stored condition is not the text of a statement, so a position in it would point the
    /// user at the wrong place.
    /// </summary>
    [Test]
    public void AConditionThatDoesNotParse_ReportsItsText_AndNoPosition()
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(() => SQLParserProcessor.ParseCondition("order > 0"))!;

        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code);
        StringAssert.Contains("order > 0", ex.Message);
        StringAssert.Contains("TORDER", ex.Message);
        StringAssert.DoesNotContain("col ", ex.Message);
    }

    private static async Task<List<string>> SortedRows(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, sql);

        List<string> texts = rows
            .Select(row => string.Join(", ", row.Row.OrderBy(cell => cell.Key, StringComparer.Ordinal).Select(cell => $"{cell.Key}={cell.Value}")))
            .ToList();

        texts.Sort(StringComparer.Ordinal);
        return texts;
    }

    /// <summary>
    /// Every word that a definition of the lexer spells, in lower case, read from the lexer source, so a
    /// keyword added later is covered with no change here.
    /// </summary>
    private static List<string> LexerWords()
    {
        DirectoryInfo? directory = new(TestContext.CurrentContext.TestDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "CamusDB.sln")))
            directory = directory.Parent;

        Assert.IsNotNull(directory, "the repository root was not found");
        string lexer = Path.Combine(directory!.FullName, "CamusDB.Core", "SQLParser", "SQLParser.Language.analyzer.lex");

        SortedSet<string> words = new(StringComparer.Ordinal);
        foreach (string line in File.ReadLines(lexer))
        {
            Match definition = Regex.Match(line, @"^T\w+\s+((?:\([A-Z]\|[a-z]\)|\([0-9_]\)|_)+)\s*$");
            if (definition.Success)
                words.Add(Regex.Replace(definition.Groups[1].Value, @"\([A-Z]\|([a-z])\)|\(([0-9_])\)", "$1$2"));
        }

        CollectionAssert.IsSubsetOf(
            new[] { "true", "false", "null", "order", "user", "key", "varchar", "int64", "object_id", "current_date", "using", "sequence" }, words);
        Assert.Greater(words.Count, 140, "the pattern no longer matches the definitions of the lexer");
        return [.. words];
    }
}

/// <summary>Every case of <see cref="TestKeywordNamesInStoredSql"/> in standalone mode.</summary>
public sealed class TestKeywordNamesInStoredSqlStandalone : TestKeywordNamesInStoredSql
{
    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        CommandValidator validator = new(options);
        CatalogsManager catalogsManager = new(logger);
        return new(validator, catalogsManager, logger, options,
            sharedNode: SharedNode, registry: sharedRegistry!, isClusterMode: false);
    }
}
