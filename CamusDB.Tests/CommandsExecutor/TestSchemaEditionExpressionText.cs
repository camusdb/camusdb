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

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The text that <c>SHOW EDITION</c> shows for a <c>USING</c> or <c>DOWN USING</c> expression: parsed again, it gives
/// the expression that the catalog stores, with the column names of the edition in place of the column id tokens.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    /// <summary>The expression part of a <c>column_expression</c> row of <c>SHOW EDITION</c>: the text in <c>KEYWORD (…)</c>.</summary>
    private static string ShownExpression(Dictionary<string, ColumnValue> row, string keyword)
    {
        string detail = row["detail"].StrValue!;
        StringAssert.StartsWith(keyword + " (", detail);
        StringAssert.EndsWith(")", detail);
        return detail.Substring(keyword.Length + 2, detail.Length - keyword.Length - 3);
    }

    /// <summary>
    /// The canonical text of <paramref name="sql"/>, with each column read through <paramref name="resolve"/>: two
    /// spellings of one expression give one text.
    /// </summary>
    private static string CanonicalText(string sql, Func<string, string?> resolve) =>
        IndexExpressionBinder.Canonical(SQLParserProcessor.ParseCondition(sql), resolve)
            ?? throw new AssertionException($"'{sql}' reads a column the test does not know");

    /// <summary>
    /// The fault this test covers: <c>SHOW EDITION</c> showed <c>DOWN USING (CAST(total AS float64) / 100)</c> with the
    /// division inside the <c>CAST</c>. For each binary operator after a <c>CAST</c>, and a <c>CAST</c> inside one, the
    /// shown text parses to the stored expression.
    /// </summary>
    [TestCase("CAST(total AS float64) / 100", "CAST(total * 100 AS int64)")]
    [TestCase("CAST(total AS float64) * 0.01", "CAST(total AS int64) * 100")]
    [TestCase("CAST(total AS float64) + 0.5", "CAST(total AS int64) + 1")]
    [TestCase("CAST(total AS float64) - 0.5", "CAST(total AS int64) - 1")]
    [TestCase("CAST(CAST(total AS string) || '0' AS float64)", "length(CAST(total AS string) || '0')")]
    [TestCase("1 + CAST(total AS float64) / 100", "CAST(total * 100 AS int64) - 1")]
    [TestCase("CAST(total AS float64) / 100 * 2", "CAST(total * 100 AS int64)")]
    public async Task ShowEdition_ShowsEachExpression_AsTextThatParsesToTheStoredExpression(string down, string up)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE TABLE prices (id int64 PRIMARY KEY, total float64 NULL)");
        await Write(executor, database, "INSERT INTO prices (id, total) VALUES (1, 9.9)");

        await Block(executor, database, "v2", $"ALTER TABLE prices ALTER COLUMN total TYPE int64 USING ({up}) DOWN USING ({down})");

        TableSchema prices = database.SharedSchema.Tables["prices"];
        TableColumnSchema upColumn = prices.Columns!.Single(c => c.UsingExpression is { Direction: ColumnUsingDirection.Up });
        TableColumnSchema downColumn = prices.Columns!.Single(c => c.UsingExpression is { Direction: ColumnUsingDirection.Down });

        // The shown text names the column of the new edition for each expression; the stored text names it by id.
        string? ByName(string name) => string.Equals(name, "total", StringComparison.OrdinalIgnoreCase) ? "c" : null;

        string? ById(string reference, TableColumnSchema read) =>
            StoredColumnRef.TryGetColumnId(reference, out string id) && id == read.Id ? "c" : null;

        List<Dictionary<string, ColumnValue>> rows = (await Query(executor, database, "SHOW EDITION 'v2'"))
            .Where(row => row["kind"].StrValue == "column_expression")
            .ToList();

        Dictionary<string, ColumnValue> downRow = rows.Single(row => row["detail"].StrValue!.StartsWith("DOWN USING", StringComparison.Ordinal));
        Dictionary<string, ColumnValue> upRow = rows.Single(row => !row["detail"].StrValue!.StartsWith("DOWN USING", StringComparison.Ordinal));

        Assert.AreEqual(
            CanonicalText(downColumn.UsingExpression!.Sql, reference => ById(reference, upColumn)),
            CanonicalText(ShownExpression(downRow, "DOWN USING"), ByName),
            downRow["detail"].StrValue);

        Assert.AreEqual(
            CanonicalText(upColumn.UsingExpression!.Sql, reference => ById(reference, downColumn)),
            CanonicalText(ShownExpression(upRow, "USING"), ByName),
            upRow["detail"].StrValue);

        // The statement as the user wrote it, canonical, is the stored expression.
        Assert.AreEqual(CanonicalText(down, ByName), CanonicalText(downColumn.UsingExpression!.Sql, reference => ById(reference, upColumn)));
    }

    /// <summary>
    /// <c>SHOW CREATE TABLE</c> and <c>SHOW INDEXES</c> of an expression index with a <c>CAST</c> and a binary operator: the
    /// shown statement, run again under another table name, stores the same expression, so a dump that writes it creates
    /// the same index.
    /// </summary>
    [TestCase("CAST(a AS float64) / 100")]
    [TestCase("CAST(a AS float64) * 2 + 1")]
    [TestCase("1 - CAST(a AS float64) / 100")]
    [TestCase("CAST(CAST(a AS string) || 'x' AS string)")]
    public async Task ExpressionIndex_WithACastAndAnOperator_IsShownAsTextThatParsesToTheStoredExpression(string expression)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE TABLE amounts (id int64 PRIMARY KEY, a int64 NULL)");
        await Ddl(executor, database, $"CREATE INDEX amounts_scaled ON amounts (({expression}))");

        string create = (await Query(executor, database, "SHOW CREATE TABLE amounts")).Single().Values
            .Select(value => value.StrValue).Single(text => text is not null && text.StartsWith("CREATE TABLE", StringComparison.OrdinalIgnoreCase))!;

        await Ddl(executor, database, create.Replace("`amounts`", "`amounts_copy`", StringComparison.Ordinal));

        string StoredCanonical(string table)
        {
            TableSchema schema = database.SharedSchema.Tables[table];
            string columnId = schema.Columns!.Single(c => c.Name == "a").Id;
            IndexKeyExpression stored = schema.Indexes!.Single(i => i.Name == "amounts_scaled").KeyExpressions!.Single();
            return CanonicalText(stored.Sql, reference => StoredColumnRef.TryGetColumnId(reference, out string id) && id == columnId ? "c" : null);
        }

        string expected = CanonicalText(expression, name => string.Equals(name, "a", StringComparison.OrdinalIgnoreCase) ? "c" : null);

        Assert.AreEqual(expected, StoredCanonical("amounts"));
        Assert.AreEqual(expected, StoredCanonical("amounts_copy"), create);

        string shownKey = (await Query(executor, database, "SHOW INDEXES FROM amounts"))
            .Single(row => row["Key_name"].StrValue == "amounts_scaled")["Key"].StrValue!;
        Assert.AreEqual(expected, CanonicalText(shownKey, name => string.Equals(name, "a", StringComparison.OrdinalIgnoreCase) ? "c" : null), shownKey);
    }
}
