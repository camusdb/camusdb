/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System; using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Catalogs.Editions;

namespace CamusDB.Tests.SQLParser;

/// <summary>
/// Parser-level tests for the schema edition statements: the AST shape of each form, the refusal of a
/// wrong word in a keyword position, and that EDITION, EDITIONS, COMPLETE and DEADLINE stay usable as
/// ordinary names. Also covers the two helpers that read edition text: the deadline duration and the
/// <c>database@edition</c> request name.
/// </summary>
public sealed class TestSQLParserEditions
{
    [Test]
    public void BeginEdition_WithoutOptions()
    {
        NodeAst ast = SQLParserProcessor.Parse("BEGIN EDITION 'v42'");

        Assert.AreEqual(NodeType.BeginEdition, ast.nodeType);
        Assert.AreEqual("v42", SqlStringLiteral.Decode(ast.leftAst!.yytext!));
        Assert.IsNull(ast.rightAst);
    }

    [Test]
    public void BeginEdition_WithDeadline_InAnyLetterCase()
    {
        NodeAst ast = SQLParserProcessor.Parse("begin Edition 'v42' with (deadline = '2 hours')");

        Assert.AreEqual(NodeType.BeginEdition, ast.nodeType);
        Assert.AreEqual("v42", SqlStringLiteral.Decode(ast.leftAst!.yytext!));
        Assert.AreEqual(NodeType.UpdateItem, ast.rightAst!.nodeType);
        Assert.AreEqual("deadline", ast.rightAst.leftAst!.yytext);
        Assert.AreEqual("2 hours", SqlStringLiteral.Decode(ast.rightAst.rightAst!.yytext!));
    }

    [Test]
    public void Begin_StaysAPlainBegin()
    {
        Assert.AreEqual(NodeType.Begin, SQLParserProcessor.Parse("BEGIN").nodeType);
        Assert.AreEqual(NodeType.Begin, SQLParserProcessor.Parse("START TRANSACTION").nodeType);
    }

    [Test]
    public void BeginEdition_WithAnotherWord_IsASyntaxError()
    {
        CamusDBException? e = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("BEGIN VERSION 'v42'"));
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, e!.Code);
        StringAssert.Contains("BEGIN EDITION", e.Message);
    }

    [Test]
    public void BeginEdition_WithoutAName_IsASyntaxError()
    {
        Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("BEGIN EDITION"));
        Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("BEGIN EDITION v42"));
    }

    [Test]
    public void CompleteEdition()
    {
        NodeAst ast = SQLParserProcessor.Parse("ALTER DATABASE shop COMPLETE EDITION 'v42'");

        Assert.AreEqual(NodeType.CompleteEdition, ast.nodeType);
        Assert.AreEqual("shop", ast.leftAst!.yytext);
        Assert.AreEqual("v42", SqlStringLiteral.Decode(ast.rightAst!.yytext!));
        Assert.IsNull(ast.yytext);
    }

    [Test]
    public void CompleteEdition_Force()
    {
        NodeAst ast = SQLParserProcessor.Parse("ALTER DATABASE shop COMPLETE EDITION 'v42' FORCE");

        Assert.AreEqual(NodeType.CompleteEdition, ast.nodeType);
        Assert.AreEqual("shop", ast.leftAst!.yytext);
        Assert.AreEqual("v42", SqlStringLiteral.Decode(ast.rightAst!.yytext!));
        Assert.AreEqual("force", ast.yytext);
    }

    [Test]
    public void RollbackEdition()
    {
        NodeAst ast = SQLParserProcessor.Parse("alter database shop rollback edition 'v42'");

        Assert.AreEqual(NodeType.RollbackEdition, ast.nodeType);
        Assert.AreEqual("shop", ast.leftAst!.yytext);
        Assert.AreEqual("v42", SqlStringLiteral.Decode(ast.rightAst!.yytext!));
    }

    [Test]
    public void AlterEditionSetDeadline()
    {
        NodeAst ast = SQLParserProcessor.Parse("ALTER DATABASE shop ALTER EDITION 'v42' SET (DEADLINE = '1 day')");

        Assert.AreEqual(NodeType.AlterEditionSet, ast.nodeType);
        Assert.AreEqual("shop", ast.leftAst!.yytext);
        Assert.AreEqual("v42", SqlStringLiteral.Decode(ast.rightAst!.yytext!));
        Assert.AreEqual(NodeType.UpdateItem, ast.extendedOne!.nodeType);
        Assert.AreEqual("DEADLINE", ast.extendedOne.leftAst!.yytext);
        Assert.AreEqual("1 day", SqlStringLiteral.Decode(ast.extendedOne.rightAst!.yytext!));
    }

    [Test]
    public void AlterDatabase_EditionForms_WithAWrongWord_AreSyntaxErrors()
    {
        CamusDBException? e = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("ALTER DATABASE shop FINISH EDITION 'v42'"));
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, e!.Code);
        StringAssert.Contains("COMPLETE EDITION", e.Message);

        e = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("ALTER DATABASE shop COMPLETE VERSION 'v42'"));
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, e!.Code);

        e = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("ALTER DATABASE shop ROLLBACK VERSION 'v42'"));
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, e!.Code);
        StringAssert.Contains("ROLLBACK EDITION", e.Message);

        e = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("ALTER DATABASE shop ALTER VERSION 'v42' SET (deadline = '1h')"));
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, e!.Code);
        StringAssert.Contains("ALTER EDITION", e.Message);
    }

    [Test]
    public void RenameDatabase_StillParses()
    {
        NodeAst ast = SQLParserProcessor.Parse("ALTER DATABASE shop RENAME TO store");
        Assert.AreEqual(NodeType.RenameDatabase, ast.nodeType);
    }

    [Test]
    public void ShowEdition()
    {
        NodeAst ast = SQLParserProcessor.Parse("SHOW EDITION 'v42'");

        Assert.AreEqual(NodeType.ShowEdition, ast.nodeType);
        Assert.AreEqual("v42", SqlStringLiteral.Decode(ast.leftAst!.yytext!));
        Assert.AreEqual(NodeType.ShowEdition, SQLParserProcessor.Parse("show edition 'v42'").nodeType);

        CamusDBException e = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("SHOW EDITIONZ 'v42'"))!;
        StringAssert.Contains("SHOW EDITION '<edition>'", e.Message);
    }

    [Test]
    public void ShowEditions()
    {
        Assert.AreEqual(NodeType.ShowEditions, SQLParserProcessor.Parse("SHOW EDITIONS").nodeType);
        Assert.AreEqual(NodeType.ShowEditions, SQLParserProcessor.Parse("show editions").nodeType);
    }

    [Test]
    public void EditionWords_StayUsableAsNames()
    {
        NodeAst create = SQLParserProcessor.Parse(
            "CREATE TABLE edition (id OID PRIMARY KEY, editions STRING, complete BOOL, deadline STRING)");
        Assert.AreEqual(NodeType.CreateTable, create.nodeType);
        Assert.AreEqual("edition", create.leftAst!.yytext);

        NodeAst select = SQLParserProcessor.Parse("SELECT editions, complete, deadline FROM edition WHERE complete = true");
        Assert.AreEqual(NodeType.Select, select.nodeType);
    }

    [TestCase("2h", 2 * 3600)]
    [TestCase("2 hours", 2 * 3600)]
    [TestCase("90 minutes", 90 * 60)]
    [TestCase("90 MINUTES", 90 * 60)]
    [TestCase("1 day", 24 * 3600)]
    [TestCase("1 day 6 hours", 30 * 3600)]
    [TestCase("45s", 45)]
    [TestCase("1 week", 7 * 24 * 3600)]
    public void EditionDuration_ReadsFixedDurations(string text, long seconds)
    {
        Assert.IsTrue(EditionDuration.TryParse(text, out TimeSpan duration, out string? error), error);
        Assert.AreEqual(TimeSpan.FromSeconds(seconds), duration);
    }

    [TestCase(null, "required")]
    [TestCase("", "required")]
    [TestCase("   ", "required")]
    [TestCase("0 hours", "greater than zero")]
    [TestCase("-2 hours", "greater than zero")]
    [TestCase("1 hour -2 hours", "greater than zero")]
    [TestCase("1 month", "no fixed length")]
    [TestCase("1 year", "no fixed length")]
    [TestCase("2 fortnights", "not a duration")]
    [TestCase("soon", "not a duration")]
    [TestCase("99999999999 days", "out of range")]
    public void EditionDuration_RefusesOtherText(string? text, string reason)
    {
        Assert.IsFalse(EditionDuration.TryParse(text, out _, out string? error));
        StringAssert.Contains(reason, error);

        CamusDBException? e = Assert.Throws<CamusDBException>(() => EditionDuration.Parse(text, "DEADLINE"));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, e!.Code);
        StringAssert.StartsWith("DEADLINE: ", e.Message);
    }

    [Test]
    public void EditionNames_Split_WithoutASeparator_GivesTheNameItself()
    {
        (string database, string? edition) = EditionNames.Split("shop", 64);

        Assert.AreEqual("shop", database);
        Assert.IsNull(edition);
    }

    [Test]
    public void EditionNames_Split_GivesTheDatabaseAndTheEdition()
    {
        (string database, string? edition) = EditionNames.Split("shop@v42", 64);

        Assert.AreEqual("shop", database);
        Assert.AreEqual("v42", edition);
    }

    [TestCase("@v42", "no database")]
    [TestCase("shop@", "no edition")]
    [TestCase("shop@@v42", "more than one")]
    [TestCase("shop@v42@v43", "more than one")]
    [TestCase("shop@v-42", "invalid characters")]
    [TestCase("shop@v 42", "invalid characters")]
    public void EditionNames_Split_RefusesAMalformedName(string requestName, string reason)
    {
        CamusDBException? e = Assert.Throws<CamusDBException>(() => EditionNames.Split(requestName, 64));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, e!.Code);
        StringAssert.Contains(reason, e.Message);
    }

    [Test]
    public void EditionNames_Validate_RefusesATooLongName()
    {
        CamusDBException? e = Assert.Throws<CamusDBException>(() => EditionNames.Validate(new string('v', 65), 64));
        Assert.AreEqual(CamusDBErrorCodes.SchemaLimitExceeded, e!.Code);

        Assert.DoesNotThrow(() => EditionNames.Validate(new string('v', 64), 64));
        Assert.DoesNotThrow(() => EditionNames.Validate("V_42", 64));
    }

    [Test]
    public void EditionOptions_ReadTheDeadline()
    {
        NodeAst ast = SQLParserProcessor.Parse("BEGIN EDITION 'v42' WITH (Deadline = '2 hours')");

        Assert.AreEqual(TimeSpan.FromHours(2), EditionStatementOptions.ReadDeadline(ast.rightAst, CamusDBOptions.Default));
        Assert.IsNull(EditionStatementOptions.ReadDeadline(null, CamusDBOptions.Default));
    }

    [TestCase("BEGIN EDITION 'v42' WITH (dedline = '2 hours')", "Unknown edition option 'dedline'")]
    [TestCase("BEGIN EDITION 'v42' WITH (deadline = '2 hours', deadline = '3 hours')", "more than once")]
    [TestCase("BEGIN EDITION 'v42' WITH (deadline = '2 hours', drain = '3 hours')", "Unknown edition option 'drain'")]
    [TestCase("BEGIN EDITION 'v42' WITH (deadline = 7200)", "in quotes")]
    [TestCase("BEGIN EDITION 'v42' WITH (deadline = true)", "in quotes")]
    [TestCase("BEGIN EDITION 'v42' WITH (deadline = 'soon')", "not a duration")]
    [TestCase("BEGIN EDITION 'v42' WITH (deadline = '30 seconds')", "shorter than the smallest deadline")]
    [TestCase("BEGIN EDITION 'v42' WITH (deadline = '31 days')", "longer than the largest deadline")]
    public void EditionOptions_RefuseABadList(string sql, string reason)
    {
        NodeAst ast = SQLParserProcessor.Parse(sql);

        CamusDBException? e = Assert.Throws<CamusDBException>(
            () => EditionStatementOptions.ReadDeadline(ast.rightAst, CamusDBOptions.Default));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, e!.Code);
        StringAssert.Contains(reason, e.Message);
    }

    [Test]
    public void EditionOptions_UseTheLimitsOfTheOptions()
    {
        CamusDBOptions options = CamusDBOptions.Default with { EditionMinDeadlineMs = 1_000, EditionMaxDeadlineMs = 10_000 };
        NodeAst ast = SQLParserProcessor.Parse("ALTER DATABASE shop ALTER EDITION 'v42' SET (deadline = '5 seconds')");

        Assert.AreEqual(TimeSpan.FromSeconds(5), EditionStatementOptions.ReadDeadline(ast.extendedOne, options));

        ast = SQLParserProcessor.Parse("ALTER DATABASE shop ALTER EDITION 'v42' SET (deadline = '11 seconds')");
        Assert.Throws<CamusDBException>(() => EditionStatementOptions.ReadDeadline(ast.extendedOne, options));
    }

    [Test]
    public void EditionNames_CompareWithoutLetterCase()
    {
        Assert.AreEqual(0, EditionNames.Comparer.Compare("V42", "v42"));
    }
}
