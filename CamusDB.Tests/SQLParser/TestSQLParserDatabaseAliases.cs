/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.SQLParser;
using CamusDB.Core.CommandsExecutor.Controllers;

namespace CamusDB.Tests.SQLParser;

/// <summary>
/// Parser-level tests for the database alias statements: <c>RENAME DATABASE … WITH (…)</c> in both forms,
/// <c>ALTER DATABASE … DROP ALIAS …</c> and <c>SHOW DATABASE ALIASES</c>, the refusal of a wrong word in a keyword
/// position, that ALIAS and ALIASES stay usable as ordinary names, and the reader of the rename options.
/// </summary>
public sealed class TestSQLParserDatabaseAliases
{
    [Test]
    public void RenameDatabase_WithoutOptions_HasNoOptionList()
    {
        NodeAst ast = SQLParserProcessor.Parse("RENAME DATABASE shop TO store");

        Assert.AreEqual(NodeType.RenameDatabase, ast.nodeType);
        Assert.AreEqual("shop", ast.leftAst!.yytext);
        Assert.AreEqual("store", ast.rightAst!.yytext);
        Assert.IsNull(ast.extendedOne);
    }

    [Test]
    public void RenameDatabase_WithAlias_InBothForms()
    {
        foreach (string sql in new[]
        {
            "RENAME DATABASE shop TO store WITH (ALIAS = true)",
            "alter database shop rename to store with (alias = TRUE)",
        })
        {
            NodeAst ast = SQLParserProcessor.Parse(sql);

            Assert.AreEqual(NodeType.RenameDatabase, ast.nodeType, sql);
            Assert.AreEqual("shop", ast.leftAst!.yytext, sql);
            Assert.AreEqual("store", ast.rightAst!.yytext, sql);
            Assert.AreEqual(NodeType.UpdateItem, ast.extendedOne!.nodeType, sql);

            (bool keepAlias, TimeSpan? deadline) = DatabaseRenameOptions.Read(ast.extendedOne);
            Assert.IsTrue(keepAlias, sql);
            Assert.IsNull(deadline, sql);
        }
    }

    [Test]
    public void RenameDatabase_WithAliasAndDeadline_ReadsTheDuration()
    {
        NodeAst ast = SQLParserProcessor.Parse("ALTER DATABASE shop RENAME TO store WITH (ALIAS = true, DEADLINE = '7 days')");

        (bool keepAlias, TimeSpan? deadline) = DatabaseRenameOptions.Read(ast.extendedOne);

        Assert.IsTrue(keepAlias);
        Assert.AreEqual(TimeSpan.FromDays(7), deadline);
    }

    [Test]
    public void RenameDatabase_AliasFalse_KeepsNoAlias()
    {
        NodeAst ast = SQLParserProcessor.Parse("RENAME DATABASE shop TO store WITH (ALIAS = false)");

        (bool keepAlias, TimeSpan? deadline) = DatabaseRenameOptions.Read(ast.extendedOne);

        Assert.IsFalse(keepAlias);
        Assert.IsNull(deadline);
    }

    [TestCase("RENAME DATABASE shop TO store WITH (DEADLINE = '1 day')", "needs ALIAS = true")]
    [TestCase("RENAME DATABASE shop TO store WITH (ALIAS = false, DEADLINE = '1 day')", "needs ALIAS = true")]
    [TestCase("RENAME DATABASE shop TO store WITH (ALIAS = true, ALIAS = true)", "more than once")]
    [TestCase("RENAME DATABASE shop TO store WITH (ALIAS = true, DEADLINE = '1 day', DEADLINE = '2 days')", "more than once")]
    [TestCase("RENAME DATABASE shop TO store WITH (ALIAS = 'yes')", "true or false")]
    [TestCase("RENAME DATABASE shop TO store WITH (ALIAS = 1)", "true or false")]
    [TestCase("RENAME DATABASE shop TO store WITH (ALIAS = true, DEADLINE = 5)", "in quotes")]
    [TestCase("RENAME DATABASE shop TO store WITH (ALIAS = true, DEADLINE = '1 month')", "DEADLINE")]
    [TestCase("RENAME DATABASE shop TO store WITH (ALIAS = true, DEADLINE = 'soon')", "DEADLINE")]
    [TestCase("RENAME DATABASE shop TO store WITH (KEEP = true)", "Unknown RENAME DATABASE option 'KEEP'")]
    public void RenameDatabase_BadOptions_AreRefused(string sql, string message)
    {
        NodeAst ast = SQLParserProcessor.Parse(sql);

        CamusDBException? e = Assert.Throws<CamusDBException>(() => DatabaseRenameOptions.Read(ast.extendedOne));
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, e!.Code);
        StringAssert.Contains(message, e.Message);
    }

    [Test]
    public void DropDatabaseAlias_HasTheDatabaseAndTheAlias()
    {
        NodeAst ast = SQLParserProcessor.Parse("alter database store drop Alias shop");

        Assert.AreEqual(NodeType.DropDatabaseAlias, ast.nodeType);
        Assert.AreEqual("store", ast.leftAst!.yytext);
        Assert.AreEqual("shop", ast.rightAst!.yytext);
    }

    [Test]
    public void DropDatabaseAlias_WithAnotherWord_IsASyntaxError()
    {
        CamusDBException? e = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("ALTER DATABASE store DROP NAME shop"));
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, e!.Code);
        StringAssert.Contains("DROP ALIAS", e.Message);
    }

    [Test]
    public void ShowDatabaseAliases_InAnyLetterCase()
    {
        Assert.AreEqual(NodeType.ShowDatabaseAliases, SQLParserProcessor.Parse("SHOW DATABASE ALIASES").nodeType);
        Assert.AreEqual(NodeType.ShowDatabaseAliases, SQLParserProcessor.Parse("show database aliases").nodeType);
    }

    [Test]
    public void ShowDatabase_StaysAPlainShowDatabase()
    {
        Assert.AreEqual(NodeType.ShowDatabase, SQLParserProcessor.Parse("SHOW DATABASE").nodeType);
    }

    [Test]
    public void ShowDatabase_WithAnotherWord_IsASyntaxError()
    {
        CamusDBException? e = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse("SHOW DATABASE NAMES"));
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, e!.Code);
        StringAssert.Contains("SHOW DATABASE ALIASES", e.Message);
    }

    [Test]
    public void AliasAndAliases_StayOrdinaryNames()
    {
        NodeAst create = SQLParserProcessor.Parse("CREATE TABLE alias (aliases int64 PRIMARY KEY)");
        Assert.AreEqual(NodeType.CreateTable, create.nodeType);

        NodeAst select = SQLParserProcessor.Parse("SELECT aliases FROM alias");
        Assert.AreEqual(NodeType.Select, select.nodeType);

        NodeAst rename = SQLParserProcessor.Parse("RENAME DATABASE alias TO aliases");
        Assert.AreEqual(NodeType.RenameDatabase, rename.nodeType);
        Assert.AreEqual("alias", rename.leftAst!.yytext);
        Assert.AreEqual("aliases", rename.rightAst!.yytext);
    }
}
