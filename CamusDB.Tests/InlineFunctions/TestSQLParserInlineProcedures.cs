/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Extensions.Inline;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.InlineFunctions;

/// <summary>
/// The syntax of the procedure statements. PROCEDURE, PROCEDURES, LANGUAGE and OWNER are words that the
/// grammar checks without reserving them, so each stays usable as a name.
/// </summary>
[TestFixture]
public sealed class TestSQLParserInlineProcedures
{
    [Test]
    public void CreateProcedure_ParsesEveryPart()
    {
        NodeAst ast = SQLParserProcessor.Parse(
            "CREATE PROCEDURE Transfer(source STRING, amount INT64, tags ARRAY(STRING)) LANGUAGE csharp AS $$ return; $$");

        Assert.AreEqual(NodeType.CreateProcedure, ast.nodeType);
        Assert.AreEqual("Transfer", ast.leftAst!.yytext, "the name keeps the case the statement wrote");
        Assert.AreEqual(" return; ", ast.extendedTwo!.yytext, "the body is the text between the quotes, with its spaces");
        Assert.AreEqual("csharp", ast.extendedThree!.yytext);
        Assert.IsNull(ast.extendedOne, "a procedure has no result type");

        Assert.AreEqual(NodeType.FunctionParameterList, ast.rightAst!.nodeType);
        Assert.AreEqual("tags", ast.rightAst.rightAst!.leftAst!.yytext);
        Assert.AreEqual(NodeType.TypeArray, ast.rightAst.rightAst.rightAst!.nodeType);

        NodeAst replace = SQLParserProcessor.Parse("create or replace procedure p() language CSharp as $body$ var a = \"$$\"; $body$;");
        Assert.AreEqual(NodeType.CreateOrReplaceProcedure, replace.nodeType);
        Assert.IsNull(replace.rightAst, "no parameters");
        Assert.AreEqual(" var a = \"$$\"; ", replace.extendedTwo!.yytext);
    }

    [Test]
    public void TheOtherStatements()
    {
        NodeAst drop = SQLParserProcessor.Parse("DROP PROCEDURE transfer");
        Assert.AreEqual(NodeType.DropProcedure, drop.nodeType);
        Assert.AreEqual("transfer", drop.leftAst!.yytext);
        Assert.IsNull(drop.yytext);

        Assert.AreEqual("if exists", SQLParserProcessor.Parse("DROP PROCEDURE IF EXISTS transfer").yytext);

        NodeAst owner = SQLParserProcessor.Parse("ALTER PROCEDURE transfer OWNER TO alice");
        Assert.AreEqual(NodeType.AlterProcedureOwnerTo, owner.nodeType);
        Assert.AreEqual("transfer", owner.leftAst!.yytext);
        Assert.AreEqual("alice", owner.rightAst!.yytext);

        Assert.AreEqual(NodeType.ShowProcedures, SQLParserProcessor.Parse("SHOW PROCEDURES").nodeType);

        NodeAst show = SQLParserProcessor.Parse("SHOW CREATE PROCEDURE transfer");
        Assert.AreEqual(NodeType.ShowCreateProcedure, show.nodeType);
        Assert.AreEqual("transfer", show.leftAst!.yytext);

        Assert.AreEqual(NodeType.Call, SQLParserProcessor.Parse("CALL transfer('a', 1)").nodeType);
    }

    [TestCase("CALL `order`()", 0)]
    [TestCase("call `order`(1)", 1)]
    [TestCase("CALL `order`('a', 1 + 2);", 2)]
    public void Call_TakesAQuotedName(string sql, int arguments)
    {
        NodeAst call = SQLParserProcessor.Parse(sql);

        Assert.AreEqual(NodeType.Call, call.nodeType);
        Assert.AreEqual("order", call.leftAst!.yytext, "the name has no quotes");
        Assert.AreEqual(arguments, NodeShapes.BuildArguments(call.rightAst).Length);
    }

    [Test]
    public void AnotherWordBeforeAQuotedNameAndParentheses_IsNotACall()
    {
        CamusDBException wrong = Assert.Catch<CamusDBException>(() => SQLParserProcessor.Parse("EXECUTE `order`(1)"))!;
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, wrong.Code);
        StringAssert.Contains("EXECUTE is not a supported statement", wrong.Message);
    }

    [TestCase("CREATE PROCEDURE p() DIALECT csharp AS $$ return; $$")]
    [TestCase("CREATE OR RECREATE PROCEDURE p() LANGUAGE csharp AS $$ return; $$")]
    [TestCase("CREATE PROCEDURE p() RETURNS INT64 LANGUAGE csharp AS $$ return 1; $$")]
    [TestCase("CREATE PROCEDURE p")]
    public void AWrongWord_GetsTheFormOfTheStatement(string sql)
    {
        CamusDBException wrong = Assert.Catch<CamusDBException>(() => SQLParserProcessor.Parse(sql))!;
        StringAssert.Contains("Expected: CREATE [OR REPLACE] PROCEDURE <name>", wrong.Message);
    }

    [Test]
    public void AReturnsClause_IsToldThatAProcedureReturnsNothing()
    {
        CamusDBException wrong = Assert.Catch<CamusDBException>(
            () => SQLParserProcessor.Parse("CREATE PROCEDURE p() RETURNS INT64 LANGUAGE csharp AS $$ return 1; $$"))!;

        StringAssert.Contains("a procedure returns nothing, so it has no RETURNS clause", wrong.Message);
    }

    [TestCase("CREATE PROCEDURE p() LANGUAGE csharp $$ return; $$")]
    [TestCase("CREATE PROCEDURE p() LANGUAGE csharp AS 'return;'")]
    [TestCase("CREATE PROCEDURE p() AS $$ return; $$")]
    [TestCase("CREATE PROCEDURE p LANGUAGE csharp AS $$ return; $$")]
    [TestCase("CREATE PROCEDURE p(x) LANGUAGE csharp AS $$ return; $$")]
    [TestCase("CREATE PROCEDURE p() LANGUAGE csharp AS $$ return;")]
    [TestCase("DROP PROCEDURE")]
    [TestCase("ALTER PROCEDURE p RENAME TO q")]
    [TestCase("SHOW CREATE PROCEDURE")]
    public void AStatementWithAMissingPart_IsASyntaxError(string sql) =>
        Assert.Catch<CamusDBException>(() => SQLParserProcessor.Parse(sql));

    [Test]
    public void AFunctionWithNoReturnsClause_GetsTheFormOfAFunction()
    {
        // CREATE FUNCTION without RETURNS has the tokens of CREATE PROCEDURE.
        CamusDBException wrong = Assert.Catch<CamusDBException>(
            () => SQLParserProcessor.Parse("CREATE FUNCTION f() LANGUAGE csharp AS $$ return 1; $$"))!;

        StringAssert.Contains("Expected: CREATE [OR REPLACE] FUNCTION", wrong.Message);
    }

    [Test]
    public void TheWordsOfTheStatements_StayUsableAsNames()
    {
        foreach (string sql in new[]
        {
            "CREATE TABLE procedure (id INT64 PRIMARY KEY, procedures STRING, call STRING, language STRING, owner STRING)",
            "SELECT procedures, call, language, owner FROM procedure",
            "SELECT procedures.id FROM procedures",
            "CREATE PROCEDURE procedure(language STRING, owner STRING) LANGUAGE csharp AS $$ return; $$",
        })
        {
            Assert.DoesNotThrow(() => SQLParserProcessor.Parse(sql), sql);
        }
    }

    [Test]
    public void TheRenderedStatement_ParsesToTheSameProcedure()
    {
        foreach (string body in new[] { "return;", "var a = \"$$\";", "x$", "$fn$ and $$", "$fn", "" })
        {
            InlineProcedureDefinition procedure = new()
            {
                Name = "select",
                Source = body,
                Parameters =
                [
                    new InlineFunctionParameter { Name = "order", Type = ColumnType.Integer64 },
                    new InlineFunctionParameter { Name = "tags", Type = ColumnType.Array, ElementType = ColumnType.String },
                ],
            };

            NodeAst parsed = SQLParserProcessor.Parse(InlineFunctionSignature.RenderCreate(procedure));

            Assert.AreEqual(NodeType.CreateProcedure, parsed.nodeType);
            Assert.AreEqual("select", parsed.leftAst!.yytext, "a keyword as a name comes back quoted");
            Assert.AreEqual(body, parsed.extendedTwo!.yytext);
            Assert.AreEqual("tags", parsed.rightAst!.rightAst!.leftAst!.yytext);
        }
    }

    [TestCase("CREATE PROCEDURE p() LANGUAGE csharp AS $$ return; $$")]
    [TestCase("CREATE OR REPLACE PROCEDURE p(x INT64) LANGUAGE csharp AS $$ return; $$")]
    [TestCase("DROP PROCEDURE p")]
    [TestCase("DROP PROCEDURE IF EXISTS p")]
    [TestCase("ALTER PROCEDURE p OWNER TO someone")]
    public void TheDdl_IsSchemaDdlForTheNonQueryEndpoint(string sql) =>
        Assert.IsTrue(StatementScope.IsSchemaDdl(SQLParserProcessor.Parse(sql).nodeType));

    [TestCase("SHOW PROCEDURES")]
    [TestCase("SHOW CREATE PROCEDURE p")]
    public void TheShowStatements_ReturnRows(string sql) =>
        Assert.IsTrue(StatementScope.ReturnsRows(SQLParserProcessor.Parse(sql).nodeType));
}
