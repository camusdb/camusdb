/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.SQLParser;

/// <summary>
/// The SQL-standard <c>TRIM([BOTH | LEADING | TRAILING] [characters] FROM value)</c> form parses to a
/// plain call of <c>trim</c>, <c>ltrim</c> or <c>rtrim</c> with the value first, the same node the call
/// form builds. The three side words are not reserved, so a column with one of those names still parses
/// as a column, inside and outside TRIM.
/// </summary>
public sealed class TestSQLParserTrimForm
{
    /// <summary>Returns the one projected expression of <c>SELECT expression</c>.</summary>
    private static NodeAst Projection(string expression)
    {
        NodeAst ast = SQLParserProcessor.Parse("SELECT " + expression + " FROM t");
        Assert.AreEqual(NodeType.Select, ast.nodeType, expression);
        return ast.leftAst!;
    }

    private static void AssertCall(NodeAst node, string function, string value, string? characters)
    {
        Assert.AreEqual(NodeType.ExprFuncCall, node.nodeType);
        Assert.AreEqual(function, node.leftAst!.yytext);

        if (characters is null)
        {
            Assert.AreEqual(value, node.rightAst!.yytext);
            return;
        }

        Assert.AreEqual(NodeType.ExprArgumentList, node.rightAst!.nodeType);
        Assert.AreEqual(value, node.rightAst.leftAst!.yytext);
        Assert.AreEqual(characters, node.rightAst.rightAst!.yytext);
    }

    [TestCase("TRIM(BOTH 'x' FROM s)", "trim")]
    [TestCase("TRIM(LEADING 'x' FROM s)", "ltrim")]
    [TestCase("TRIM(TRAILING 'x' FROM s)", "rtrim")]
    [TestCase("trim(both 'x' from s)", "trim")]
    [TestCase("Trim ( Leading 'x' From s )", "ltrim")]
    [TestCase("TRIM(TRAILING'x' FROM s)", "rtrim")]
    public void Side_WithCharacters_BuildsTheCall(string expression, string function)
    {
        AssertCall(Projection(expression), function, "s", "'x'");
    }

    [TestCase("TRIM(BOTH FROM s)", "trim")]
    [TestCase("TRIM(LEADING FROM s)", "ltrim")]
    [TestCase("TRIM(TRAILING FROM s)", "rtrim")]
    [TestCase("TRIM(FROM s)", "trim")]
    public void NoCharacters_BuildsTheOneArgumentCall(string expression, string function)
    {
        AssertCall(Projection(expression), function, "s", null);
    }

    [TestCase("TRIM('x' FROM s)", "'x'")]
    [TestCase("TRIM(c FROM s)", "c")]
    [TestCase("TRIM(@p FROM s)", "@p")]
    [TestCase("TRIM(BOTH c FROM s)", "c")]
    [TestCase("TRIM(LEADING @p FROM s)", "@p")]
    public void Characters_AreAnyOperand(string expression, string characters)
    {
        AssertCall(Projection(expression), expression.Contains("LEADING") ? "ltrim" : "trim", "s", characters);
    }

    [TestCase("trim(both)", "both")]
    [TestCase("trim(leading)", "leading")]
    [TestCase("trim(trailing)", "trailing")]
    [TestCase("trim( leading )", "leading")]
    [TestCase("trim(leading_total)", "leading_total")]
    [TestCase("trim(bothx)", "bothx")]
    public void ColumnNamedAfterASide_IsTheArgument(string expression, string column)
    {
        NodeAst node = Projection(expression);

        Assert.AreEqual(NodeType.ExprFuncCall, node.nodeType);
        Assert.AreEqual(NodeType.Identifier, node.rightAst!.nodeType);
        Assert.AreEqual(column, node.rightAst.yytext);
    }

    [TestCase("trim(leading, 'x')")]
    [TestCase("trim(leading || 'x')")]
    [TestCase("trim(leading::string)")]
    [TestCase("trim(leading.name)")]
    public void ColumnNamedAfterASide_InAnExpression_StaysAColumn(string expression)
    {
        NodeAst node = Projection(expression);

        Assert.AreEqual(NodeType.ExprFuncCall, node.nodeType, expression);
        Assert.AreEqual("trim", node.leftAst!.yytext, expression);
    }

    [Test]
    public void SideWords_AreColumnsOutsideTrim()
    {
        NodeAst ast = SQLParserProcessor.Parse("SELECT both, leading, trailing FROM t WHERE leading = 'x'");
        Assert.AreEqual(NodeType.Select, ast.nodeType);
    }

    [TestCase("SELECT BOTH 'x' FROM t", "BOTH")]
    [TestCase("SELECT leading 'x' FROM t", "LEADING")]
    [TestCase("SELECT TRIM /* c */ (TRAILING 'x' FROM s) FROM t", "TRAILING")]
    public void SideWordOutsideTheForm_NamesTheForm(string sql, string side)
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse(sql))!;

        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code, sql);
        StringAssert.Contains($"{side} is valid only right after TRIM(", ex.Message, sql);
    }

    [TestCase("SELECT DATE '2026-01-01' FROM t", NodeType.TypeDate)]
    [TestCase("SELECT JSONB '{}' FROM t", NodeType.TypeJsonb)]
    public void TypedLiterals_StillParse(string sql, NodeType type)
    {
        NodeAst ast = SQLParserProcessor.Parse(sql);
        Assert.AreEqual(NodeType.ExprCast, ast.leftAst!.nodeType, sql);
        Assert.AreEqual(type, ast.leftAst.rightAst!.nodeType, sql);
    }

    [TestCase("EXTRACT(year FROM d)", "'year'")]
    [TestCase("EXTRACT('dow' FROM d)", "'dow'")]
    public void Extract_StillParses(string expression, string field)
    {
        NodeAst node = Projection(expression);

        Assert.AreEqual(NodeType.ExprFuncCall, node.nodeType);
        Assert.AreEqual(field, node.rightAst!.leftAst!.yytext);
    }

    [TestCase("SELECT EXTRACT(t.year FROM d) FROM t")]
    [TestCase("SELECT EXTRACT(@p FROM d) FROM t")]
    [TestCase("SELECT EXTRACT(FROM d) FROM t")]
    [TestCase("SELECT EXTRACT(1 + 1 FROM d) FROM t")]
    public void Extract_WithoutAFieldName_IsASyntaxError(string sql)
    {
        CamusDBException ex = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse(sql))!;

        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code, sql);
        StringAssert.Contains("EXTRACT expects a field name", ex.Message, sql);
    }
}
