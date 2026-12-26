/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.SQLParser;

/// <summary>
/// The clock words of the SQL standard (<c>CURRENT_DATE</c>, <c>CURRENT_TIMESTAMP</c>,
/// <c>LOCALTIMESTAMP</c>, <c>CURRENT_TIME</c>, <c>LOCALTIME</c>) are reserved. Alone or with empty
/// parentheses each one is a function call. After a dot, in backquotes or after <c>AS</c> it is a name.
/// </summary>
public sealed class TestSQLParserClockWords
{
    private static NodeAst Projection(string expression) =>
        SQLParserProcessor.Parse("SELECT " + expression).leftAst!;

    private static CamusDBException Fails(string sql) =>
        Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse(sql))!;

    [TestCase("current_date")]
    [TestCase("CURRENT_DATE")]
    [TestCase("Current_Timestamp")]
    [TestCase("localtimestamp")]
    [TestCase("current_date()")]
    [TestCase("CURRENT_TIMESTAMP()")]
    [TestCase("LOCALTIMESTAMP( )")]
    public void AClockWordIsACallWithoutArguments(string expression)
    {
        NodeAst node = Projection(expression);

        Assert.AreEqual(NodeType.ExprFuncCall, node.nodeType);
        Assert.AreEqual(expression.Split('(')[0], node.leftAst!.yytext, "the name keeps the case of the statement");
        Assert.IsNull(node.rightAst);
    }

    [TestCase("current_date_x")]
    [TestCase("xcurrent_date")]
    [TestCase("localtime2")]
    [TestCase("localtimestamps")]
    [TestCase("current")]
    [TestCase("`current_date`")]
    [TestCase("`localtime`")]
    public void ALongerOrQuotedNameIsAColumn(string expression)
    {
        NodeAst node = Projection(expression);

        Assert.AreEqual(NodeType.Identifier, node.nodeType);
        Assert.AreEqual(expression.Trim('`'), node.yytext);
    }

    [TestCase("current_date")]
    [TestCase("current_timestamp")]
    [TestCase("localtimestamp")]
    [TestCase("current_time")]
    [TestCase("localtime")]
    public void AClockWordAfterADotOrAsIsAName(string word)
    {
        NodeAst qualified = Projection("t." + word);
        Assert.AreEqual(NodeType.Identifier, qualified.nodeType);
        Assert.AreEqual("t." + word, qualified.yytext);

        NodeAst alias = Projection("1 AS " + word);
        Assert.AreEqual(NodeType.ExprAlias, alias.nodeType);
        Assert.AreEqual(word, alias.rightAst!.yytext);
    }

    [TestCase("SELECT current_time")]
    [TestCase("SELECT CURRENT_TIME()")]
    [TestCase("SELECT current_time(3)")]
    [TestCase("SELECT localtime")]
    [TestCase("SELECT localtime()")]
    [TestCase("SELECT id FROM t WHERE localtime > '10:00'")]
    [TestCase("CREATE TABLE t (id INT64 PRIMARY KEY, a STRING DEFAULT CURRENT_TIME)")]
    public void ATimeOfDayWordNamesTheMissingType(string sql)
    {
        CamusDBException ex = Fails(sql);

        Assert.AreEqual(CamusDBErrorCodes.FeatureNotSupported, ex.Code);
        StringAssert.Contains("returns a value of the TIME type, which is not supported", ex.Message);
        StringAssert.Contains("`", ex.Message, "the message shows how to read a column with that name");
    }

    [TestCase("SELECT CURRENT_TIMESTAMP(3)", "CURRENT_TIMESTAMP")]
    [TestCase("SELECT localtimestamp(0)", "LOCALTIMESTAMP")]
    [TestCase("CREATE TABLE t (id INT64 PRIMARY KEY, a DATETIME DEFAULT CURRENT_TIMESTAMP(6))", "CURRENT_TIMESTAMP")]
    public void APrecisionIsRefusedByName(string sql, string word)
    {
        CamusDBException ex = Fails(sql);

        Assert.AreEqual(CamusDBErrorCodes.FeatureNotSupported, ex.Code);
        StringAssert.StartsWith(word + " does not accept a precision", ex.Message);
    }

    /// <summary>A default without parentheses ends at its call, so the constraint after it is still read.</summary>
    [TestCase("DEFAULT now()")]
    [TestCase("DEFAULT CURRENT_TIMESTAMP")]
    [TestCase("DEFAULT CURRENT_TIMESTAMP()")]
    [TestCase("DEFAULT LOCALTIMESTAMP")]
    [TestCase("DEFAULT CURRENT_DATE")]
    [TestCase("DEFAULT nextval('s')")]
    [TestCase("DEFAULT geo.origin()")]
    public void ADefaultCallParsesAsTheFormWithParentheses(string form)
    {
        string inParentheses = "DEFAULT (" + form["DEFAULT ".Length..] + ")";

        foreach (string tail in new[] { "", " NOT NULL", " UNIQUE", " COMMENT 'c'", " CHECK (id > 0)", " STORAGE plain", " REFERENCES p ON DELETE SET DEFAULT" })
        {
            string before = "CREATE TABLE t (id INT64 PRIMARY KEY, a DATETIME NULL ";

            Assert.AreEqual(
                Shape(SQLParserProcessor.Parse(before + inParentheses + tail + ", b INT64)")),
                Shape(SQLParserProcessor.Parse(before + form + tail + ", b INT64)")),
                form + tail);
        }
    }

    [TestCase("DEFAULT 1")]
    [TestCase("DEFAULT 'a'")]
    [TestCase("DEFAULT other")]
    [TestCase("DEFAULT now() + INTERVAL '1 day'")]
    [TestCase("DEFAULT current_date - 1")]
    public void ADefaultThatIsNotOneCallStillNeedsParentheses(string form)
    {
        CamusDBException ex = Fails("CREATE TABLE t (id INT64 PRIMARY KEY, a DATETIME " + form + ")");

        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code);
    }

    /// <summary>
    /// A stored expression is text that parses again, so a column named after a clock word or another
    /// keyword must keep its quotes, a call must keep its parentheses, and a name that needs no quotes
    /// must get none.
    /// </summary>
    [TestCase("`current_date` > 1", "`current_date` > 1")]
    [TestCase("`LocalTime` IS NULL", "`LocalTime` IS NULL")]
    [TestCase("t.current_date > 1", "t.`current_date` > 1")]
    [TestCase("`localtime`.a > 1", "`localtime`.a > 1")]
    [TestCase("current_date > d", "current_date() > d")]
    [TestCase("`order` = `t`.`Group`", "`order` = t.`Group`")]
    [TestCase("`true` = true", "`true` = true")]
    [TestCase("`null` IS NULL", "`null` IS NULL")]
    [TestCase("key > `KEY`", "`key` > `KEY`")]
    [TestCase("`price` > `interval`", "price > interval")]
    [TestCase("geo.`order`(`select`) > 1", "geo.`order`(`select`) > 1")]
    [TestCase("lower(`lower`) = 'a'", "lower(lower) = 'a'")]
    [TestCase("EXTRACT('from' FROM `from`) = 1", "EXTRACT('from' FROM `from`) = 1")]
    public void ARenderedExpressionParsesBackToTheSameTree(string condition, string rendered)
    {
        NodeAst parsed = SQLParserProcessor.ParseCondition(condition);
        string text = new SqlAstRenderer().Render(parsed);

        Assert.AreEqual(rendered, text);
        Assert.AreEqual(Shape(parsed), Shape(SQLParserProcessor.ParseCondition(text)));
    }

    private static string Shape(NodeAst? node) => node is null
        ? "-"
        : $"({node.nodeType}:{node.yytext} {Shape(node.leftAst)} {Shape(node.rightAst)} {Shape(node.extendedOne)} " +
          $"{Shape(node.extendedTwo)} {Shape(node.extendedThree)} {Shape(node.extendedFour)} {Shape(node.extendedFive)})";
}
