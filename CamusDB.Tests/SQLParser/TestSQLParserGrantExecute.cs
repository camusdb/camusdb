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
/// The <c>ON EXTENSION | FUNCTION | PROCEDURE</c> objects of <c>GRANT</c> and <c>REVOKE</c>. The three words are
/// not reserved, so a table can have one of these names, and the older forms of the statement keep their tree.
/// </summary>
public sealed class TestSQLParserGrantExecute
{
    [TestCase("GRANT EXECUTE ON FUNCTION f TO u", NodeType.Grant, "function", "f", "u")]
    [TestCase("GRANT EXECUTE ON FUNCTION shop.f TO u", NodeType.Grant, "function", "shop.f", "u")]
    [TestCase("grant execute on Extension `geo` to Public", NodeType.Grant, "extension", "geo", "Public")]
    [TestCase("GRANT EXECUTE ON PROCEDURE p TO PUBLIC", NodeType.Grant, "procedure", "p", "PUBLIC")]
    [TestCase("REVOKE EXECUTE ON FUNCTION f FROM u", NodeType.Revoke, "function", "f", "u")]
    [TestCase("REVOKE EXECUTE ON EXTENSION shop.geo FROM PUBLIC", NodeType.Revoke, "extension", "shop.geo", "PUBLIC")]
    [TestCase("REVOKE EXECUTE ON PROCEDURE p FROM u", NodeType.Revoke, "procedure", "p", "u")]
    public void ARoutine_HasItsKindItsNameAndTheUser(string sql, NodeType type, string kind, string name, string user)
    {
        NodeAst ast = SQLParserProcessor.Parse(sql);

        Assert.AreEqual(type, ast.nodeType);
        Assert.AreEqual(kind, ast.yytext);
        Assert.AreEqual(name, ast.extendedOne!.yytext);
        Assert.AreEqual(user, ast.rightAst!.yytext);
        Assert.IsTrue(StatementScope.JoinsOpenTransaction(ast));
        Assert.IsTrue(StatementScope.IsDatabaseScopedMutation(ast.nodeType));
    }

    [TestCase("GRANT SELECT ON *.* TO u", "global")]
    [TestCase("GRANT SELECT ON shop.* TO u", "database")]
    [TestCase("GRANT SELECT, EXECUTE ON shop.t TO u", "table")]
    [TestCase("REVOKE SELECT ON shop.function FROM u", "table")]
    [TestCase("REVOKE SELECT ON function.extension FROM u", "table")]
    [TestCase("GRANT SELECT ON procedure.* TO u", "database")]
    [TestCase("GRANT SELECT ON FUNCTION TO u", "table")]
    public void TheOtherObjects_KeepTheirForm(string sql, string marker)
    {
        NodeAst ast = SQLParserProcessor.Parse(sql);

        Assert.AreEqual(marker, ast.yytext);
        Assert.IsFalse(StatementScope.JoinsOpenTransaction(ast));
    }

    [TestCase("GRANT EXECUTE ON SCHEMA s TO u")]
    [TestCase("REVOKE EXECUTE ON AGGREGATE a FROM u")]
    [TestCase("GRANT EXECUTE ON FUNCTION f(INT64) TO u")]
    [TestCase("GRANT EXECUTE ON FUNCTION f, g TO u")]
    [TestCase("GRANT EXECUTE ON FUNCTION f FROM u")]
    [TestCase("REVOKE EXECUTE ON FUNCTION f TO u")]
    public void AnythingElse_IsASyntaxError(string sql)
    {
        CamusDBException refused = Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse(sql))!;
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, refused.Code, refused.Message);
    }

    [TestCase("SELECT execute, function, procedure, extension FROM function")]
    [TestCase("SELECT f.execute FROM extension f INNER JOIN procedure p ON p.function = f.function")]
    [TestCase("INSERT INTO procedure (execute) VALUES (1)")]
    public void TheWords_AreNotReserved(string sql) => Assert.DoesNotThrow(() => SQLParserProcessor.Parse(sql));
}
