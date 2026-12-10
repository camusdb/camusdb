/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Linq;

using NUnit.Framework;

using CamusDB.Core.Diagnostics;

namespace CamusDB.Tests.Diagnostics;

/// <summary>
/// The mask that a holder of MONITOR reads the statements of other users through. Each literal form of
/// the lexer becomes one <c>?</c>, the comments go, and the rest of the text stays as written. A text
/// that the parser cannot read (cut short, or malformed) is still masked, and a literal with no end masks
/// to the end of the text.
/// </summary>
[TestFixture]
internal sealed class TestSqlLiteralMasker
{
    [TestCase("SELECT name FROM items WHERE id = 42", "SELECT name FROM items WHERE id = ?")]
    [TestCase("SELECT * FROM t WHERE a = 'x' AND b = \"y\"", "SELECT * FROM t WHERE a = ? AND b = ?")]
    [TestCase("SELECT * FROM t WHERE a = 'it''s' OR a = \"say \"\"hi\"\"\"", "SELECT * FROM t WHERE a = ? OR a = ?")]
    [TestCase("SELECT * FROM t WHERE a = E'line\\'s end' AND b = e\"q\\\"q\"", "SELECT * FROM t WHERE a = ? AND b = ?")]
    [TestCase("SELECT * FROM t WHERE k = X'DEADBEEF' OR k = x''", "SELECT * FROM t WHERE k = ? OR k = ?")]
    [TestCase("SELECT $$a 'quoted' $1 body$$, $fn$ x $$ y $fn$ FROM t", "SELECT ?, ? FROM t")]
    [TestCase("SELECT * FROM t WHERE f > 1.5e-3 AND g < 1_000 AND h = 0xFF AND i = -7", "SELECT * FROM t WHERE f > ? AND g < ? AND h = ? AND i = -?")]
    [TestCase("INSERT INTO t (a, b) VALUES (1, 'one'), (2, 'two')", "INSERT INTO t (a, b) VALUES (?, ?), (?, ?)")]
    [TestCase("SELECT * FROM t WHERE id IN (1, 2, 3) LIMIT 10 OFFSET 5", "SELECT * FROM t WHERE id IN (?, ?, ?) LIMIT ? OFFSET ?")]
    [TestCase("UPDATE t SET at = DATE '2024-01-31', d = INTERVAL '1 day' WHERE x = 3", "UPDATE t SET at = DATE ?, d = INTERVAL ? WHERE x = ?")]
    public void EachLiteralBecomesOneMask(string sql, string expected)
        => Assert.That(SqlLiteralMasker.Apply(sql), Is.EqualTo(expected));

    [TestCase("SELECT col1, t2.c3 FROM tab9 AS t2", "SELECT col1, t2.c3 FROM tab9 AS t2")]
    [TestCase("SELECT `weird name 1` FROM `t2`", "SELECT `weird name 1` FROM `t2`")]
    [TestCase("SELECT * FROM t WHERE a = @p1 AND b = @1", "SELECT * FROM t WHERE a = @p1 AND b = @1")]
    [TestCase("SELECT * FROM t@idx2 WHERE b IS NULL AND c = TRUE OR d = false", "SELECT * FROM t@idx2 WHERE b IS NULL AND c = TRUE OR d = false")]
    [TestCase("SELECT a || b, c::int64 FROM t", "SELECT a || b, c::int64 FROM t")]
    public void NamesPlaceholdersAndKeywordsStay(string sql, string expected)
        => Assert.That(SqlLiteralMasker.Apply(sql), Is.EqualTo(expected));

    [TestCase("SELECT 1 -- user=alice@example.com\nFROM t", "SELECT ? \nFROM t")]
    [TestCase("SELECT /* request 8f3a 'x' */ a FROM t", "SELECT   a FROM t")]
    [TestCase("SELECT a/**/FROM t", "SELECT a FROM t")]
    public void CommentsAreRemoved(string sql, string expected)
        => Assert.That(SqlLiteralMasker.Apply(sql), Is.EqualTo(expected));

    [TestCase("SELECT * FROM t WHERE email = 'alice@exam", "SELECT * FROM t WHERE email = ?")]
    [TestCase("SELECT * FROM t WHERE email = E'alice\\'", "SELECT * FROM t WHERE email = ?")]
    [TestCase("SELECT $$secret body", "SELECT ?")]
    [TestCase("SELECT a FROM t /* note: 'secret", "SELECT a FROM t  ")]
    [TestCase("CREATE USER bob IDENTIFIED BY 'hunter2", "CREATE USER bob IDENTIFIED BY ?")]
    public void AnOpenLiteralOrCommentMasksToTheEnd(string sql, string expected)
        => Assert.That(SqlLiteralMasker.Apply(sql), Is.EqualTo(expected));

    [Test]
    public void AnEmptyTextStaysEmpty()
        => Assert.That(SqlLiteralMasker.Apply(""), Is.EqualTo(""));

    [Test]
    public void NoValueSurvivesInALongBatch()
    {
        string sql = "INSERT INTO users (email, token) VALUES " +
                     string.Join(", ", Enumerable.Range(0, 500).Select(i => $"('user{i}@example.com', 'tok-{i:x8}')"));

        string masked = SqlLiteralMasker.Apply(sql);

        Assert.That(masked, Does.Not.Contain("example.com"));
        Assert.That(masked, Does.Not.Contain("tok-"));
        Assert.That(masked, Does.StartWith("INSERT INTO users (email, token) VALUES (?, ?), (?, ?)"));
    }
}
