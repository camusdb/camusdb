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
/// Statements that CamusDB does not support. Several statements open with plain identifiers (FLUSH,
/// CANCEL, KILL, CALL, UPSERT, and EXTENSION, FUNCTION or TRIGGER after CREATE, ALTER or DROP), so
/// their productions accept any word there. These tests check that an unknown word gets a syntax error
/// that names it, and not the form of the statement whose production matched. They also check that a
/// statement with the right leading word keeps its form.
/// </summary>
[TestFixture]
public sealed class TestSQLParserUnsupportedStatements
{
    private static CamusDBException ParseFails(string sql) =>
        Assert.Throws<CamusDBException>(() => SQLParserProcessor.Parse(sql))!;

    [TestCase("CREATE SCHEMA s1", "CREATE SCHEMA")]
    [TestCase("CREATE ROLE r1", "CREATE ROLE")]
    [TestCase("CREATE TABLESPACE t1", "CREATE TABLESPACE")]
    [TestCase("CREATE FOO x", "CREATE FOO")]
    [TestCase("create schema s1", "CREATE SCHEMA")]
    [TestCase("CREATE SCHEMA IF NOT EXISTS s1", "CREATE SCHEMA")]
    [TestCase("CREATE SCHEMA s1 AUTHORIZATION 'u'", "CREATE SCHEMA")]
    public void CreateOfAnUnknownObjectIsNotToldAboutExtensions(string sql, string words)
    {
        CamusDBException ex = ParseFails(sql);

        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code);
        Assert.AreEqual(words + " is not a supported statement", ex.Message);
    }

    [TestCase("SAVEPOINT sp1", "SAVEPOINT")]
    [TestCase("LISTEN ch", "LISTEN")]
    [TestCase("NOTIFY ch", "NOTIFY")]
    [TestCase("DEALLOCATE p1", "DEALLOCATE")]
    [TestCase("VACUUM ck1", "VACUUM")]
    [TestCase("FOO bar", "FOO")]
    [TestCase("SAVEPOINT sp1;", "SAVEPOINT")]
    [TestCase("VACUUM PRIVILEGES", "VACUUM")]
    public void TwoPlainWordsAreNotToldAboutFlush(string sql, string word)
    {
        CamusDBException ex = ParseFails(sql);

        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code);
        Assert.AreEqual(word + " is not a supported statement", ex.Message);
    }

    [TestCase("VACUUM", "VACUUM")]
    [TestCase("VACUUM;", "VACUUM")]
    [TestCase("checkpoint", "CHECKPOINT")]
    public void OnePlainWordIsRefusedByName(string sql, string word)
    {
        CamusDBException ex = ParseFails(sql);

        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code);
        Assert.AreEqual(word + " is not a supported statement", ex.Message);
    }

    [TestCase("ts DATETIME DEFAULT (now()) ON UPDATE CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP")]
    [TestCase("ts DATETIME ON UPDATE current_timestamp", "CURRENT_TIMESTAMP")]
    [TestCase("ts DATETIME ON UPDATE CURRENT_TIMESTAMP(3)", "CURRENT_TIMESTAMP")]
    [TestCase("ts DATETIME ON UPDATE NOW()", "NOW")]
    [TestCase("ts DATETIME ON UPDATE LOCALTIMESTAMP", "LOCALTIMESTAMP")]
    [TestCase("ts DATETIME NOT NULL ON UPDATE CURRENT_TIMESTAMP COMMENT 'x'", "CURRENT_TIMESTAMP")]
    [TestCase("ts DATETIME REFERENCES p ON UPDATE CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP")]
    public void OnUpdateCurrentTimestampIsNotToldAboutForeignKeyActions(string column, string word)
    {
        CamusDBException ex = ParseFails($"CREATE TABLE ou (id INT64 PRIMARY KEY, {column})");

        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code);
        StringAssert.StartsWith($"ON UPDATE {word} is not supported: a column has no ON UPDATE clause", ex.Message);
        StringAssert.Contains("BEFORE UPDATE trigger", ex.Message);
        StringAssert.DoesNotContain("Expected NO ACTION", ex.Message);
    }

    [Test]
    public void OnDeleteCurrentTimestampKeepsTheForeignKeyActionText()
    {
        CamusDBException ex = ParseFails("CREATE TABLE ou (id INT64 PRIMARY KEY, a INT64 REFERENCES p ON DELETE CURRENT_TIMESTAMP)");

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code);
        StringAssert.StartsWith("Expected NO ACTION, RESTRICT, CASCADE, SET NULL or SET DEFAULT", ex.Message);
    }

    [TestCase("CREATE TABLE ou (id INT64 PRIMARY KEY, a INT64 REFERENCES p ON UPDATE CASCAD)")]
    [TestCase("CREATE TABLE ou (id INT64 PRIMARY KEY, a INT64, FOREIGN KEY (a) REFERENCES p ON UPDATE CASCAD)")]
    public void AMisspelledOnUpdateActionKeepsTheForeignKeyActionText(string sql)
    {
        CamusDBException ex = ParseFails(sql);

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code);
        Assert.AreEqual("Expected NO ACTION, RESTRICT, CASCADE, SET NULL or SET DEFAULT, got 'CASCAD'", ex.Message);
    }

    [TestCase("DROP SCHEMA s1", "DROP SCHEMA")]
    [TestCase("DROP SCHEMA IF EXISTS s1", "DROP SCHEMA")]
    [TestCase("DROP ROLE r1", "DROP ROLE")]
    [TestCase("DROP POLICY p ON t", "DROP POLICY")]
    [TestCase("ALTER SCHEMA s OWNER TO u", "ALTER SCHEMA")]
    [TestCase("ALTER TRIGGER t1 UPDATE", "ALTER TRIGGER")]
    [TestCase("CREATE AGGREGATE a() RETURNS int64 LANGUAGE csharp AS $$ return 1; $$", "CREATE AGGREGATE")]
    [TestCase("CREATE OR REPLACE AGGREGATE a() RETURNS int64 LANGUAGE csharp AS $$ return 1; $$", "CREATE AGGREGATE")]
    [TestCase("CREATE AGGREGATE a() LANGUAGE csharp AS $$ return; $$", "CREATE AGGREGATE")]
    [TestCase("CREATE OR REPLACE AGGREGATE a() LANGUAGE csharp AS $$ return; $$", "CREATE AGGREGATE")]
    [TestCase("DROP AGGREGATE a", "DROP AGGREGATE")]
    [TestCase("ALTER AGGREGATE a OWNER TO u", "ALTER AGGREGATE")]
    [TestCase("CREATE POLICY p ON t BEFORE INSERT EXTERNAL NAME 'x'", "CREATE POLICY")]
    [TestCase("EXECUTE p1(1)", "EXECUTE")]
    [TestCase("NOTIFY ch 'payload'", "NOTIFY")]
    [TestCase("STOP TRANSACTION 'x'", "STOP")]
    [TestCase("REPLACE INTO t (a) VALUES (1)", "REPLACE")]
    [TestCase("DEALLOCATE ALL", "DEALLOCATE")]
    [TestCase("DROP TYPE mood", "DROP TYPE")]
    public void OtherStatementsThatShareAPlainWordShapeAreRefusedByName(string sql, string words)
    {
        CamusDBException ex = ParseFails(sql);

        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code);
        Assert.AreEqual(words + " is not a supported statement", ex.Message);
    }

    [TestCase("FLUSH GARBAGE", "Expected: FLUSH PRIVILEGES or FLUSH SESSIONS")]
    [TestCase("FLUSH", "Expected: FLUSH PRIVILEGES or FLUSH SESSIONS")]
    [TestCase("flush;", "Expected: FLUSH PRIVILEGES or FLUSH SESSIONS")]
    [TestCase("CANCEL GARBAGE 'x'", "Expected: CANCEL QUERY '<query_id>'")]
    [TestCase("CANCEL QUERY", "Expected: CANCEL QUERY '<query_id>'")]
    [TestCase("CANCEL", "Expected: CANCEL QUERY '<query_id>'")]
    [TestCase("KILL t1", "Expected: KILL TRANSACTION '<transaction_id>'")]
    [TestCase("KILL", "Expected: KILL TRANSACTION '<transaction_id>'")]
    [TestCase("CALL p", "Expected: CALL <procedure>(<arguments>)")]
    [TestCase("CALL", "Expected: CALL <procedure>(<arguments>)")]
    [TestCase("CALL TRANSACTION 'x'", "Expected: CALL <procedure>(<arguments>)")]
    [TestCase("UPSERT t", "Expected: UPSERT INTO <table> ...")]
    [TestCase("UPSERT", "Expected: UPSERT INTO <table> ...")]
    [TestCase("FLUSH INTO t (a) VALUES (1)", "Expected: FLUSH PRIVILEGES or FLUSH SESSIONS")]
    [TestCase("CREATE EXTENSION e VERSIONS '1.0'", "Expected: CREATE EXTENSION")]
    [TestCase("CREATE TRIGGER t1", "Expected: CREATE TRIGGER")]
    [TestCase("CREATE TRIGGER t1 ON t DURING INSERT EXTERNAL NAME 'x'", "Expected: CREATE TRIGGER")]
    [TestCase("CREATE FUNCTION f", "Expected: CREATE [OR REPLACE] FUNCTION")]
    [TestCase("CREATE OR RECREATE FUNCTION f() RETURNS int64 LANGUAGE csharp AS $$ return 1; $$", "Expected: CREATE [OR REPLACE] FUNCTION")]
    [TestCase("CREATE PROCEDURE p", "Expected: CREATE [OR REPLACE] PROCEDURE")]
    [TestCase("CREATE PROCEDURE p() RETURNS int64 LANGUAGE csharp AS $$ return 1; $$", "Expected: CREATE [OR REPLACE] PROCEDURE")]
    [TestCase("CREATE OR RECREATE PROCEDURE p() LANGUAGE csharp AS $$ return; $$", "Expected: CREATE [OR REPLACE] PROCEDURE")]
    [TestCase("ALTER PROCEDURE p UPDATE", "Expected: ALTER PROCEDURE <name> OWNER TO <user>")]
    [TestCase("ALTER PROCEDURE p OWNERS TO u", "Expected: ALTER PROCEDURE <name> OWNER TO <user>")]
    [TestCase("CREATE FUNCTION f() LANGUAGE csharp AS $$ return 1; $$", "Expected: CREATE [OR REPLACE] FUNCTION")]
    [TestCase("ALTER FUNCTION f UPDATE", "Expected: ALTER FUNCTION <name> OWNER TO <user>")]
    [TestCase("ALTER FUNCTION f OWNERS TO u", "Expected: ALTER FUNCTION <name> OWNER TO <user>")]
    [TestCase("DROP TRIGGER t1", "Expected: DROP TRIGGER <name> ON <table>")]
    [TestCase("DROP EXTENSION e ON t", "Expected: CREATE EXTENSION")]
    public void AStatementWithTheRightLeadingWordKeepsItsForm(string sql, string guidance)
    {
        CamusDBException ex = ParseFails(sql);

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code);
        StringAssert.StartsWith(guidance, ex.Message);
    }

    [TestCase("FLUSH PRIVILEGES", NodeType.FlushPrivileges)]
    [TestCase("FLUSH SESSIONS", NodeType.FlushSessions)]
    [TestCase("CANCEL QUERY 'x'", NodeType.CancelQuery)]
    [TestCase("KILL TRANSACTION 'x'", NodeType.KillTransaction)]
    [TestCase("CALL p()", NodeType.Call)]
    [TestCase("CREATE EXTENSION e", NodeType.CreateExtension)]
    [TestCase("ALTER EXTENSION e UPDATE", NodeType.AlterExtensionUpdate)]
    [TestCase("DROP EXTENSION IF EXISTS e", NodeType.DropExtension)]
    [TestCase("DROP FUNCTION f", NodeType.DropFunction)]
    [TestCase("DROP TRIGGER t1 ON t", NodeType.DropTrigger)]
    [TestCase("ALTER FUNCTION f OWNER TO u", NodeType.AlterFunctionOwnerTo)]
    public void SupportedStatementsStillParse(string sql, NodeType expected)
    {
        Assert.AreEqual(expected, SQLParserProcessor.Parse(sql).nodeType);
    }

    [TestCase("ON UPDATE CASCADE")]
    [TestCase("ON UPDATE RESTRICT")]
    [TestCase("ON UPDATE NO ACTION")]
    [TestCase("ON UPDATE SET NULL")]
    [TestCase("ON DELETE SET DEFAULT")]
    [TestCase("ON DELETE CASCADE ON UPDATE RESTRICT")]
    public void ForeignKeyActionsStillParse(string clauses)
    {
        Assert.DoesNotThrow(() => SQLParserProcessor.Parse($"CREATE TABLE c (id INT64 PRIMARY KEY, a INT64 REFERENCES p {clauses})"));
        Assert.DoesNotThrow(() => SQLParserProcessor.Parse($"CREATE TABLE c (id INT64 PRIMARY KEY, a INT64, FOREIGN KEY (a) REFERENCES p {clauses})"));
    }
}
