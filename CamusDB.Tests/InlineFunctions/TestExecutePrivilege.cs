/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using System.Collections.Generic;

namespace CamusDB.Tests.InlineFunctions;

/// <summary>
/// Who may call a function or a procedure. Every user may call a function until a <c>REVOKE ... FROM PUBLIC</c>,
/// and nobody but the owner and superusers may call a procedure until a <c>GRANT</c>. The check covers each
/// statement that writes a call. A call that a default, a CHECK constraint or a trigger stored needs no
/// privilege from the writer of the table, and a view body needs it from the owner of the view.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestExecutePrivilege : ExecutePrivilegeTestBase
{
    [Test]
    public async Task AFunction_IsOpenToEveryUser_UntilPublicLosesExecute()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();

        Assert.AreEqual(11, await Long(ex, db, "SELECT plus_one(10)", app), "a function needs no grant by default");

        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);

        string message = Refused(() => Query(ex, db, "SELECT plus_one(10)", app));
        Assert.AreEqual($"Missing EXECUTE privilege on function '{db}.plus_one' for user 'app'", message);
        Assert.AreEqual(11, await Long(ex, db, "SELECT plus_one(10)", author), "the owner keeps it");
        Assert.AreEqual(11, await Long(ex, db, "SELECT plus_one(10)", root));

        // A grant to one user, and back.
        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author);
        app = await Login(ex, "app");
        Assert.AreEqual(11, await Long(ex, db, "SELECT PLUS_ONE(10)", app), "names compare without case");

        Assert.IsNull(await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM app", author));
        Refused(() => Query(ex, db, "SELECT plus_one(10)", AppAgain().Result));

        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO PUBLIC", author);
        Assert.AreEqual(11, await Long(ex, db, "SELECT plus_one(10)", await AppAgain()));

        Task<Principal> AppAgain() => Login(ex, "app");
    }

    [Test]
    public async Task EveryStatementThatWritesACall_IsChecked()
    {
        (CommandExecutor ex, string db, _, Principal author, Principal app) = await Start();
        await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO PUBLIC", author);

        string[] queries =
        [
            "SELECT plus_one(n) FROM items",
            "SELECT id FROM items WHERE plus_one(n) = 11",
            "SELECT id FROM items ORDER BY plus_one(n)",
            "SELECT COUNT(*) FROM items GROUP BY plus_one(n)",
            "SELECT COUNT(*) FROM items HAVING plus_one(1) = 2",
            "SELECT SUM(plus_one(n)) FROM items",
            "SELECT upper(CASE WHEN plus_one(n) = 11 THEN 'a' ELSE 'b' END) FROM items",
            "SELECT id FROM items WHERE n IN (SELECT plus_one(n) FROM items)",
            "SELECT id FROM items a WHERE EXISTS (SELECT 1 FROM items b WHERE b.n = plus_one(a.n))",
            "SELECT x FROM (SELECT plus_one(n) AS x FROM items) d",
            "SELECT y FROM (SELECT plus_one(n) AS x FROM items) d (y)",
            "SELECT d.x FROM items i, LATERAL (SELECT plus_one(i.n) AS x) d",
            "SELECT v.x FROM (VALUES (plus_one(1)), (2)) v (x)",
            "WITH c AS (SELECT plus_one(n) AS x FROM items) SELECT x FROM c",
            "SELECT n FROM items UNION SELECT plus_one(n) FROM items",
            "SELECT a.id FROM items a INNER JOIN items b ON a.n = plus_one(b.n)",
            "SELECT ROW_NUMBER() OVER (ORDER BY plus_one(n)) FROM items",
            "SELECT * FROM generate_series(1, plus_one(1))",
            "SELECT id FROM items WHERE plus_one(n) = 11 FOR UPDATE",
            "EXPLAIN SELECT plus_one(n) FROM items",
            "EXPLAIN (ANALYZE) SELECT plus_one(n) FROM items",
        ];

        string[] writes =
        [
            "INSERT INTO items (id, n) VALUES (3, plus_one(1))",
            "INSERT INTO items (id, n) VALUES (3, (SELECT MAX(plus_one(n)) FROM items))",
            "INSERT INTO items (id, n) SELECT id + 10, plus_one(n) FROM items",
            "INSERT INTO items (id, n) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET n = plus_one(1)",
            "UPDATE items SET n = plus_one(n) WHERE id > 0",
            "UPDATE items SET n = 1 WHERE plus_one(n) = 11",
            "DELETE FROM items WHERE plus_one(n) = 11",
            "CALL note(CAST(plus_one(1) AS STRING))",
            "CREATE TABLE copy AS SELECT id, plus_one(n) AS x FROM items",
        ];

        string[] returning =
        [
            "INSERT INTO items (id, n) VALUES (3, 1) RETURNING plus_one(n)",
            "UPDATE items SET n = 1 WHERE id = 1 RETURNING plus_one(n)",
            "DELETE FROM items WHERE id = 1 RETURNING plus_one(n)",
        ];

        string[] definitions =
        [
            "CREATE TABLE t (id INT64 PRIMARY KEY, n INT64 DEFAULT (plus_one(1)))",
            "CREATE TABLE t (id INT64 PRIMARY KEY, n INT64, CONSTRAINT c CHECK (plus_one(n) > 1))",
            "ALTER TABLE items ADD COLUMN m INT64 DEFAULT (plus_one(1))",
            "ALTER TABLE items ADD CONSTRAINT c CHECK (plus_one(n) > 1)",
            "CREATE VIEW v AS SELECT id, plus_one(n) AS x FROM items",
            "CREATE MATERIALIZED VIEW v AS SELECT id, plus_one(n) AS x FROM items",
        ];

        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);

        foreach (string sql in queries.Concat(returning))
            Refused(() => Query(ex, db, sql, app), sql);

        foreach (string sql in writes)
            Refused(() => Dml(ex, db, sql, app), sql);

        foreach (string sql in definitions)
            Refused(() => Ddl(ex, db, sql, app), sql);

        Assert.AreEqual(30, await Long(ex, db, "SELECT SUM(n) FROM items", app), "no refused statement changed a row");

        // Each of them is a valid statement: it runs for the user once the privilege is there.
        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author);
        app = await Login(ex, "app");

        foreach (string sql in queries)
            Assert.DoesNotThrowAsync(() => Query(ex, db, sql, app), sql);

        foreach (string sql in writes.Take(5).Append(writes[7]).Append(writes[8]))
            Assert.DoesNotThrowAsync(() => Dml(ex, db, sql.Replace("(3, (SELECT", "(4, (SELECT"), app), sql);
    }

    [Test]
    public async Task AProcedure_NeedsAGrant_AndItsSqlRunsAsTheOwner()
    {
        Site site = await Start();
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = site;

        string message = Refused(() => Dml(ex, db, "CALL note('no')", app));
        Assert.AreEqual($"Missing EXECUTE privilege on procedure '{db}.note' for user 'app'", message);

        // The caller needs no right on the table: the body runs with the rights of the owner.
        await Server(ex, "CREATE USER guest IDENTIFIED BY 'pw'", root);
        await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO guest", author);
        Principal guest = await Login(ex, "guest");
        await Dml(ex, db, "CALL note('guest')", guest);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, Fails(() => Query(ex, db, "SELECT line FROM log", guest)).Code);

        await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE note TO PUBLIC", author);
        await Dml(ex, db, "CALL note('public')", app);

        await Ddl(ex, db, "REVOKE EXECUTE ON PROCEDURE note FROM PUBLIC", author);
        Refused(() => Dml(ex, db, "CALL note('no')", app));
        await Dml(ex, db, "CALL note('guest 2')", guest);

        CollectionAssert.AreEqual(new[] { "guest", "guest 2", "public" }, await Lines(site));
    }

    [Test]
    public async Task AnExtension_HasItsFunctionsOpenAndItsProceduresClosed_UntilAGrantOrARevoke()
    {
        (CommandExecutor ex, string db, Principal root, _, Principal app) = await Start();
        await Ddl(ex, db, "CREATE EXTENSION rich", root);

        Assert.AreEqual(3, await Long(ex, db, "SELECT fx_add(1, 2)", app));
        Assert.AreEqual(3, await Long(ex, db, "SELECT good.fx_add(1, 2)", app));
        string message = Refused(() => Dml(ex, db, "CALL fx_noop()", app));
        Assert.AreEqual($"Missing EXECUTE privilege on extension '{db}.good' for user 'app': it defines procedure 'fx_noop'", message);

        await Ddl(ex, db, "REVOKE EXECUTE ON EXTENSION good FROM PUBLIC", root);
        await Ddl(ex, db, "REVOKE EXECUTE ON EXTENSION rich FROM PUBLIC", root);

        foreach (string sql in new[]
                 {
                     "SELECT fx_add(1, 2)", "SELECT good.fx_add(1, 2)", "SELECT GOOD.FX_ADD(1, 2)", "SELECT fx_tag_alias('a')",
                     "SELECT rx_geomean(n) FROM items", "SELECT word FROM rx_split('a b')", "SELECT i.id FROM items i, LATERAL rx_split(i.name) w",
                 })
            Refused(() => Query(ex, db, sql, app), sql);

        Assert.AreEqual(3, await Long(ex, db, "SELECT fx_add(1, 2)", root));

        // One grant opens each member, procedures included.
        await Ddl(ex, db, "GRANT EXECUTE ON EXTENSION good TO app", root);
        Principal granted = await Login(ex, "app");
        Assert.AreEqual(3, await Long(ex, db, "SELECT good.fx_add(1, 2)", granted));
        await Dml(ex, db, "CALL fx_noop()", granted);
        Refused(() => Query(ex, db, "SELECT word FROM rx_split('a b')", granted), "the grant is on the other extension");

        await Ddl(ex, db, "GRANT EXECUTE ON EXTENSION good TO PUBLIC", root);
        await Dml(ex, db, "CALL fx_noop()", app);
    }

    [Test]
    public async Task AProcedureOfAnExtension_RunsWithTheRightsOfTheCaller()
    {
        (CommandExecutor ex, string db, Principal root, _, _) = await Start();
        await Ddl(ex, db, "CREATE TABLE accounts (id OID PRIMARY KEY DEFAULT (gen_id()), name STRING, balance INT64)", root);
        await Dml(ex, db, "INSERT INTO accounts (name, balance) VALUES ('alice', 100), ('bob', 0)", root);
        await Server(ex, "CREATE USER guest IDENTIFIED BY 'pw'", root);
        await Ddl(ex, db, "GRANT EXECUTE ON EXTENSION good TO guest", root);

        CamusDBException refused = Fails(async () => await Dml(ex, db, "CALL fx_transfer('alice', 'bob', 30)", await Login(ex, "guest")));
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, refused.Code);
        StringAssert.Contains("accounts", refused.Message, "EXECUTE gives no right on a table");

        await Server(ex, $"GRANT SELECT, UPDATE ON {db}.accounts TO guest", root);
        await Dml(ex, db, "CALL fx_transfer('alice', 'bob', 30)", await Login(ex, "guest"));
        Assert.AreEqual(30, await Long(ex, db, "SELECT balance FROM accounts WHERE name = 'bob'", root));
    }

    [Test]
    public async Task ADefault_RunsForAWriterWithoutThePrivilege()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();
        await Ddl(ex, db, "CREATE TABLE d (id INT64 PRIMARY KEY, a INT64 DEFAULT (plus_one(1)), b INT64 DEFAULT (fx_add(1, 2)))", author);
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", root);
        await Ddl(ex, db, "REVOKE EXECUTE ON EXTENSION good FROM PUBLIC", root);

        await Dml(ex, db, "INSERT INTO d (id) VALUES (1)", app);
        await Dml(ex, db, "INSERT INTO d (id, a) VALUES (2, DEFAULT)", app);

        Assert.AreEqual(10, await Long(ex, db, "SELECT SUM(a + b) FROM d", app));
        Refused(() => Dml(ex, db, "INSERT INTO d (id, a) VALUES (3, plus_one(1))", app), "the same call, written by the caller");
    }

    [Test]
    public async Task ACheckConstraint_RunsForAWriterWithoutThePrivilege()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();
        await Ddl(ex, db, "CREATE TABLE c (id INT64 PRIMARY KEY, n INT64, CONSTRAINT c1 CHECK (plus_one(n) > 10), CONSTRAINT c2 CHECK (fx_add(n, 1) < 100))", author);
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", root);
        await Ddl(ex, db, "REVOKE EXECUTE ON EXTENSION good FROM PUBLIC", root);

        await Dml(ex, db, "INSERT INTO c (id, n) VALUES (1, 10)", app);
        await Dml(ex, db, "UPDATE c SET n = 20 WHERE id = 1", app);

        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, Fails(() => Dml(ex, db, "INSERT INTO c (id, n) VALUES (2, 1)", app)).Code);
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, Fails(() => Dml(ex, db, "UPDATE c SET n = 200 WHERE id = 1", app)).Code);
    }

    [Test]
    public async Task ATrigger_FiresForAWriterWithoutThePrivilege_AndItsAuthorNeedsIt()
    {
        const string dllTrigger = "CREATE TRIGGER up ON items BEFORE INSERT EXTERNAL NAME 'CamusDB.Fixtures.Good.UppercaseTrigger'";
        const string inlineTrigger = "CREATE TRIGGER bump ON items BEFORE INSERT LANGUAGE csharp AS $$ NEW.n = plus_one(NEW.n); $$";

        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", root);
        await Ddl(ex, db, "REVOKE EXECUTE ON EXTENSION good FROM PUBLIC", root);

        // The user who puts the code on the table needs the privilege.
        StringAssert.Contains("trigger type 'CamusDB.Fixtures.Good.UppercaseTrigger'", Refused(() => Ddl(ex, db, dllTrigger, app)));
        StringAssert.Contains("plus_one", Refused(() => Ddl(ex, db, inlineTrigger, app)));

        await Ddl(ex, db, dllTrigger, root);
        await Ddl(ex, db, inlineTrigger, author);

        // The user who writes the row does not.
        await Dml(ex, db, "INSERT INTO items (id, n, name) VALUES (3, 30, 'c')", app);
        Assert.AreEqual(1, await Long(ex, db, "SELECT COUNT(*) FROM items WHERE id = 3 AND n = 31 AND name = 'C'", app));
    }

    /// <summary>
    /// A procedure with no owner calls only functions that <c>PUBLIC</c> may execute. Nobody's <c>EXECUTE</c> stands
    /// behind its direct calls, so the <c>CALL</c> stops before the body runs, also for a superuser.
    /// </summary>
    [Test]
    public async Task AProcedureWithNoOwner_DoesNotCallAClosedFunction()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();

        // The body throws when the function ran.
        CommandExecutor off = CreateCommandExecutor(Options with { AuthenticationEnabled = false });
        await Ddl(off, db, "CREATE PROCEDURE probe(n INT64) LANGUAGE csharp AS $$ if (plus_one(n) > 0) throw new ArgumentException(\"called\"); $$", null);
        await Ddl(ex, db, "GRANT EXECUTE ON PROCEDURE probe TO app", root);
        app = await Login(ex, "app");

        StringAssert.Contains("called", Fails(() => Dml(ex, db, "CALL probe(1)", app)).Message, "PUBLIC may call the function");

        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);

        foreach (Principal caller in new[] { app, root })
        {
            CamusDBException refused = Fails(() => Dml(ex, db, "CALL probe(1)", caller));
            Assert.AreEqual(CamusDBErrorCodes.ProcedureOwnerMissing, refused.Code, refused.Message);
            StringAssert.Contains("plus_one", refused.Message);
        }

        await Ddl(ex, db, "ALTER PROCEDURE probe OWNER TO author", root);
        StringAssert.Contains("called", Fails(() => Dml(ex, db, "CALL probe(1)", app)).Message, "the owner may call the function");
    }

    /// <summary>
    /// The class of a trigger has a method for each function of the database, so the check uses the methods that
    /// the compiler bound, and not a search of the text.
    /// </summary>
    [Test]
    public async Task ATriggerBody_IsCheckedOnTheFunctionsThatTheCompilerBinds()
    {
        (CommandExecutor ex, string db, Principal root, _, Principal app) = await Start();
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", root);

        StringAssert.Contains("plus_one", Refused(() => Ddl(ex, db,
            "CREATE TRIGGER t1 ON items BEFORE INSERT LANGUAGE csharp AS $$ NEW.n = this.plus_one(NEW.n); $$", app)), "a call through this");
        StringAssert.Contains("plus_one", Refused(() => Ddl(ex, db,
            "CREATE TRIGGER t2 ON items BEFORE INSERT LANGUAGE csharp AS $$ Func<long?, long?> f = plus_one; NEW.n = f(NEW.n); $$", app)), "a method group");

        // A local with the name of the function calls nothing.
        await Ddl(ex, db, "CREATE TRIGGER t3 ON items BEFORE INSERT LANGUAGE csharp AS $$ long? plus_one = NEW.n; NEW.n = plus_one; $$", app);
        await Dml(ex, db, "INSERT INTO items (id, n, name) VALUES (3, 30, 'c')", app);
        Assert.AreEqual(30, await Long(ex, db, "SELECT n FROM items WHERE id = 3", app));
    }

    /// <summary>
    /// A statement does not call a routine that its check did not see. The evaluator resolves a call again at each
    /// row, so after a commit that replaces a function and closes it, the next call of the statement stops it with
    /// a retryable error. The next statement is checked against the new function.
    /// </summary>
    [Test]
    public async Task AStatement_Stops_WhenAFunctionIsReplacedAfterItsCheck()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();

        for (int batch = 0; batch < 4; batch++)
            await Dml(ex, db, "INSERT INTO items (id, n, name) VALUES " +
                string.Join(", ", Enumerable.Range(100 + batch * 500, 500).Select(i => $"({i}, {i}, 'r')")), root);

        DatabaseDescriptor database = await ex.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await ex.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, db, "SELECT n, plus_one(n) AS x FROM items", null, app));

            await using IAsyncEnumerator<QueryResultRow> rows = cursor.GetAsyncEnumerator();
            Assert.IsTrue(await rows.MoveNextAsync());
            Assert.AreEqual(rows.Current.Row["n"].LongValue + 1, rows.Current.Row["x"].LongValue);

            // Another flow replaces the function, closes it, and opens the database for a statement of its own.
            await Task.Run(async () =>
            {
                await Ddl(ex, db, "CREATE OR REPLACE FUNCTION plus_one(n INT64) RETURNS INT64 LANGUAGE csharp AS $$ return n + 1000000; $$", author);
                await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
                Assert.AreEqual(1000010, await Long(ex, db, "SELECT plus_one(10) AS x", root));
            });

            CamusDBException stopped = Fails(async () =>
            {
                while (await rows.MoveNextAsync())
                    Assert.AreEqual(rows.Current.Row["n"].LongValue + 1, rows.Current.Row["x"].LongValue, "a later row called the new function");
            });

            Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, stopped.Code, stopped.Message);
            StringAssert.Contains("changed while the statement ran", stopped.Message);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Refused(() => Query(ex, db, "SELECT plus_one(n) FROM items", app), "the next statement is checked against the closed function");
        Assert.AreEqual(1000010, await Long(ex, db, "SELECT plus_one(n) AS x FROM items WHERE id = 1", root));
    }

    [Test]
    public async Task AViewBody_IsCheckedAgainstTheOwnerOfTheView_AtEachRead()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();
        await Server(ex, "CREATE USER reader IDENTIFIED BY 'pw'", root);
        await Server(ex, "CREATE USER viewer IDENTIFIED BY 'pw'", root);
        await Server(ex, $"GRANT SELECT, CREATE TABLE ON {db}.* TO viewer", root);
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO viewer", author);

        // The second view reads the first one, and its owner has no privilege on the function.
        await Ddl(ex, db, "CREATE VIEW v AS SELECT id, plus_one(n) AS x FROM items WHERE plus_one(n) > 1", await Login(ex, "viewer"));
        await Ddl(ex, db, "CREATE VIEW outer_v AS SELECT id, x FROM v", app);
        await Server(ex, $"GRANT SELECT ON {db}.v TO reader", root);
        await Server(ex, $"GRANT SELECT ON {db}.outer_v TO reader", root);
        Principal reader = await Login(ex, "reader");

        Assert.AreEqual(32, await Long(ex, db, "SELECT SUM(x) FROM v", reader), "the reader needs SELECT on the view only");
        Assert.AreEqual(32, await Long(ex, db, "SELECT SUM(x) FROM outer_v", reader));
        Refused(() => Query(ex, db, "SELECT plus_one(x) FROM v", reader), "a call that the reader writes is the reader's");

        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM viewer", author);

        StringAssert.Contains("for user 'viewer'", Refused(() => Query(ex, db, "SELECT SUM(x) FROM v", reader)), "the owner of the view lost it");
        StringAssert.Contains("for user 'viewer'", Refused(() => Query(ex, db, "SELECT SUM(x) FROM outer_v", reader)));
        StringAssert.Contains("for user 'viewer'", Refused(() => Query(ex, db, "SELECT SUM(x) FROM v", root)), "a superuser lends the view nothing");
    }

    [Test]
    public async Task AWriteThroughAView_ChecksTheCallsOfTheBodyAgainstTheOwner()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();
        await Ddl(ex, db, "CREATE VIEW w AS SELECT id, n, plus_one(n) AS x FROM items WHERE plus_one(n) > 1 WITH CHECK OPTION", app);
        await Server(ex, "CREATE USER writer IDENTIFIED BY 'pw'", root);
        await Server(ex, $"GRANT SELECT, INSERT, UPDATE, DELETE ON {db}.w TO writer", root);
        Principal writer = await Login(ex, "writer");
        await Dml(ex, db, "UPDATE w SET n = 11 WHERE id = 1", writer);

        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);

        foreach (string sql in new[] { "UPDATE w SET n = 12 WHERE id = 1", "DELETE FROM w WHERE id = 1", "INSERT INTO w (id, n) VALUES (9, 9)" })
            StringAssert.Contains("for user 'app'", Refused(() => Dml(ex, db, sql, writer), sql));

        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author);
        await Dml(ex, db, "UPDATE w SET n = 12 WHERE id = 1", writer);
        Assert.AreEqual(12, await Long(ex, db, "SELECT n FROM items WHERE id = 1", root));
    }

    [Test]
    public async Task ARefresh_ChecksTheCallsOfTheBodyAgainstTheUserWhoRunsIt()
    {
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();
        await Ddl(ex, db, "CREATE MATERIALIZED VIEW m AS SELECT id, plus_one(n) AS x FROM items", app);
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);

        Assert.AreEqual(32, await Long(ex, db, "SELECT SUM(x) FROM m", app), "the rows are stored, so a read calls nothing");
        Refused(() => Dml(ex, db, "REFRESH MATERIALIZED VIEW m", app));

        await Dml(ex, db, "UPDATE items SET n = 100 WHERE id = 1", root);
        await Dml(ex, db, "REFRESH MATERIALIZED VIEW m", root);
        Assert.AreEqual(122, await Long(ex, db, "SELECT SUM(x) FROM m", app));
    }

    [Test]
    public async Task ACachedResultOrBinding_IsNotServed_AfterTheUserLosesThePrivilege()
    {
        const string cached = "SELECT id FROM items{cache=exec_test} WHERE plus_one(n) = 11";
        const string bound = "SELECT id FROM items WHERE plus_one(n) = 11";

        (CommandExecutor ex, string db, Principal root, Principal author, _) = await Start();
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author);
        Principal app = await Login(ex, "app");

        Assert.AreEqual(1, (await Query(ex, db, bound, app)).Count);
        await CachedQuery(ex, db, cached, app);
        Assert.AreEqual(QueryCacheStatus.Hit, await CachedQuery(ex, db, cached, app), "the result is in the cache before the REVOKE");
        Assert.IsNotNull((await ex.OpenDatabase(db)).BoundQueries.TryGet(ex.ParseSql(bound)), "the binding is in the cache before the REVOKE");

        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM app", author);
        app = await Login(ex, "app");

        Assert.AreEqual(QueryCacheStatus.Hit, await CachedQuery(ex, db, cached, root), "a grant change leaves the entry in the cache");
        Refused(() => CachedQuery(ex, db, cached, app), "the entry is there, and this user may not have it");
        Refused(() => Query(ex, db, bound, app));

        // The same for a change of PUBLIC, for a user who holds the same login all the time.
        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO PUBLIC", author);
        await CachedQuery(ex, db, cached, app);
        Assert.AreEqual(QueryCacheStatus.Hit, await CachedQuery(ex, db, cached, app));
        await Query(ex, db, bound, app);

        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        Refused(() => CachedQuery(ex, db, cached, app));
        Refused(() => Query(ex, db, bound, app));
    }

    [Test]
    public async Task AReadOfAViewWithACacheHint_IsNotServed_AfterTheOwnerLosesThePrivilege()
    {
        const string cached = "SELECT x FROM v{cache=exec_view} WHERE id = 1";

        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = await Start();
        await Ddl(ex, db, "CREATE VIEW v AS SELECT id, plus_one(n) AS x FROM items", app);
        await Server(ex, "CREATE USER reader IDENTIFIED BY 'pw'", root);
        await Server(ex, $"GRANT SELECT ON {db}.v TO reader", root);
        Principal reader = await Login(ex, "reader");

        await CachedQuery(ex, db, cached, reader);
        Assert.AreEqual(QueryCacheStatus.Hit, await CachedQuery(ex, db, cached, reader), "the result is in the cache before the REVOKE");

        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);
        StringAssert.Contains("for user 'app'", Refused(() => CachedQuery(ex, db, cached, reader)));
    }

    [Test]
    public async Task AProcedureBodyThatCallsAFunction_NeedsThePrivilegeForItsOwner()
    {
        const string twoUp = "PROCEDURE two_up() LANGUAGE csharp AS $$ await Sql.Set(\"l\", \"n\" + plus_one(1)).ExecuteAsync(\"INSERT INTO log (line) VALUES (@l)\"); $$";
        const string sqlUp = "PROCEDURE sql_up() LANGUAGE csharp AS $$ await Sql.ExecuteAsync(\"UPDATE items SET n = plus_one(n) WHERE id = 1\"); $$";

        Site site = await Start();
        (CommandExecutor ex, string db, Principal root, Principal author, Principal app) = site;

        await Ddl(ex, db, "CREATE " + twoUp, app);
        await Ddl(ex, db, "CREATE " + sqlUp, app);
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);

        StringAssert.Contains("for user 'app'", Refused(() => Dml(ex, db, "CALL two_up()", root)), "the owner, not the superuser who calls");
        StringAssert.Contains("for user 'app'", Refused(() => Dml(ex, db, "CALL sql_up()", root)), "the SQL of the body runs as the owner");
        StringAssert.Contains("plus_one", Refused(() => Ddl(ex, db, "CREATE OR REPLACE " + twoUp, app)));

        await Ddl(ex, db, "GRANT EXECUTE ON FUNCTION plus_one TO app", author);
        await Dml(ex, db, "CALL two_up()", root);
        CollectionAssert.AreEqual(new[] { "n2" }, await Lines(site));
    }

    [Test]
    public async Task AnInlineFunctionThatTwoUsersShare_IsCheckedPerStatement_NotPerParsedText()
    {
        (CommandExecutor ex, string db, _, Principal author, Principal app) = await Start();
        await Ddl(ex, db, "REVOKE EXECUTE ON FUNCTION plus_one FROM PUBLIC", author);

        // The parser cache gives both users the same tree.
        for (int i = 0; i < 3; i++)
        {
            Assert.AreEqual(11, await Long(ex, db, "SELECT plus_one(10)", author));
            Refused(() => Query(ex, db, "SELECT plus_one(10)", app));
        }
    }
}
