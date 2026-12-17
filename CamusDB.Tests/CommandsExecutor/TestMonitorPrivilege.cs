/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The server-level MONITOR privilege: <c>GRANT MONITOR ON *.* TO u</c> lets an account read the
/// node-wide diagnostics without being a superuser. It is refused on any narrower scope and it is not
/// part of <c>ALL PRIVILEGES</c>.
///
/// <para>The diagnostics are the node stats, the diagnostic views, every row of the activity lists,
/// the catalog (every database and table is listed), and the table statements that read no row:
/// <c>DESCRIBE</c>, <c>SHOW INDEXES</c>, <c>SHOW STATISTICS</c> and a plain <c>EXPLAIN</c> with no
/// subquery. MONITOR gives no access to a row: no SELECT, no write, no DDL, no cancel or kill of
/// another user's work, no column bounds, and the SQL text of another user only with its literals
/// masked.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestMonitorPrivilege : BaseTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        AuthenticationEnabled = true,
        AccessTokenServerKey = "monitor-privilege-test-key-padded-to-the-32-byte-floor",
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-pw",
        SlowQueryLogEnabled = true,
        SlowQueryLogThresholdMs = 0,
        StatementStatsEnabled = true,
    };

    private static async Task<Principal> Login(CommandExecutor ex, string user, string password)
        => await ex.ResolvePrincipalAsync((await ex.LoginAsync(user, password)).Token);

    private static Task ServerDdl(CommandExecutor ex, string sql, Principal? principal)
        => ex.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: "", sql: sql, parameters: null, principal: principal));

    private static async Task TxnDdl(CommandExecutor ex, string db, string sql, Principal? principal)
    {
        DatabaseDescriptor database = await ex.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        await ex.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null, principal));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task TxnNonQuery(CommandExecutor ex, string db, string sql, Principal? principal)
    {
        DatabaseDescriptor database = await ex.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await ex.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null, principal));
            await database.Transactions.CommitAsync(tx);
        }
        catch
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
            throw;
        }
    }

    /// <summary>Runs a query and returns its rows, in a transaction when <paramref name="db"/> is not empty.</summary>
    private static async Task<List<Dictionary<string, ColumnValue>>> Rows(CommandExecutor ex, string db, string sql, Principal? principal)
    {
        KvTransaction? tx = null;
        DatabaseDescriptor? database = null;

        if (db.Length > 0)
        {
            database = await ex.OpenDatabase(db);
            tx = await database.Transactions.BeginAsync();
        }

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await ex.ExecuteSQLQuery(new ExecuteSQLTicket(tx!, db, sql, null, principal));

            List<Dictionary<string, ColumnValue>> rows = [];
            await foreach (QueryResultRow row in cursor)
                rows.Add(new Dictionary<string, ColumnValue>(row.Row, StringComparer.OrdinalIgnoreCase));

            if (tx is not null)
                await database!.Transactions.CommitAsync(tx);

            return rows;
        }
        catch
        {
            if (tx is not null)
                await database!.Transactions.RollbackIfNotCompletedAsync(tx);
            throw;
        }
    }

    private static string? Text(Dictionary<string, ColumnValue> row, string column)
        => row[column].Type == ColumnType.Null ? null : row[column].StrValue;

    private static void AssertRefused(Func<Task> statement, string what, string expectedCode = CamusDBErrorCodes.InsufficientPrivilege)
    {
        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () => await statement(), what)!;
        Assert.AreEqual(expectedCode, refused.Code, $"{what}: {refused.Message}");
    }

    private static async Task<List<string>> Column(CommandExecutor ex, string db, string sql, string column, Principal? principal, bool inTransaction)
    {
        KvTransaction? tx = null;
        DatabaseDescriptor? database = null;

        if (inTransaction)
        {
            database = await ex.OpenDatabase(db);
            tx = await database.Transactions.BeginAsync();
        }

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await ex.ExecuteSQLQuery(new ExecuteSQLTicket(tx!, db, sql, null, principal));

            List<string> values = [];
            await foreach (QueryResultRow row in cursor)
                values.Add(row.Row[column].StrValue!);

            if (tx is not null)
                await database!.Transactions.CommitAsync(tx);

            return values;
        }
        catch
        {
            if (tx is not null)
                await database!.Transactions.RollbackIfNotCompletedAsync(tx);
            throw;
        }
    }

    /// <summary>A database with one table and one row, a superuser principal, and a plain account <c>mon</c> with no grants.</summary>
    private async Task<(string db, CommandExecutor ex, Principal root)> SetupAsync()
    {
        CommandExecutor ex = CreateCommandExecutor();
        string db = "mondb" + Guid.NewGuid().ToString("n");
        await ex.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, ex);

        await ex.EnsureBootstrapSuperuserAsync(Options.BootstrapSuperuser, Options.BootstrapSuperuserPassword);
        Principal root = await Login(ex, "root", "root-pw");

        await TxnDdl(ex, db, "CREATE TABLE items (id int64 PRIMARY KEY NOT NULL, name string NULL)", root);
        await TxnNonQuery(ex, db, "INSERT INTO items (id, name) VALUES (1, 'first')", root);
        await ServerDdl(ex, "CREATE USER mon IDENTIFIED BY 'mon-pw'", root);
        return (db, ex, root);
    }

    [Test]
    public async Task GrantMonitorOnGlobalScope_LetsTheAccountMonitorAndShowsInShowGrants()
    {
        (_, CommandExecutor ex, Principal root) = await SetupAsync();

        Assert.IsFalse((await Login(ex, "mon", "mon-pw")).CanMonitorNode, "no grant yet");

        await ServerDdl(ex, "GRANT MONITOR ON *.* TO mon", root);

        Principal mon = await Login(ex, "mon", "mon-pw");
        Assert.IsTrue(mon.CanMonitorNode);
        Assert.IsFalse(mon.IsSuperuser, "MONITOR must not need, or confer, the superuser attribute");

        List<string> privileges = await Column(ex, "", "SHOW GRANTS FOR mon", "privileges", root, inTransaction: false);
        CollectionAssert.AreEqual(new[] { "MONITOR" }, privileges);
    }

    [Test]
    public async Task MonitorKeyword_IsCaseInsensitive_AndCombinesWithObjectPrivileges()
    {
        (_, CommandExecutor ex, Principal root) = await SetupAsync();

        await ServerDdl(ex, "GRANT select, monitor ON *.* TO mon", root);

        Assert.IsTrue((await Login(ex, "mon", "mon-pw")).CanMonitorNode);
        List<string> privileges = await Column(ex, "", "SHOW GRANTS FOR mon", "privileges", root, inTransaction: false);
        CollectionAssert.AreEqual(new[] { "SELECT, MONITOR" }, privileges);
    }

    [Test]
    public async Task Monitor_IsRefusedOnADatabaseOrTableScope_ForGrantAndRevoke()
    {
        (string db, CommandExecutor ex, Principal root) = await SetupAsync();

        foreach (string sql in new[]
        {
            $"GRANT MONITOR ON {db}.* TO mon",
            $"GRANT MONITOR ON {db}.items TO mon",
            $"GRANT SELECT, MONITOR ON {db}.* TO mon",
            $"REVOKE MONITOR ON {db}.* FROM mon",
        })
        {
            CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(() => ServerDdl(ex, sql, root), sql)!;
            Assert.AreEqual(CamusDBErrorCodes.InvalidPrivilege, refused.Code, sql);
        }

        // Nothing was written by the refused statements.
        Assert.IsFalse((await Login(ex, "mon", "mon-pw")).CanMonitorNode);
        CollectionAssert.IsEmpty(await Column(ex, "", "SHOW GRANTS FOR mon", "privileges", root, inTransaction: false));
    }

    [Test]
    public async Task AllPrivileges_DoesNotIncludeMonitor_AndBothRenderTogether()
    {
        (_, CommandExecutor ex, Principal root) = await SetupAsync();

        await ServerDdl(ex, "GRANT ALL PRIVILEGES ON *.* TO mon", root);
        Assert.IsFalse((await Login(ex, "mon", "mon-pw")).CanMonitorNode, "ALL is the object privileges only");
        CollectionAssert.AreEqual(new[] { "ALL PRIVILEGES" },
            await Column(ex, "", "SHOW GRANTS FOR mon", "privileges", root, inTransaction: false));

        await ServerDdl(ex, "GRANT MONITOR ON *.* TO mon", root);
        Assert.IsTrue((await Login(ex, "mon", "mon-pw")).CanMonitorNode);
        CollectionAssert.AreEqual(new[] { "ALL PRIVILEGES, MONITOR" },
            await Column(ex, "", "SHOW GRANTS FOR mon", "privileges", root, inTransaction: false));

        // REVOKE ALL removes the object privileges and leaves MONITOR, which is revoked by name.
        await ServerDdl(ex, "REVOKE ALL PRIVILEGES ON *.* FROM mon", root);
        Assert.IsTrue((await Login(ex, "mon", "mon-pw")).CanMonitorNode);

        await ServerDdl(ex, "REVOKE MONITOR ON *.* FROM mon", root);
        Assert.IsFalse((await Login(ex, "mon", "mon-pw")).CanMonitorNode);
        CollectionAssert.IsEmpty(await Column(ex, "", "SHOW GRANTS FOR mon", "privileges", root, inTransaction: false));
    }

    [Test]
    public async Task MonitorOnly_SeesEveryDatabaseAndTable_AndReadsOrWritesNoRow()
    {
        (string db, CommandExecutor ex, Principal root) = await SetupAsync();

        await ServerDdl(ex, "CREATE USER nobody IDENTIFIED BY 'nobody-pw'", root);
        await ServerDdl(ex, "GRANT MONITOR ON *.* TO mon", root);

        Principal mon = await Login(ex, "mon", "mon-pw");
        Principal nobody = await Login(ex, "nobody", "nobody-pw");

        // The collector reads the statistics of every table, so MONITOR lists every database and table.
        CollectionAssert.Contains(await Column(ex, "", "SHOW DATABASES", "Database", mon, inTransaction: false), db);
        CollectionAssert.DoesNotContain(await Column(ex, "", "SHOW DATABASES", "Database", nobody, inTransaction: false), db);
        CollectionAssert.Contains((await Rows(ex, db, "SHOW TABLES", mon)).Select(r => r.Values.First().StrValue), "items");

        // No row is read. An account with no grant is told the database does not exist, and MONITOR,
        // which sees the database, is refused the privilege.
        AssertRefused(() => Column(ex, db, "SELECT name FROM items", "name", mon, inTransaction: true), "SELECT");
        AssertRefused(() => Column(ex, db, "SELECT name FROM items", "name", nobody, inTransaction: true),
            "SELECT with no grant", CamusDBErrorCodes.DatabaseDoesntExist);

        // No write and no DDL.
        AssertRefused(() => TxnNonQuery(ex, db, "INSERT INTO items (id, name) VALUES (9, 'x')", mon), "INSERT");
        AssertRefused(() => TxnNonQuery(ex, db, "UPDATE items SET name = 'x' WHERE id = 1", mon), "UPDATE");
        AssertRefused(() => TxnNonQuery(ex, db, "DELETE FROM items WHERE id = 1", mon), "DELETE");
        AssertRefused(() => TxnDdl(ex, db, "CREATE TABLE other (id int64 PRIMARY KEY NOT NULL)", mon), "CREATE TABLE");
        AssertRefused(() => TxnDdl(ex, db, "ALTER TABLE items ADD COLUMN extra string NULL", mon), "ALTER TABLE");
        AssertRefused(() => TxnDdl(ex, db, "DROP TABLE items", mon), "DROP TABLE");
        AssertRefused(() => ServerDdl(ex, "CREATE DATABASE monmade" + Guid.NewGuid().ToString("n"), mon), "CREATE DATABASE");
        AssertRefused(() => ServerDdl(ex, "GRANT SELECT ON *.* TO mon", mon), "GRANT");

        // The table is unchanged.
        CollectionAssert.AreEqual(new[] { "first" }, await Column(ex, db, "SELECT name FROM items", "name", root, inTransaction: true));
    }

    [Test]
    public async Task Monitor_RunsTheNodeWideDiagnosticViews_AndAPlainAccountDoesNot()
    {
        (string db, CommandExecutor ex, Principal root) = await SetupAsync();

        await ServerDdl(ex, "CREATE USER reader IDENTIFIED BY 'reader-pw'", root);
        await ServerDdl(ex, $"GRANT SELECT ON {db}.* TO reader", root);
        await ServerDdl(ex, "GRANT MONITOR ON *.* TO mon", root);

        Principal mon = await Login(ex, "mon", "mon-pw");
        Principal reader = await Login(ex, "reader", "reader-pw");

        foreach (string view in new[] { "SHOW ENGINE STATS", "SHOW VARIABLES", "SHOW SLOW QUERIES", "SHOW STATEMENT STATS", "SHOW PARTITIONS", "SHOW CLUSTER MEMBERS" })
        {
            await Rows(ex, "", view, mon);
            AssertRefused(() => Rows(ex, "", view, reader), view);
        }

        foreach (string form in new[] { "SHOW INDEX USAGE", "SHOW CLUSTER INDEX USAGE" })
        {
            await Rows(ex, db, form, mon);
            AssertRefused(() => Rows(ex, db, form, reader), form);
        }

        // MONITOR does not reach the views of the configuration overlay and of the loaded code.
        AssertRefused(() => Rows(ex, "", "SHOW CLUSTER SETTINGS", mon), "SHOW CLUSTER SETTINGS");
        AssertRefused(() => Rows(ex, "", "SHOW EXTENSIONS", mon), "SHOW EXTENSIONS");
        AssertRefused(() => Rows(ex, "", "SHOW USERS", mon), "SHOW USERS");
    }

    [Test]
    public async Task Monitor_DescribesExplainsAndReadsStatistics_WithNoColumnBounds()
    {
        (string db, CommandExecutor ex, Principal root) = await SetupAsync();
        await ServerDdl(ex, "GRANT MONITOR ON *.* TO mon", root);
        await TxnNonQuery(ex, db, "INSERT INTO items (id, name) VALUES (2, 'second')", root);
        await Rows(ex, db, "ANALYZE items", root);

        Principal mon = await Login(ex, "mon", "mon-pw");

        CollectionAssert.IsSubsetOf(new[] { "id", "name" }, (await Rows(ex, db, "DESCRIBE items", mon)).Select(r => r["Field"].StrValue));
        Assert.IsNotEmpty(await Rows(ex, db, "SHOW INDEXES FROM items", mon));
        Assert.IsNotEmpty(await Rows(ex, db, "EXPLAIN SELECT name FROM items WHERE id = 1", mon));
        Assert.IsNotEmpty(await Rows(ex, db, "EXPLAIN (LOGICAL) SELECT name FROM items WHERE name = 'first'", mon));

        // The counts are there; the bounds, which are values stored in the table, are not.
        List<Dictionary<string, ColumnValue>> monStats = await Rows(ex, db, "SHOW STATISTICS FOR items", mon);
        Assert.AreEqual(2, monStats.Single(r => Text(r, "kind") == "table")["estimated_rows"].LongValue);
        Dictionary<string, ColumnValue> monName = monStats.Single(r => Text(r, "kind") == "column" && Text(r, "target") == "name");
        Assert.IsNull(Text(monName, "min_value"));
        Assert.IsNull(Text(monName, "max_value"));

        Dictionary<string, ColumnValue> rootName = (await Rows(ex, db, "SHOW STATISTICS FOR items", root))
            .Single(r => Text(r, "kind") == "column" && Text(r, "target") == "name");
        Assert.AreEqual("first", Text(rootName, "min_value"));
        Assert.AreEqual("second", Text(rootName, "max_value"));

        // A holder of MONITOR that may also read the table gets the bounds.
        await ServerDdl(ex, $"GRANT SELECT ON {db}.items TO mon", root);
        Principal monReader = await Login(ex, "mon", "mon-pw");
        Dictionary<string, ColumnValue> readerName = (await Rows(ex, db, "SHOW STATISTICS FOR items", monReader))
            .Single(r => Text(r, "kind") == "column" && Text(r, "target") == "name");
        Assert.AreEqual("first", Text(readerName, "min_value"));
    }

    [Test]
    public async Task Monitor_IsRefusedEachExplainThatReadsRows()
    {
        (string db, CommandExecutor ex, Principal root) = await SetupAsync();
        await ServerDdl(ex, "GRANT MONITOR ON *.* TO mon", root);
        Principal mon = await Login(ex, "mon", "mon-pw");

        // The bind stage runs an uncorrelated subquery and prints its result in the plan, and ANALYZE runs
        // the query, so each of these needs SELECT.
        foreach (string sql in new[]
        {
            "EXPLAIN SELECT name FROM items WHERE id IN (SELECT id FROM items)",
            "EXPLAIN SELECT name FROM items WHERE id = (SELECT MAX(id) FROM items)",
            "EXPLAIN SELECT name FROM items WHERE EXISTS (SELECT 1 FROM items)",
            "EXPLAIN SELECT d.name FROM (SELECT name FROM items) d",
            "EXPLAIN SELECT id FROM items UNION SELECT id FROM items",
            "EXPLAIN (ANALYZE) SELECT name FROM items",
            "EXPLAIN SELECT name FROM items FOR UPDATE",
        })
            AssertRefused(() => Rows(ex, db, sql, mon), sql);

        // The body of a view runs on the authority of its owner, and binding it would run its subquery,
        // so a view needs SELECT on the view itself, for EXPLAIN as for DESCRIBE.
        await TxnDdl(ex, db, "CREATE VIEW item_names AS SELECT name FROM items WHERE id IN (SELECT id FROM items)", root);
        AssertRefused(() => Rows(ex, db, "EXPLAIN SELECT name FROM item_names", mon), "EXPLAIN of a view");
        AssertRefused(() => Rows(ex, db, "DESCRIBE item_names", mon), "DESCRIBE of a view");
    }

    [Test]
    public async Task Monitor_SeesTheStatementTextOfOtherUsers_WithTheLiteralsMasked()
    {
        (string db, CommandExecutor ex, Principal root) = await SetupAsync();
        await ServerDdl(ex, "GRANT MONITOR ON *.* TO mon", root);
        Principal mon = await Login(ex, "mon", "mon-pw");

        await Rows(ex, db, "SELECT name FROM items WHERE name = 'secret-value-42' AND id > 7", root);

        static IEnumerable<string> Texts(List<Dictionary<string, ColumnValue>> rows, string column)
            => rows.Select(r => Text(r, column) ?? "");

        // The slow query log.
        List<Dictionary<string, ColumnValue>> monSlow = await Rows(ex, "", "SHOW SLOW QUERIES", mon);
        Assert.That(Texts(monSlow, "sql"), Has.Some.EqualTo("SELECT name FROM items WHERE name = ? AND id > ?"));
        Assert.That(Texts(monSlow, "sql"), Has.None.Contain("secret-value-42"));
        Assert.That(Texts(await Rows(ex, "", "SHOW SLOW QUERIES", root), "sql"), Has.Some.Contain("secret-value-42"));

        // The LIKE filter reads the masked text, so it cannot test for a hidden value.
        Assert.That(Texts(await Rows(ex, "", "SHOW SLOW QUERIES LIKE '%secret%'", mon), "sql"), Has.None.Contain("FROM items"));
        Assert.That(Texts(await Rows(ex, "", "SHOW SLOW QUERIES LIKE '%secret%'", root), "sql"), Has.Some.Contain("FROM items"));

        // The statement statistics.
        List<Dictionary<string, ColumnValue>> monStats = await Rows(ex, "", "SHOW STATEMENT STATS", mon);
        Assert.That(Texts(monStats, "sample_sql"), Has.Some.EqualTo("SELECT name FROM items WHERE name = ? AND id > ?"));
        Assert.That(Texts(monStats, "sample_sql"), Has.None.Contain("secret-value-42"));
        Assert.That(Texts(await Rows(ex, "", "SHOW STATEMENT STATS", root), "sample_sql"), Has.Some.Contain("secret-value-42"));
    }

    [Test]
    public async Task Monitor_SeesTheRunningStatementOfAnotherUser_AndCannotCancelIt()
    {
        (_, CommandExecutor ex, Principal root) = await SetupAsync();
        await ServerDdl(ex, "GRANT MONITOR ON *.* TO mon", root);
        Principal mon = await Login(ex, "mon", "mon-pw");

        // A statement of root that stays registered while its cursor is open.
        (_, IAsyncEnumerable<QueryResultRow> held) = await ex.ExecuteSQLQuery(
            new ExecuteSQLTicket(null!, "", "SHOW QUERIES LIKE '%hidden-pattern%'", null, root));
        await using IAsyncEnumerator<QueryResultRow> cursor = held.GetAsyncEnumerator();
        await cursor.MoveNextAsync();

        Dictionary<string, ColumnValue> rootRow = (await Rows(ex, "", "SHOW QUERIES", mon)).Single(r => Text(r, "user_name") == "root");
        Assert.AreEqual("SHOW QUERIES LIKE ?", Text(rootRow, "sql"));
        string rootQueryId = Text(rootRow, "query_id")!;

        AssertRefused(
            () => ex.ExecuteNonSQLQuery(new ExecuteSQLTicket(null!, "", $"CANCEL QUERY '{rootQueryId}'", null, mon)),
            "CANCEL QUERY of another user");

        // The superuser sees the text as written, and the statement was not cancelled.
        Assert.That((await Rows(ex, "", "SHOW QUERIES", root)).Select(r => Text(r, "sql")), Has.Some.Contain("hidden-pattern"));
        await ex.ExecuteNonSQLQuery(new ExecuteSQLTicket(null!, "", $"CANCEL QUERY '{rootQueryId}'", null, root));
    }

    [Test]
    public void CanMonitorNode_CountsOnlyAGlobalGrant()
    {
        GrantRecord Grant(GrantScopeKind kind, Privilege privileges) => new()
        {
            User = "u",
            Scope = new GrantScope { Kind = kind, DatabaseId = kind == GrantScopeKind.Global ? "" : "db1", TableId = kind == GrantScopeKind.Table ? "t1" : "" },
            Privileges = privileges,
        };

        Assert.IsTrue(new Principal("root", isSuperuser: true, []).CanMonitorNode);
        Assert.IsFalse(new Principal("u", isSuperuser: false, []).CanMonitorNode);
        Assert.IsTrue(new Principal("u", false, [Grant(GrantScopeKind.Global, Privilege.Monitor)]).CanMonitorNode);
        Assert.IsFalse(new Principal("u", false, [Grant(GrantScopeKind.Global, Privilege.All)]).CanMonitorNode);

        // A narrower grant carrying the bit cannot be written by GRANT; if one exists anyway it is ignored.
        Assert.IsFalse(new Principal("u", false, [Grant(GrantScopeKind.Database, Privilege.Monitor)]).CanMonitorNode);
        Assert.IsFalse(new Principal("u", false, [Grant(GrantScopeKind.Table, Privilege.Monitor)]).CanMonitorNode);

        // MONITOR makes every database and table visible, and gives no privilege on them.
        Principal monitorOnly = new("u", false, [Grant(GrantScopeKind.Global, Privilege.Monitor)]);
        Assert.IsTrue(monitorOnly.CanSeeDatabase("db1"));
        Assert.IsTrue(monitorOnly.HasAnyPrivilege("db1", "t1"));
        Assert.IsFalse(monitorOnly.HasPrivilege(Privilege.Select, "db1", "t1"));

        // A narrower grant carrying the bit makes nothing visible either.
        Assert.IsFalse(new Principal("u", false, [Grant(GrantScopeKind.Database, Privilege.Monitor)]).CanSeeDatabase("db2"));
    }
}
