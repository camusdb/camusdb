/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// An <c>ALTER TABLE … DROP COLUMN</c> whose table another statement changes after the drop opened it and
/// before the drop enters the DDL gate. A statement that holds the gate in that window can add an index on
/// the column, or rename, drop or replace the table. These tests run that statement in the window, and
/// check that the drop checks the table as it is under the gate, and that it never changes a table other
/// than the one it opened.
/// </summary>
// Serial: boots an embedded Kahuna node per test and uses the gate's test hook.
[NonParallelizable]
internal sealed class TestDropColumnOfAChangedTable : BaseTest
{
    private static async Task<ExecuteDDLSQLResult> Ddl(CommandExecutor executor, string dbname, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            return await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task NonQuery(CommandExecutor executor, string dbname, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> Query(CommandExecutor executor, string dbname, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync();
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(tx);
        return rows;
    }

    /// <summary>
    /// Runs <paramref name="sql"/> and, in the window after it opened its table and before it enters the DDL
    /// gate, runs <paramref name="between"/> to the end.
    /// </summary>
    private static async Task<ExecuteDDLSQLResult> RunWithStatementsBetweenOpenAndGateAsync(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql, params string[] between)
    {
        database.DdlGate.TestInterceptBeforeEnter = async _ =>
        {
            database.DdlGate.TestInterceptBeforeEnter = null;
            foreach (string statement in between)
            {
                if (statement.StartsWith("INSERT", StringComparison.OrdinalIgnoreCase))
                    await NonQuery(executor, dbname, statement);
                else
                    await Ddl(executor, dbname, statement);
            }
        };

        try
        {
            return await Ddl(executor, dbname, sql);
        }
        finally
        {
            database.DdlGate.TestInterceptBeforeEnter = null;
        }
    }

    private static async Task SetupRobotsAsync(CommandExecutor executor, string dbname)
    {
        await Ddl(executor, dbname, "CREATE TABLE robots (id oid PRIMARY KEY, name string, year int64, n serial)");
        await NonQuery(executor, dbname, "INSERT INTO robots (id, name, year) VALUES (gen_id(), 'a', 2000)");
        await NonQuery(executor, dbname, "INSERT INTO robots (id, name, year) VALUES (gen_id(), 'b', 2001)");
        await NonQuery(executor, dbname, "INSERT INTO robots (id, name, year) VALUES (gen_id(), 'c', 2000)");
    }

    private static bool HasColumn(DatabaseDescriptor database, string table, string column) =>
        database.Schema.Tables[table].Columns!.Any(c => string.Equals(c.Name, column, StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// A <c>CREATE INDEX</c> on the column runs after the drop opened the table. The drop must see the index
    /// under the gate and refuse, as it refuses a column that an index covered before the statement started.
    /// </summary>
    [Test]
    public async Task ADropOfAColumnThatAnIndexCoversSinceTheOpen_IsRefused_AndKeepsTheIndex()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await SetupRobotsAsync(executor, dbname);

        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () =>
            await RunWithStatementsBetweenOpenAndGateAsync(executor, database, dbname, "ALTER TABLE robots DROP COLUMN year",
                "CREATE INDEX year_idx ON robots (year)"))!;
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused.Code);
        StringAssert.Contains("part of an index", refused.Message);

        Assert.IsTrue(HasColumn(database, "robots", "year"), "the column stays");
        Assert.AreEqual(2, (await Query(executor, dbname, "SELECT name FROM robots WHERE year = 2000")).Count, "and the index reads it");

        await NonQuery(executor, dbname, "INSERT INTO robots (id, name, year) VALUES (gen_id(), 'd', 2000)");
        Assert.AreEqual(3, (await Query(executor, dbname, "SELECT name FROM robots WHERE year = 2000")).Count, "and a new row gets its entry");
    }

    /// <summary>
    /// The table is renamed, and a new table takes its name, after the drop opened it. The opened table owns
    /// <c>robots_n_seq</c> and is now <c>bots</c>. The drop must not drop the column of the new table, and
    /// must not drop the sequence that <c>bots</c> still draws from.
    /// </summary>
    [Test]
    public async Task ADropOfAColumnOfATableRenamedAndReplacedSinceTheOpen_IsRefused_AndKeepsTheRenamedTablesSequence()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await SetupRobotsAsync(executor, dbname);

        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () =>
            await RunWithStatementsBetweenOpenAndGateAsync(executor, database, dbname, "ALTER TABLE robots DROP COLUMN n",
                "ALTER TABLE robots RENAME TO bots",
                "CREATE TABLE robots (id oid PRIMARY KEY, name string, n int64)"))!;
        Assert.AreEqual(CamusDBErrorCodes.ConcurrentSchemaChange, refused.Code);

        Assert.IsTrue(HasColumn(database, "robots", "n"), "the new table keeps its column");
        Assert.IsTrue(database.Schema.Sequences.ContainsKey("robots_n_seq"), "the renamed table keeps its owned sequence");

        await NonQuery(executor, dbname, "INSERT INTO bots (id, name, year) VALUES (gen_id(), 'd', 2002)");
        List<QueryResultRow> added = await Query(executor, dbname, "SELECT n FROM bots WHERE name = 'd'");
        Assert.AreEqual(1, added.Count);
        Assert.AreEqual(4, added[0].Row["n"].LongValue, "the renamed table still draws from its sequence");
    }

    /// <summary>
    /// The table is dropped, and a new table takes its name, after the drop opened it. The drop must not drop
    /// the column of the new table.
    /// </summary>
    [Test]
    public async Task ADropOfAColumnOfATableDroppedAndCreatedAgainSinceTheOpen_IsRefused_AndLeavesTheNewTable()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await SetupRobotsAsync(executor, dbname);

        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () =>
            await RunWithStatementsBetweenOpenAndGateAsync(executor, database, dbname, "ALTER TABLE robots DROP COLUMN year",
                "DROP TABLE robots",
                "CREATE TABLE robots (id oid PRIMARY KEY, name string, year int64)",
                "INSERT INTO robots (id, name, year) VALUES (gen_id(), 'z', 1999)"))!;
        Assert.AreEqual(CamusDBErrorCodes.ConcurrentSchemaChange, refused.Code);

        Assert.IsTrue(HasColumn(database, "robots", "year"), "the new table keeps its column");
        List<QueryResultRow> rows = await Query(executor, dbname, "SELECT year FROM robots");
        Assert.AreEqual(1, rows.Count);
        Assert.AreEqual(1999, rows[0].Row["year"].LongValue);
    }

    /// <summary>
    /// The table is renamed after the drop opened it. The name the drop names is gone, so it reports the
    /// table missing, and the renamed table keeps the column and its owned sequence.
    /// </summary>
    [Test]
    public async Task ADropOfAColumnOfATableRenamedSinceTheOpen_ReportsItMissing_AndKeepsTheColumn()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await SetupRobotsAsync(executor, dbname);

        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(async () =>
            await RunWithStatementsBetweenOpenAndGateAsync(executor, database, dbname, "ALTER TABLE robots DROP COLUMN n",
                "ALTER TABLE robots RENAME TO bots"))!;
        Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, refused.Code);

        Assert.IsTrue(HasColumn(database, "bots", "n"), "the renamed table keeps the column");
        Assert.IsTrue(database.Schema.Sequences.ContainsKey("robots_n_seq"), "and its owned sequence");
    }
}
