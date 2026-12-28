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
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;

using static CamusDB.Tests.CommandsExecutor.WriteReturningTestSql;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Tests of an UPDATE and a DELETE that qualify a column with the name of their own table, with no alias
/// and no relation list. Each statement must do exactly what its form with bare names does, with the same
/// plan. The plan and the count of rows read come from the <see cref="StatementProbe"/> of the statement.
/// The fixture also tests that such a statement refuses a name it does not know, bare or qualified.
/// </summary>
[NonParallelizable]
public sealed class TestDmlTableQualifier : SharedNodeBaseTest
{
    private const string SeedAccounts =
        "INSERT INTO accounts (id, owner, balance, closed) VALUES (1, 'ana', 100, false), (2, 'bo', 200, false), (3, 'cy', 300, true), (4, 'di', 400, NULL)";

    private string dbname = null!;
    private DatabaseDescriptor database = null!;
    private CommandExecutor executor = null!;

    [SetUp]
    public async Task CreateTables()
    {
        (dbname, database, executor) = await CreateDatabase();

        foreach (string sql in new[]
        {
            "CREATE TABLE accounts (id INT64 PRIMARY KEY, owner STRING, balance INT64 DEFAULT(7), closed BOOL)",
            "CREATE TABLE deltas (did INT64 PRIMARY KEY, account_id INT64, amount INT64)",
        })
        {
            KvTransaction tx = await database.Transactions.BeginAsync();
            await executor.ExecuteDDLSQL(new(txnState: tx, database: dbname, sql: sql, parameters: null));
            await database.Transactions.CommitAsync(tx);
        }
    }

    /// <summary>
    /// Runs <paramref name="sql"/> on the seed rows in a transaction that is rolled back, and gives the
    /// count and the rows of <c>accounts</c> after it, or the error. With <paramref name="seed"/> false the
    /// tables are empty.
    /// </summary>
    private async Task<string> Run(string sql, bool seed = true, Dictionary<string, ColumnValue>? parameters = null, StatementProbe? probe = null)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            if (seed)
            {
                await executor.ExecuteNonSQLQuery(new(txnState: tx, database: dbname, sql: SeedAccounts, parameters: null));
                await executor.ExecuteNonSQLQuery(new(txnState: tx, database: dbname, parameters: null,
                    sql: "INSERT INTO deltas (did, account_id, amount) VALUES (10, 1, 5), (11, 2, -20), (12, 9, 1000)"));
            }

            ExecuteNonSQLResult result = await executor.ExecuteNonSQLQuery(new(txnState: tx, database: dbname, sql: sql, parameters: parameters, probe: probe));

            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, dbname, "SELECT id, owner, balance FROM accounts ORDER BY id", null));
            List<QueryResultRow> rows = await cursor.ToListAsync();

            return $"{result.ModifiedRows} changed: " + string.Join(", ", rows.Select(
                r => $"{r.Row["id"].LongValue} {r.Row["owner"].StrValue} {(r.Row["balance"].Type == ColumnType.Null ? "NULL" : r.Row["balance"].LongValue.ToString())}"));
        }
        catch (CamusDBException exception)
        {
            return $"{exception.Code} {exception.Message}";
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>
    /// <paramref name="sql"/> marks each qualifier as <c>{t}</c>. The statement runs with bare names, with the
    /// table name, with the table name in another letter case and with quoted names. The qualified statement
    /// runs twice, because the second run reads the parsed tree of the first from the parse cache.
    /// </summary>
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}id = 2", 1)]
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}owner = 'bo'", 1)]
    [TestCase("UPDATE accounts SET balance = {t}balance + 1 WHERE id = 2", 1)]
    [TestCase("UPDATE accounts SET balance = {t}balance + {t}id, owner = concat({t}owner, '!') WHERE {t}id < 3", 2)]
    [TestCase("UPDATE accounts SET balance = DEFAULT WHERE {t}id = 2", 1)]
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}id > 0 LIMIT 2", 2)]
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}id IN (2, 3, 77)", 2)]
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}id = ANY (ARRAY[2, 3])", 2)]
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}closed IS NULL OR NOT {t}closed", 3)]
    [TestCase("UPDATE accounts SET balance = length({t}owner) WHERE CAST({t}id AS STRING) LIKE '2%'", 1)]
    [TestCase("UPDATE accounts SET balance = CASE WHEN {t}closed THEN 0 ELSE COALESCE({t}balance, 1) * 2 END WHERE {t}balance BETWEEN {t}id AND 300", 3)]
    [TestCase("DELETE FROM accounts WHERE {t}id = 2", 1)]
    [TestCase("DELETE FROM accounts WHERE {t}owner = 'bo'", 1)]
    [TestCase("DELETE FROM accounts WHERE {t}id > 0 LIMIT 2", 2)]
    [TestCase("DELETE FROM accounts WHERE {t}id = 77", 0)]
    // Subqueries: a name inside one reads the subquery's own tables first, and then the target.
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}id IN (SELECT account_id FROM deltas)", 2)]
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}id NOT IN (SELECT account_id FROM deltas)", 2)]
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}id IN (SELECT accounts.id FROM accounts WHERE accounts.balance > 250)", 2)]
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}id IN (SELECT account_id FROM deltas WHERE deltas.amount < accounts.balance)", 2)]
    [TestCase("UPDATE accounts SET balance = 0 WHERE {t}owner = 'bo' AND EXISTS (SELECT 1 FROM deltas d WHERE d.account_id = accounts.id)", 1)]
    [TestCase("UPDATE accounts SET balance = {t}balance + (SELECT SUM(amount) FROM deltas WHERE deltas.account_id = accounts.id) WHERE {t}id < 3", 2)]
    [TestCase("DELETE FROM accounts WHERE {t}balance > (SELECT MAX(amount) FROM deltas WHERE deltas.account_id = accounts.id)", 2)]
    [TestCase("WITH named AS (SELECT account_id FROM deltas) DELETE FROM accounts WHERE {t}id IN (SELECT account_id FROM named)", 2)]
    public async Task AQualifiedNameDoesWhatTheBareNameDoes(string sql, int changed)
    {
        StatementProbe bareProbe = new();
        string bare = await Run(sql.Replace("{t}", ""), probe: bareProbe);
        Assert.That(bare, Does.StartWith($"{changed} changed: "));
        Assert.That(bareProbe.PlanFingerprint, Is.Not.EqualTo(0UL));

        foreach (string qualifier in new[] { "accounts.", "accounts.", "Accounts.", "`accounts`." })
        {
            string qualified = sql.Replace("{t}", qualifier);
            StatementProbe probe = new();
            Assert.That(await Run(qualified, probe: probe), Is.EqualTo(bare), qualified);
            Assert.That((probe.PlanFingerprint, probe.FullScan, probe.RowsRead),
                Is.EqualTo((bareProbe.PlanFingerprint, bareProbe.FullScan, bareProbe.RowsRead)), "the plan of " + qualified);
        }
    }

    /// <summary>A primary key qualified with the table name is a key lookup. Without one, the statement reads the whole table.</summary>
    [TestCase("UPDATE accounts SET balance = accounts.balance + 1 WHERE accounts.id = 2", false)]
    [TestCase("DELETE FROM accounts WHERE accounts.id = 2", false)]
    [TestCase("UPDATE accounts SET balance = 0 WHERE accounts.owner = 'bo'", true)]
    [TestCase("DELETE FROM accounts WHERE accounts.id + 0 = 2", true)]
    public async Task AQualifiedPrimaryKeyIsAKeyLookup(string sql, bool fullScan)
    {
        StatementProbe probe = new();
        Assert.That(await Run(sql, probe: probe), Does.StartWith("1 changed: "));
        Assert.That(probe.FullScan, Is.EqualTo(fullScan));
        Assert.That(probe.RowsRead, Is.EqualTo(fullScan ? 4 : 1));
    }

    [Test]
    public async Task ParametersAndReturningWorkWithQualifiedNames()
    {
        Dictionary<string, ColumnValue> parameters = new() { ["@id"] = new(ColumnType.Integer64, 2), ["@add"] = new(ColumnType.Integer64, 11) };
        Assert.That(await Run("UPDATE accounts SET balance = accounts.balance + @add WHERE accounts.id = @id", parameters: parameters),
            Is.EqualTo("1 changed: 1 ana 100, 2 bo 211, 3 cy 300, 4 di 400"));

        await NonQueryCommitted(executor, database, dbname, SeedAccounts);

        ExecuteNonSQLResult updated = await NonQueryCommitted(
            executor, database, dbname, "UPDATE accounts SET balance = accounts.balance + 1 WHERE accounts.id = 2 RETURNING accounts.id, accounts.balance AS b");
        Assert.That(updated.ModifiedRows, Is.EqualTo(1));
        Assert.That(Cell(updated, 0, "id").LongValue, Is.EqualTo(2));
        Assert.That(Cell(updated, 0, "b").LongValue, Is.EqualTo(201));

        (IReadOnlyList<DerivedColumnSchema> columns, List<QueryResultRow> deleted) = await QueryCommitted(
            executor, database, dbname, "DELETE FROM accounts WHERE accounts.owner = 'cy' RETURNING accounts.id");
        Assert.That(deleted, Has.Count.EqualTo(1));
        Assert.That(Cell(deleted[0], columns[0]).LongValue, Is.EqualTo(3));
    }

    /// <summary>
    /// The errors are those of a SELECT, and they do not depend on the rows: the statement fails also on
    /// empty tables, and also when an earlier conjunct already excludes every row.
    /// </summary>
    [TestCase("UPDATE accounts SET balance = 0 WHERE accounts.nope = 1", CamusDBErrorCodes.UnknownColumn, "Unknown column: accounts.nope")]
    [TestCase("UPDATE accounts SET balance = accounts.nope WHERE FALSE", CamusDBErrorCodes.UnknownColumn, "Unknown column: accounts.nope")]
    [TestCase("UPDATE accounts SET balance = 0 WHERE other.id = 1", CamusDBErrorCodes.InvalidInput, "Unknown alias 'other'")]
    [TestCase("UPDATE accounts SET balance = other.balance WHERE FALSE", CamusDBErrorCodes.InvalidInput, "Unknown alias 'other'")]
    [TestCase("UPDATE accounts SET balance = 0 WHERE deltas.account_id = 1", CamusDBErrorCodes.InvalidInput, "Unknown alias 'deltas'")]
    [TestCase("DELETE FROM accounts WHERE id = 77 AND accounts.nope = 1", CamusDBErrorCodes.UnknownColumn, "Unknown column: accounts.nope")]
    [TestCase("DELETE FROM accounts WHERE id = 77 AND other.id = 1", CamusDBErrorCodes.InvalidInput, "Unknown alias 'other'")]
    // Bare names.
    [TestCase("UPDATE accounts SET balance = 0 WHERE nope = 1", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("UPDATE accounts SET balance = 0 WHERE id = 77 AND nope = 1 LIMIT 1", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("UPDATE accounts SET balance = 0 WHERE id = 77 AND nope = 1 RETURNING id", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("UPDATE accounts SET balance = nope WHERE TRUE", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("UPDATE accounts SET balance = nope WHERE FALSE", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("UPDATE accounts SET balance = 0, owner = concat(owner, nope) WHERE FALSE", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("UPDATE accounts SET balance = CASE WHEN TRUE THEN 1 ELSE nope END WHERE id = 1", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("DELETE FROM accounts WHERE nope = 1", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("DELETE FROM accounts WHERE id = 77 AND nope = 1", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("DELETE FROM accounts WHERE id = 77 AND nope = 1 LIMIT 1", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("DELETE FROM accounts WHERE id = 77 AND nope = 1 RETURNING id", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("DELETE FROM accounts WHERE id = 1 OR `nope` IS NULL", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("DELETE FROM accounts WHERE id IN (77, nope)", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    [TestCase("DELETE FROM accounts WHERE id = 77 AND nope IN (SELECT account_id FROM deltas)", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    // A name inside a subquery can be a column of the target, but not a name that neither table has.
    [TestCase("DELETE FROM accounts WHERE id = 77 AND EXISTS (SELECT 1 FROM deltas WHERE account_id = nope)", CamusDBErrorCodes.UnknownColumn, "Unknown column: nope")]
    // With an alias, only the alias qualifies the target.
    [TestCase("UPDATE accounts AS a SET balance = 0 WHERE accounts.id = 2", CamusDBErrorCodes.InvalidInput, "Unknown alias 'accounts'")]
    [TestCase("DELETE FROM accounts AS a WHERE accounts.id = 2", CamusDBErrorCodes.InvalidInput, "Unknown alias 'accounts'")]
    // The table is looked up before its names, as in a SELECT.
    [TestCase("UPDATE missing SET balance = 0 WHERE other.id = 2", CamusDBErrorCodes.TableDoesntExist, "Table 'missing' doesn't exist")]
    [TestCase("DELETE FROM missing WHERE nope = 2", CamusDBErrorCodes.TableDoesntExist, "Table 'missing' doesn't exist")]
    // The column that a SET assigns is a bare name.
    [TestCase("UPDATE accounts SET accounts.balance = 0 WHERE accounts.id = 2", CamusDBErrorCodes.UnknownColumn, "Unknown column 'accounts.balance' in column list")]
    public async Task AnUnknownNameIsRefusedWithAndWithoutRows(string sql, string code, string message)
    {
        Assert.That(await Run(sql), Is.EqualTo($"{code} {message}"));
        Assert.That(await Run(sql, seed: false), Is.EqualTo($"{code} {message}"));
    }

    /// <summary>A write through a view names the view, and the name of the table below it is unknown there.</summary>
    [Test]
    public async Task AWriteThroughAViewIsQualifiedWithTheNameOfTheView()
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new(txnState: tx, database: dbname, sql: "CREATE VIEW open_accounts AS SELECT id, owner, balance FROM accounts WHERE NOT closed", parameters: null));
        await database.Transactions.CommitAsync(tx);

        Assert.That(await Run("UPDATE open_accounts SET balance = open_accounts.balance + 1 WHERE open_accounts.id = 2"),
            Is.EqualTo("1 changed: 1 ana 100, 2 bo 201, 3 cy 300, 4 di 400"));
        Assert.That(await Run("DELETE FROM open_accounts WHERE open_accounts.id = 3"), Does.StartWith("0 changed: "));
        Assert.That(await Run("UPDATE open_accounts SET balance = 0 WHERE accounts.id = 2"),
            Is.EqualTo($"{CamusDBErrorCodes.UnknownColumn} Unknown relation 'accounts' in a write through view 'open_accounts'"));

        // A bare name that the view does not have is refused with the name of the view, also for a column of the table.
        foreach (string sql in new[] { "UPDATE open_accounts SET balance = 0 WHERE closed AND FALSE", "DELETE FROM open_accounts WHERE closed AND FALSE" })
            Assert.That(await Run(sql), Is.EqualTo($"{CamusDBErrorCodes.UnknownColumn} Column 'closed' does not exist in view 'open_accounts'"), sql);
    }
}
