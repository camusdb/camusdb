/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using Microsoft.Extensions.Logging;
using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A DELETE that matches no row is a normal statement: it returns 0 rows and writes no warning or error
/// to the server log. Operators alert on error lines, so a line for a normal result is a false alert.
/// The tests read the engine's own log through a recording logger, and check the debug line with the
/// deleted count, so a recorder that the delete path does not use cannot make them pass.
/// </summary>
[NonParallelizable]
public sealed class TestDeleteNoMatchLogging : BaseTest
{
    /// <summary>The log entries of the last engine this fixture built.</summary>
    private RecordingLogger? recorder;

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        recorder = new RecordingLogger(logger);
        return new(new CommandValidator(options), new CatalogsManager(logger), recorder, options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
    }

    /// <summary>
    /// Keeps the level and the text of every entry that the engine logs, at every level, and passes each
    /// entry on to the test logger. The console output of a test run keeps only warnings and errors.
    /// </summary>
    private sealed class RecordingLogger(ILogger<ICamusDB> inner) : ILogger<ICamusDB>
    {
        public ConcurrentQueue<(LogLevel Level, string Text)> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => inner.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            Entries.Enqueue((logLevel, formatter(state, exception)));
            inner.Log(logLevel, eventId, state, exception, formatter);
        }
    }

    private static async Task<int> Exec(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql, bool ddl = false)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            int modified = 0;

            if (ddl)
                await executor.ExecuteDDLSQL(new(txnState: tx, database: dbname, sql: sql, parameters: null));
            else
                modified = (await executor.ExecuteNonSQLQuery(new(txnState: tx, database: dbname, sql: sql, parameters: null))).ModifiedRows;

            await database.Transactions.CommitAsync(tx);
            return modified;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<long>> Ids(DatabaseDescriptor database, CommandExecutor executor, string dbname, string table)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, dbname, $"SELECT id FROM {table} ORDER BY id", null));
            List<QueryResultRow> rows = await cursor.ToListAsync();
            return rows.Select(r => r.Row["id"].LongValue).ToList();
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private async Task<(string, DatabaseDescriptor, CommandExecutor)> Seed()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Exec(database, executor, dbname, "CREATE TABLE acct (id INT64 PRIMARY KEY NOT NULL, balance INT64)", ddl: true);
        await Exec(database, executor, dbname, "INSERT INTO acct (id, balance) VALUES (1, 100), (2, 200)");
        return (dbname, database, executor);
    }

    /// <summary>
    /// Asserts that the entries logged since <paramref name="start"/> hold no warning or error, and that
    /// the delete path logged its count of <paramref name="deleted"/> rows.
    /// </summary>
    private void AssertNoWarningAndCountLogged(int start, int deleted)
    {
        (LogLevel Level, string Text)[] entries = recorder!.Entries.Skip(start).ToArray();

        string[] warnings = entries.Where(e => e.Level >= LogLevel.Warning).Select(e => e.Level + ": " + e.Text).ToArray();
        CollectionAssert.IsEmpty(warnings, "The DELETE logged a warning or an error.");

        Assert.IsTrue(
            entries.Any(e => e.Level == LogLevel.Debug && e.Text.StartsWith($"Deleted {deleted} rows,", StringComparison.Ordinal)),
            $"The recorder did not see the delete path's debug line for {deleted} rows.");
    }

    [Test]
    public async Task DeleteByAbsentPrimaryKey_ReturnsZeroRows_AndLogsNoError()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await Seed();

        int start = recorder!.Entries.Count;
        int deleted = await Exec(database, executor, dbname, "DELETE FROM acct WHERE id = 999");

        Assert.AreEqual(0, deleted);
        AssertNoWarningAndCountLogged(start, 0);
        CollectionAssert.AreEqual(new[] { 1L, 2L }, await Ids(database, executor, dbname, "acct"));

        // A DELETE that matches a row after it still deletes the row.
        start = recorder.Entries.Count;
        deleted = await Exec(database, executor, dbname, "DELETE FROM acct WHERE id = 1");

        Assert.AreEqual(1, deleted);
        AssertNoWarningAndCountLogged(start, 1);
        CollectionAssert.AreEqual(new[] { 2L }, await Ids(database, executor, dbname, "acct"));
    }

    [Test]
    public async Task DeleteWithNoMatchInAFullScan_ReturnsZeroRows_AndLogsNoError()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await Seed();

        int start = recorder!.Entries.Count;
        int deleted = await Exec(database, executor, dbname, "DELETE FROM acct WHERE balance = -1");

        Assert.AreEqual(0, deleted);
        AssertNoWarningAndCountLogged(start, 0);
        CollectionAssert.AreEqual(new[] { 1L, 2L }, await Ids(database, executor, dbname, "acct"));
    }

    [Test]
    public async Task DeleteFromAnEmptyTable_ReturnsZeroRows_AndLogsNoError()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Exec(database, executor, dbname, "CREATE TABLE empty1 (id INT64 PRIMARY KEY NOT NULL)", ddl: true);

        int start = recorder!.Entries.Count;
        int deleted = await Exec(database, executor, dbname, "DELETE FROM empty1 WHERE TRUE");

        Assert.AreEqual(0, deleted);
        AssertNoWarningAndCountLogged(start, 0);
        CollectionAssert.IsEmpty(await Ids(database, executor, dbname, "empty1"));
    }

    [Test]
    public async Task TicketDeleteWithNoMatch_ReturnsZeroRows_AndLogsNoError()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await Seed();

        int start = recorder!.Entries.Count;

        KvTransaction tx = await database.Transactions.BeginAsync();
        DeleteResult result;
        try
        {
            result = await executor.Delete(new DeleteTicket(
                txnState: tx,
                databaseName: dbname,
                tableName: "acct",
                where: null,
                filters: new List<QueryFilter> { new("balance", "=", new ColumnValue(ColumnType.Integer64, -1L)) }
            ));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(0, result.DeletedRows);
        AssertNoWarningAndCountLogged(start, 0);
        CollectionAssert.AreEqual(new[] { 1L, 2L }, await Ids(database, executor, dbname, "acct"));
    }
}
