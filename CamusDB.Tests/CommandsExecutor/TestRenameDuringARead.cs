/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A SELECT that is reading its rows when a column gets another name. The statement bound the names of its start, and
/// it must find its values under them until its last row: a row that decodes under the new name would give NULL for a
/// column that has a value, and a row that decodes through a swapped name would give the value of another column.
/// </summary>
[NonParallelizable]
internal sealed class TestRenameDuringARead : BaseTest
{
    private const int Rows = 3000;

    private const string Rename = "ALTER TABLE r RENAME COLUMN v TO renamed";

    private static async Task Ddl(CommandExecutor executor, DatabaseDescriptor database, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, database.Name, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task Insert(CommandExecutor executor, DatabaseDescriptor database, string db, string into, int from, int to, Func<int, string> row)
    {
        StringBuilder values = new();
        for (int i = from; i < to; i++)
            values.Append(i == from ? "" : ",").Append(row(i));

        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, $"INSERT INTO {into} VALUES {values}", null));
        await database.Transactions.CommitAsync(tx);
    }

    /// <summary>
    /// Table <c>r</c> with <c>v = id</c> and <c>w = -1 - id</c>, and table <c>s</c> with <c>k = id</c>. With
    /// <paramref name="twoLayouts"/> the second half of <c>r</c> is stored under a later layout, which a scan meets
    /// only after it read more than one page.
    /// </summary>
    private async Task<(string db, DatabaseDescriptor database, CommandExecutor executor)> CreateFilled(bool twoLayouts)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, "CREATE TABLE r (id INT64 PRIMARY KEY, v INT64 NOT NULL, w INT64 NOT NULL)");
        await Ddl(executor, database, "CREATE INDEX r_v ON r (v)");
        await Ddl(executor, database, "CREATE INDEX r_cover ON r (v) INCLUDE (id)");
        await Ddl(executor, database, "CREATE TABLE s (id INT64 PRIMARY KEY, k INT64 NOT NULL)");
        await Ddl(executor, database, "CREATE INDEX s_k ON s (k)");

        for (int from = 0; from < Rows; from += 500)
        {
            if (from == Rows / 2 && twoLayouts)
                await Ddl(executor, database, "ALTER TABLE r ADD COLUMN later INT64");

            await Insert(executor, database, db, "r (id, v, w)", from, from + 500, i => $"({i}, {i}, {-1 - i})");
            await Insert(executor, database, db, "s (id, k)", from, from + 500, i => $"({i}, {i})");
        }

        return (db, database, executor);
    }

    /// <summary>
    /// Reads <paramref name="sql"/> and runs <paramref name="changes"/> after <paramref name="after"/> rows; 0 is
    /// after the call returned its cursor and before the first row. Every row must hold its <c>id</c> under <c>v</c>.
    /// </summary>
    private static async Task<int> ReadAcross(
        CommandExecutor executor, DatabaseDescriptor database, string sql, int after, params string[] changes)
    {
        KvTransaction reader = await database.Transactions.BeginAsync();
        int seen = 0;
        List<string> wrong = [];

        try
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, database.Name, sql, null));

            if (after == 0)
                await Change();

            await foreach (QueryResultRow row in cursor)
            {
                if (++seen == after)
                    await Change();

                if (!row.Row.TryGetValue("v", out ColumnValue? v) || v.Type != ColumnType.Integer64 || v.LongValue != row.Row["id"].LongValue)
                    wrong.Add($"row {seen}: {string.Join(", ", row.Row)}");
            }
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }

        Assert.That(wrong, Has.Count.Zero, $"{wrong.Count} of {seen} rows are wrong, first {wrong.FirstOrDefault()}");
        return seen;

        async Task Change()
        {
            foreach (string change in changes)
                await Ddl(executor, database, change);
        }
    }

    [Test]
    public async Task Select_GivesEveryValue_WhenAColumnIsRenamedBetweenItsRows(
        [Values(
            "SELECT id, v FROM r",
            "SELECT * FROM r",
            "SELECT id, v FROM r WHERE v >= 0",
            "SELECT id, v FROM r@{FORCE_INDEX=r_v}",
            "SELECT id, v FROM r@{FORCE_INDEX=r_v} WHERE v >= 0",
            "SELECT id, v FROM r@{FORCE_INDEX=r_cover} WHERE v >= 0",
            "SELECT id, v FROM r ORDER BY v",
            "SELECT id, v + 0 AS v FROM r",
            "SELECT s.id AS id, r.v AS v FROM s JOIN r ON r.v = s.k",
            "SELECT r.id AS id, r.v AS v FROM r JOIN s ON s.k = r.v",
            "SELECT s.id AS id, r.v AS v FROM s LEFT JOIN r ON r.v = s.k",
            "SELECT id, k AS v FROM s WHERE EXISTS (SELECT 1 FROM r WHERE r.v = s.k)",
            "SELECT id, k AS v FROM s WHERE k IN (SELECT v FROM r WHERE w < 0)")] string sql,
        [Values(0, 10)] int renameAfter, [Values] bool laterRowsHaveAnotherLayout)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateFilled(laterRowsHaveAnotherLayout);

        Assert.AreEqual(Rows, await ReadAcross(executor, database, sql, renameAfter, Rename));
    }

    /// <summary>The old name goes to another column, so a value under it is no proof that it is the right one.</summary>
    [Test]
    public async Task Select_GivesTheColumnItBound_WhenAnotherColumnTakesTheName(
        [Values(
            "SELECT id, v FROM r",
            "SELECT id, v FROM r WHERE v >= 0",
            "SELECT id, v FROM r@{FORCE_INDEX=r_cover} WHERE v >= 0",
            "SELECT s.id AS id, r.v AS v FROM s JOIN r ON r.v = s.k")] string sql,
        [Values(0, 10)] int renameAfter, [Values] bool laterRowsHaveAnotherLayout)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateFilled(laterRowsHaveAnotherLayout);

        Assert.AreEqual(Rows, await ReadAcross(executor, database, sql, renameAfter, Rename, "ALTER TABLE r RENAME COLUMN w TO v"));
    }

    /// <summary>A table loaded from storage has no past layout in memory, so the decode fetches each one it meets.</summary>
    [Test]
    public async Task Select_GivesEveryValue_WhenTheTableWasLoadedFromStorage([Values(0, 10)] int renameAfter)
    {
        (string db, _, CommandExecutor executor) = await CreateFilled(twoLayouts: true);
        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        DatabaseDescriptor database = await executor.OpenDatabase(db);

        Assert.AreEqual(Rows, await ReadAcross(executor, database, "SELECT id, v FROM r WHERE w < 0", renameAfter, Rename, "ALTER TABLE r RENAME COLUMN w TO v"));
    }

    /// <summary>
    /// The query of a derived table is planned when the first row is read. A rename before that starts the statement
    /// again, as a statement that runs after the rename: it goes on when it does not read the renamed column, and it
    /// fails on the name when it does.
    /// </summary>
    [Test]
    public async Task Select_OfADerivedTable_RunsAfterARenameThatPrecedesItsFirstRow([Values] bool readsTheRenamedColumn)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateFilled(twoLayouts: true);

        if (!readsTheRenamedColumn)
        {
            Assert.AreEqual(Rows, await ReadAcross(
                executor, database, "SELECT id, v FROM (SELECT id, v FROM r) q", 0, "ALTER TABLE r RENAME COLUMN w TO renamed"));
            return;
        }

        CamusDBException unknown = Assert.ThrowsAsync<CamusDBException>(
            () => ReadAcross(executor, database, "SELECT id, v FROM (SELECT id, v FROM r) q", 0, Rename))!;
        Assert.AreEqual(CamusDBErrorCodes.UnknownColumn, unknown.Code, unknown.Message);
    }

    [Test]
    public async Task Select_OfADerivedTable_GivesEveryValue_WhenAColumnIsRenamedBetweenItsRows([Values] bool laterRowsHaveAnotherLayout)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateFilled(laterRowsHaveAnotherLayout);

        Assert.AreEqual(Rows, await ReadAcross(executor, database, "SELECT id, v FROM (SELECT id, v FROM r) q", 10, Rename));
    }

    /// <summary>
    /// A value stored out of line is fetched before the row is decoded, and the fetch selects the columns by name too. A
    /// fetch by the new name leaves the pointer in place, and the decode refuses it with <c>CADB0541</c>.
    /// </summary>
    [Test]
    public async Task Select_GivesEveryLargeValue_WhenItsColumnIsRenamed(
        [Values("SELECT id, body FROM d", "SELECT id, body FROM d WHERE n >= 0", "SELECT id, body FROM d@{FORCE_INDEX=d_n} WHERE n >= 0")] string sql,
        [Values(0, 3)] int renameAfter)
    {
        const int documents = 600;

        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, "CREATE TABLE d (id INT64 PRIMARY KEY, n INT64 NOT NULL, body STRING STORAGE EXTERNAL)");
        await Ddl(executor, database, "CREATE INDEX d_n ON d (n)");

        for (int from = 0; from < documents; from += 100)
        {
            if (from == documents / 2)
                await Ddl(executor, database, "ALTER TABLE d ADD COLUMN later INT64");

            await Insert(executor, database, db, "d (id, n, body)", from, from + 100, i => $"({i}, {i}, '{Body(i)}')");
        }

        KvTransaction reader = await database.Transactions.BeginAsync();
        int seen = 0;

        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, db, sql, null));
        if (renameAfter == 0)
            await Ddl(executor, database, "ALTER TABLE d RENAME COLUMN body TO content");

        await foreach (QueryResultRow row in cursor)
        {
            if (++seen == renameAfter)
                await Ddl(executor, database, "ALTER TABLE d RENAME COLUMN body TO content");

            Assert.AreEqual(Body((int)row.Row["id"].LongValue), row.Row["body"].StrValue, $"row {seen}");
        }

        await database.Transactions.RollbackAsync(reader);
        Assert.AreEqual(documents, seen);

        static string Body(int i) => $"{i:D6}-" + new string((char)('a' + i % 26), 4000);
    }

    /// <summary>
    /// Renames a column back and forth while readers run one SELECT after another. Every SELECT gives each value or
    /// fails with an error that names the cause; none gives a row with a NULL or with the value of the other column.
    /// </summary>
    [Test]
    public async Task ConcurrentSelects_NeverGiveAWrongValue_WhileColumnsSwapTheirNames()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateFilled(twoLayouts: true);

        string[] statements =
        [
            "SELECT id, v FROM r WHERE v >= -5000",
            "SELECT id, v FROM r@{FORCE_INDEX=r_v}",
            "SELECT s.id AS id, r.v AS v FROM s JOIN r ON r.id = s.id",
            "SELECT id, v FROM (SELECT id, v FROM r) q",
        ];

        int complete = 0;
        int refused = 0;
        List<string> wrong = [];
        bool stop = false;

        Task[] readers = [.. statements.Select(sql => Task.Run(() => Read(sql)))];

        for (int i = 0; i < 12; i++)
        {
            await Ddl(executor, database, "ALTER TABLE r RENAME COLUMN v TO x");
            await Ddl(executor, database, "ALTER TABLE r RENAME COLUMN w TO v");
            await Ddl(executor, database, "ALTER TABLE r RENAME COLUMN x TO w");
            await Task.Delay(50);
        }

        Volatile.Write(ref stop, true);
        await Task.WhenAll(readers).WaitAsync(TimeSpan.FromSeconds(60));

        Assert.That(wrong, Has.Count.Zero, wrong.FirstOrDefault());
        Assert.That(complete, Is.GreaterThan(0));
        TestContext.Out.WriteLine($"{complete} complete, {refused} refused");

        async Task Read(string sql)
        {
            while (!Volatile.Read(ref stop))
            {
                KvTransaction reader = await database.Transactions.BeginAsync();
                int seen = 0;
                int direct = 0;

                try
                {
                    (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(reader, db, sql, null));

                    await foreach (QueryResultRow row in cursor)
                    {
                        seen++;
                        long id = row.Row["id"].LongValue;

                        if (row.Row.TryGetValue("v", out ColumnValue? v) && v.Type == ColumnType.Integer64 && (v.LongValue == id || v.LongValue == -1 - id))
                            direct += v.LongValue == id ? 1 : 0;
                        else
                            Wrong($"{sql}: row {seen}: {string.Join(", ", row.Row)}");
                    }

                    // One SELECT reads one column for all its rows, whichever of the two has the name.
                    if (seen != Rows || (direct != 0 && direct != Rows))
                        Wrong($"{sql}: {seen} rows, {direct} of them from the first column");

                    Interlocked.Increment(ref complete);
                }
                catch (CamusDBException refusal) when (refusal.Code is CamusDBErrorCodes.UnknownColumn or CamusDBErrorCodes.TransactionConflict)
                {
                    Interlocked.Increment(ref refused);
                }
                finally
                {
                    await database.Transactions.RollbackIfNotCompletedAsync(reader);
                }
            }
        }

        void Wrong(string message)
        {
            lock (wrong)
                wrong.Add(message);
        }
    }
}
