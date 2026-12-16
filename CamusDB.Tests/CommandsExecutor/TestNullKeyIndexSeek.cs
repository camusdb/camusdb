/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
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
/// <c>col IS NULL</c> on a key column of an ordered index seeks the NULL key, as <c>col = v</c> seeks
/// <c>v</c>: it extends the equality prefix, the next key column can take a range, and the index order
/// after it serves an ORDER BY. The schema is a session table: <c>ended</c> is NULL while a session is
/// open, and <c>act</c> is the time of its last activity.
///
/// <para>Each predicate runs on <c>plain</c>, which has a primary key only, and on tables with the same
/// rows and one index. Both must return the same rows. A scan that absorbs a comparison drops it from the
/// filter, so a wrong bound shows here as extra or missing rows.</para>
///
/// <para>A Serializable read-write scan keeps a bounded index scan at any cost, so that mode runs each
/// index. Read Committed lets the table scan compete on cost.</para>
/// </summary>
[NonParallelizable]
public sealed class TestNullKeyIndexSeek : SharedNodeBaseTest
{
    private const int RowCount = 300;

    private const string Columns = "id, ended, act, tries";

    private sealed record ReadMode(string Name, CamusIsolationLevel Level, CamusTransactionMode Mode);

    private static readonly ReadMode ReadCommitted = new("read committed", CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);

    private static readonly ReadMode SerializableReadOnly = new("serializable read-only", CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);

    private static readonly ReadMode SerializableReadWrite = new("serializable read-write", CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

    private static readonly ReadMode[] AllModes = [ReadCommitted, SerializableReadOnly, SerializableReadWrite];

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with { PlanCacheEnabled = true };

    // ── Helpers ──────────────────────────────────────────────────────────────

    private static async Task Ddl(CommandExecutor executor, DatabaseDescriptor database, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: tx, database: database.Name, sql: sql, parameters: null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task Write(CommandExecutor executor, DatabaseDescriptor database, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: tx, database: database.Name, sql: sql, parameters: null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<bool> TryWrite(CommandExecutor executor, DatabaseDescriptor database, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: tx, database: database.Name, sql: sql, parameters: null));
            await database.Transactions.CommitAsync(tx);
            return true;
        }
        catch (CamusDBException)
        {
            return false;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<QueryResultRow>> Query(
        CommandExecutor executor, DatabaseDescriptor database, string sql,
        ReadMode? mode = null, Dictionary<string, ColumnValue>? parameters = null, KvTransaction? tx = null)
    {
        mode ??= SerializableReadWrite;
        bool own = tx is null;
        tx ??= await database.Transactions.BeginAsync(mode.Level, mode.Mode);

        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: tx, database: database.Name, sql: sql, parameters: parameters));
        List<QueryResultRow> rows = await cursor.ToListAsync();

        if (own)
            await database.Transactions.CommitAsync(tx);

        return rows;
    }

    private static async Task<List<(string Node, string Detail)>> Explain(
        CommandExecutor executor, DatabaseDescriptor database, string sql, ReadMode? mode = null, Dictionary<string, ColumnValue>? parameters = null)
    {
        List<QueryResultRow> rows = await Query(executor, database, "EXPLAIN " + sql, mode, parameters);
        return rows.Select(r => (r.Row["node"].StrValue ?? "", r.Row["detail"].StrValue ?? "")).ToList();
    }

    private static string Render(List<(string Node, string Detail)> plan) => string.Join(" | ", plan.Select(p => $"{p.Node} {p.Detail}"));

    private static string Shape(List<(string Node, string Detail)> plan) => string.Join(" | ", plan.Select(p => p.Node));

    private static long[] Ids(List<QueryResultRow> rows) => rows.Select(r => r.Row["id"].LongValue).ToArray();

    private static long[] Sorted(long[] ids)
    {
        Array.Sort(ids);
        return ids;
    }

    /// <summary>
    /// 10 % of the rows have a NULL <c>ended</c>, 10 % have 0, and the rest a value of their own,
    /// negative ones included. <c>act</c> is NULL in every 15th row, so each kind of <c>ended</c> has
    /// rows with and without it.
    /// </summary>
    private static string RowValues()
    {
        StringBuilder values = new();

        for (int i = 1; i <= RowCount; i++)
        {
            string ended = (i % 10) switch { 0 => "NULL", 1 => "0", _ => (i - 150).ToString(CultureInfo.InvariantCulture) };
            string act = i % 15 == 0 || i % 45 == 1 ? "NULL" : (1000 + i * 7 % RowCount).ToString(CultureInfo.InvariantCulture);

            if (values.Length > 0)
                values.Append(", ");

            values.Append(CultureInfo.InvariantCulture, $"({i}, {ended}, {act}, {i % 8})");
        }

        return values.ToString();
    }

    private static async Task CreateTable(CommandExecutor executor, DatabaseDescriptor database, string table, string? index, bool indexFirst = true)
    {
        await Ddl(executor, database, $"CREATE TABLE {table} (id int64 PRIMARY KEY, ended int64, act int64, tries int64)");

        if (index is not null && indexFirst)
            await Ddl(executor, database, $"CREATE {index.Replace("@", table)}");

        await Write(executor, database, $"INSERT INTO {table} ({Columns}) VALUES {RowValues()}");

        if (index is not null && !indexFirst)
            await Ddl(executor, database, $"CREATE {index.Replace("@", table)}");
    }

    // ── Plan shape ───────────────────────────────────────────────────────────

    [Test]
    public async Task IsNull_GetsThePlanOfAnEquality([Values] bool analyze)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateTable(executor, database, "plain", null);
        await CreateTable(executor, database, "sessions", "INDEX ix_ended_act ON @ (ended, act)");

        if (analyze)
            await Query(executor, database, "ANALYZE sessions");

        (string Tail, Dictionary<string, ColumnValue>? Parameters)[] forms =
        [
            ("act < 1200 ORDER BY act LIMIT 10", null),
            ("act < @limit ORDER BY act LIMIT @rows", new() { ["@limit"] = new(ColumnType.Integer64, 1200L), ["@rows"] = new(ColumnType.Integer64, 10L) }),
            ("tries < 5 ORDER BY act, id LIMIT 10", null),
        ];

        Assert.Multiple(async () =>
        {
            foreach (ReadMode mode in AllModes)
            {
                foreach ((string tail, Dictionary<string, ColumnValue>? parameters) in forms)
                {
                    string Statement(string table, string test) => $"SELECT {Columns} FROM {table} WHERE {test} AND {tail}";
                    string note = $"{mode.Name}, {tail}";

                    List<(string Node, string Detail)> nullPlan = await Explain(executor, database, Statement("sessions", "ended IS NULL"), mode, parameters);
                    List<(string Node, string Detail)> zeroPlan = await Explain(executor, database, Statement("sessions", "ended = 0"), mode, parameters);

                    Assert.That(nullPlan.Any(p => p.Node == "index-range-scan" && p.Detail.Contains("ix_ended_act")), Is.True, $"{note}: {Render(nullPlan)}");
                    Assert.That(Shape(nullPlan), Is.EqualTo(Shape(zeroPlan)), $"{note}: {Render(nullPlan)} / {Render(zeroPlan)}");

                    if (!tail.Contains("act, id"))
                        Assert.That(nullPlan.Any(p => p.Node is "sort" or "topk"), Is.False, $"{note}: {Render(nullPlan)}");

                    foreach (string test in new[] { "ended IS NULL", "ended = 0" })
                    {
                        long[] expected = Ids(await Query(executor, database, Statement("plain", test), mode, parameters));
                        Assert.That(expected, Is.Not.Empty, note);

                        // The second run replays the cached plan.
                        for (int run = 0; run < 2; run++)
                            Assert.That(Ids(await Query(executor, database, Statement("sessions", test), mode, parameters)), Is.EqualTo(expected), $"{note}, {test}, run {run}");
                    }
                }
            }
        });
    }

    /// <summary>The scan reads the NULL key only: the LIMIT stops it, and the rows of another key are not read.</summary>
    [Test]
    public async Task IsNull_ReadsOnlyTheEntriesOfTheNullKey()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateTable(executor, database, "sessions", "INDEX ix_ended_act ON @ (ended, act)");

        async Task<long> RowsRead(string sql)
        {
            List<QueryResultRow> plan = await Query(executor, database, "EXPLAIN (ANALYZE) " + sql, ReadCommitted);
            return plan.Single(r => r.Row["node"].StrValue == "index-range-scan").Row["rows_read"].LongValue;
        }

        Assert.That(await RowsRead($"SELECT {Columns} FROM sessions WHERE ended IS NULL"), Is.EqualTo(RowCount / 10));
        Assert.That(await RowsRead($"SELECT {Columns} FROM sessions WHERE ended IS NULL AND act > 0 ORDER BY act LIMIT 5"), Is.EqualTo(5));
    }

    [Test]
    public async Task CachedPlan_BindsTheValuesOfEachExecution()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateTable(executor, database, "plain", null);
        await CreateTable(executor, database, "sessions", "INDEX ix_ended_act ON @ (ended, act)");

        const string Tail = "WHERE ended IS NULL AND act < @limit ORDER BY act LIMIT 50";
        long hits = executor.PlanCache.Hits;

        foreach (long limit in new[] { 1050L, 1290L, 900L, 1120L })
        {
            Dictionary<string, ColumnValue> parameters = new() { ["@limit"] = new(ColumnType.Integer64, limit) };
            long[] expected = Ids(await Query(executor, database, $"SELECT id FROM plain {Tail}", ReadCommitted, parameters));
            Assert.That(Ids(await Query(executor, database, $"SELECT id FROM sessions {Tail}", ReadCommitted, parameters)), Is.EqualTo(expected), $"act < {limit}");
        }

        Assert.That(executor.PlanCache.Hits, Is.GreaterThanOrEqualTo(hits + 3), "the later executions replay the decision of the first");
        Assert.That(Shape(await Explain(executor, database, $"SELECT id FROM sessions {Tail}", ReadCommitted, new() { ["@limit"] = new(ColumnType.Integer64, 1050L) })),
            Does.Contain("index-range-scan"));
    }

    /// <summary>The count of NULL rows that ANALYZE keeps prices the test: a common NULL scans the table, a rare one seeks.</summary>
    [Test]
    public async Task Analyze_PricesTheNullKeyByItsShare()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, "CREATE TABLE t (id int64 PRIMARY KEY, common int64, rare int64)");
        await Ddl(executor, database, "CREATE INDEX ix_common ON t (common)");
        await Ddl(executor, database, "CREATE INDEX ix_rare ON t (rare)");

        // "common" is NULL in 90 % of the rows and "rare" in 1 %; each has 20 distinct values, so a price by
        // distinct count would be the same for both.
        IEnumerable<string> values = Enumerable.Range(1, RowCount).Select(i =>
            $"({i}, {(i % 10 == 0 ? (i / 10 % 20).ToString(CultureInfo.InvariantCulture) : "NULL")}, {(i % 100 == 0 ? "NULL" : (i % 20).ToString(CultureInfo.InvariantCulture))})");
        await Write(executor, database, $"INSERT INTO t (id, common, rare) VALUES {string.Join(", ", values)}");
        await Query(executor, database, "ANALYZE t");

        Assert.That(Shape(await Explain(executor, database, "SELECT id, common, rare FROM t WHERE common IS NULL", ReadCommitted)), Does.Contain("table-scan"));
        Assert.That(Shape(await Explain(executor, database, "SELECT id, common, rare FROM t WHERE rare IS NULL", ReadCommitted)), Does.Contain("index-range-scan"));

        Assert.That(await Query(executor, database, "SELECT id FROM t WHERE common IS NULL", ReadCommitted), Has.Count.EqualTo(RowCount * 9 / 10));
        Assert.That(await Query(executor, database, "SELECT id FROM t WHERE rare IS NULL", ReadCommitted), Has.Count.EqualTo(RowCount / 100));
    }

    // ── Same rows as the table scan ──────────────────────────────────────────

    private static readonly string[] Predicates =
    [
        "ended IS NULL",
        "ended IS NULL AND act < 1150",
        "ended IS NULL AND act <= 1150",
        "ended IS NULL AND act > 1150",
        "ended IS NULL AND act >= 1150",
        "ended IS NULL AND act BETWEEN 1050 AND 1200",
        "ended IS NULL AND act > 1050 AND act < 1200",
        "ended IS NULL AND act = 1070",
        "ended IS NULL AND act <> 1070",
        "ended IS NULL AND act IS NULL",
        "ended IS NULL AND act IS NOT NULL",
        "ended IS NULL AND act IN (1070, 1140, 5)",
        "ended IS NULL AND id < 100",
        "ended IS NULL AND tries < 5",
        "ended = 0 AND act IS NULL",
        "ended = 0 AND act < 1150",
        "act IS NULL",
        "act IS NULL AND ended > 0",
        "act IS NULL AND ended < 0",
        "act IS NULL AND ended IN (0, 5)",
        "ended > 0",
        "ended < 0",
        "ended <= 0 AND act > 1100",
        "ended IS NOT NULL",
        "ended IS NULL OR ended = 0",
        "NOT (ended IS NULL)",
        "ended = NULL",
        // Contradictions: the seek takes one of the two tests, and the filter must keep the other.
        "ended IS NULL AND ended = 0",
        "ended = 0 AND ended IS NULL",
        "ended IS NULL AND ended IS NOT NULL",
        "ended IS NULL AND ended < 5",
        "ended IS NULL AND ended >= -9223372036854775807",
        "ended IS NULL AND ended <= 9223372036854775807",
        "ended IS NULL AND ended IN (0, 5)",
        "ended IS NULL AND act IS NULL AND act <= 9223372036854775807",
    ];

    [TestCase("INDEX ix_@ ON @ (ended)")]
    [TestCase("INDEX ix_@ ON @ (ended DESC)")]
    [TestCase("INDEX ix_@ ON @ (ended, act)")]
    [TestCase("INDEX ix_@ ON @ (ended DESC, act)")]
    [TestCase("INDEX ix_@ ON @ (ended, act DESC)")]
    [TestCase("INDEX ix_@ ON @ (ended DESC, act DESC)")]
    [TestCase("INDEX ix_@ ON @ (act, ended)")]
    [TestCase("UNIQUE INDEX ix_@ ON @ (ended, act, id)")]
    [TestCase("UNIQUE INDEX ix_@ ON @ (id, ended)")]
    public async Task EachPredicate_ReturnsTheRowsOfTheTableScan(string index)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateTable(executor, database, "plain", null);
        await CreateTable(executor, database, "written", index);
        await CreateTable(executor, database, "backfilled", index, indexFirst: false);
        await CreateTable(executor, database, "analyzed", index);
        await Query(executor, database, "ANALYZE analyzed");

        List<string> failures = [];

        foreach (string predicate in Predicates)
        {
            foreach (string order in new[] { "", " ORDER BY act, id LIMIT 7", " ORDER BY act DESC, id LIMIT 7" })
            {
                foreach (string projection in new[] { Columns, "id, ended, act" })
                {
                    foreach (ReadMode mode in new[] { ReadCommitted, SerializableReadWrite })
                    {
                        string Statement(string table) => $"SELECT {projection} FROM {table} WHERE {predicate}{order}";

                        long[] expected = Ids(await Query(executor, database, Statement("plain"), mode));

                        foreach (string table in new[] { "written", "backfilled", "analyzed" })
                        {
                            long[] actual = Ids(await Query(executor, database, Statement(table), mode));

                            if (order.Length == 0 ? !Sorted(actual).SequenceEqual(Sorted(expected)) : !actual.SequenceEqual(expected))
                                failures.Add($"{mode.Name}: {Statement(table)}: {actual.Length} rows, expected {expected.Length}: {Render(await Explain(executor, database, Statement(table), mode))}");
                        }
                    }
                }
            }
        }

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    /// <summary>A unique index has no entry for a key that holds a NULL, so no plan reads one for it.</summary>
    [TestCase("ended IS NULL")]
    [TestCase("ended IS NULL AND act = 1070")]
    [TestCase("ended IS NULL AND act > 1000")]
    [TestCase("ended IS NULL AND act IN (1070, 1140)")]
    [TestCase("ended = 0 AND act IS NULL")]
    public async Task UniqueIndex_IsNotReadForANullKey(string predicate)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, "CREATE TABLE t (id int64 PRIMARY KEY, ended int64, act int64)");
        await Ddl(executor, database, "CREATE UNIQUE INDEX uq ON t (ended, act)");
        await Write(executor, database, "INSERT INTO t (id, ended, act) VALUES (1, NULL, 1070), (2, NULL, 1070), (3, NULL, NULL), (4, 0, NULL), (5, 0, NULL), (6, 0, 1070)");

        string sql = $"SELECT id FROM t WHERE {predicate}";
        List<(string Node, string Detail)> plan = await Explain(executor, database, sql);

        Assert.That(plan.Any(p => p.Detail.Contains("index=uq")), Is.False, Render(plan));
        Assert.That(Sorted(Ids(await Query(executor, database, sql))), Is.EqualTo(predicate switch
        {
            "ended IS NULL" => new long[] { 1, 2, 3 },
            "ended = 0 AND act IS NULL" => [4, 5],
            _ => [1, 2],
        }));
    }

    /// <summary>The smallest value of a type must not be read as the NULL key, nor the reverse.</summary>
    [TestCase("int64", "0", "-1", "-9223372036854775807")]
    [TestCase("float64", "0.0", "-1.5", "-1000000.0")]
    [TestCase("bool", "false", "true", "false")]
    [TestCase("string", "''", "'a'", "'NULL'")]
    [TestCase("uuid", "CAST('00000000-0000-0000-0000-000000000000' AS UUID)", "CAST('00000000-0000-7000-8000-000000000001' AS UUID)", "CAST('ffffffff-ffff-ffff-ffff-ffffffffffff' AS UUID)")]
    [TestCase("datetime", "CAST('1970-01-01 00:00:00' AS DATETIME)", "CAST('2024-01-01 00:00:00' AS DATETIME)", "CAST('1969-01-01 00:00:00' AS DATETIME)")]
    [TestCase("date", "CAST('1970-01-01' AS DATE)", "CAST('2024-01-01' AS DATE)", "CAST('1969-01-01' AS DATE)")]
    [TestCase("numeric", "0", "-1", "12.5")]
    public async Task EachKeyType_SeeksTheNullKeyOnly(string type, string first, string second, string third)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        // A string key column cannot be descending.
        foreach (string direction in type == "string" ? new[] { "ASC" } : ["ASC", "DESC"])
        {
            string table = "t_" + direction.ToLowerInvariant();
            await Ddl(executor, database, $"CREATE TABLE {table} (id int64 PRIMARY KEY, k {type}, n int64)");
            await Ddl(executor, database, $"CREATE INDEX ix_{table} ON {table} (k {direction}, n)");
            await Write(executor, database,
                $"INSERT INTO {table} (id, k, n) VALUES (1, NULL, 1), (2, {first}, 1), (3, {second}, 1), (4, {third}, 1), (5, NULL, 2), (6, NULL, NULL)");

            foreach ((string predicate, long[] expected) in new[]
            {
                ("k IS NULL", new long[] { 1, 5, 6 }),
                ("k IS NULL AND n = 1", [1]),
                ("k IS NULL AND n > 1", [5]),
                ("k IS NULL AND n <= 1", [1]),
                ("k IS NULL AND n IS NULL", [6]),
            })
            {
                string sql = $"SELECT id FROM {table} WHERE {predicate}";
                List<(string Node, string Detail)> plan = await Explain(executor, database, sql);

                Assert.That(plan.Any(p => p.Node == "index-range-scan"), Is.True, $"{sql}: {Render(plan)}");
                Assert.That(Sorted(Ids(await Query(executor, database, sql))), Is.EqualTo(expected), sql);
            }
        }
    }

    [Test]
    public async Task ExpressionIndex_SeeksTheNullKey()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, "CREATE TABLE t (id int64 PRIMARY KEY, name string, n int64)");
        await Ddl(executor, database, "CREATE INDEX ix_lower ON t (lower(name), n)");
        await Write(executor, database, "INSERT INTO t (id, name, n) VALUES (1, NULL, 5), (2, 'A', 5), (3, NULL, 9), (4, '', 5), (5, NULL, NULL)");

        foreach ((string predicate, long[] expected) in new[]
        {
            ("lower(name) IS NULL", new long[] { 1, 3, 5 }),
            ("lower(name) IS NULL AND n < 9", [1]),
            ("lower(name) IS NULL AND lower(name) = 'a'", []),
        })
        {
            string sql = $"SELECT id FROM t WHERE {predicate}";
            List<(string Node, string Detail)> plan = await Explain(executor, database, sql);

            Assert.That(plan.Any(p => p.Node == "index-range-scan" && p.Detail.Contains("ix_lower")), Is.True, $"{sql}: {Render(plan)}");
            Assert.That(Sorted(Ids(await Query(executor, database, sql))), Is.EqualTo(expected), sql);
        }
    }

    /// <summary>A column added after the rows were written has no stored cell: the rows read as NULL, and the index must hold them.</summary>
    [Test]
    public async Task ColumnAddedLater_RowsWithoutACellAreFound()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(executor, database, "CREATE TABLE t (id int64 PRIMARY KEY)");
        await Write(executor, database, "INSERT INTO t (id) VALUES (1), (2), (3)");
        await Ddl(executor, database, "ALTER TABLE t ADD COLUMN k int64");
        await Ddl(executor, database, "CREATE INDEX ix_k ON t (k)");
        await Write(executor, database, "INSERT INTO t (id, k) VALUES (4, 1), (5, NULL)");

        const string Sql = "SELECT id FROM t WHERE k IS NULL";
        Assert.That(Shape(await Explain(executor, database, Sql)), Does.Contain("index-range-scan"));
        Assert.That(Sorted(Ids(await Query(executor, database, Sql))), Is.EqualTo(new long[] { 1, 2, 3, 5 }));
    }

    // ── Joins, writes, branches and locks ────────────────────────────────────

    [Test]
    public async Task Joins_ReturnTheRowsOfTheTableScan([Values] bool analyze)
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateTable(executor, database, "plain", null);
        await CreateTable(executor, database, "sessions", "INDEX ix_ended_act ON @ (ended, act)");
        await Ddl(executor, database, "CREATE TABLE users (uid int64 PRIMARY KEY, sid int64)");
        await Write(executor, database, $"INSERT INTO users (uid, sid) VALUES {string.Join(", ", Enumerable.Range(1, 120).Select(i => $"({i}, {i * 5})"))}");

        if (analyze)
        {
            await Query(executor, database, "ANALYZE sessions");
            await Query(executor, database, "ANALYZE users");
        }

        foreach (string tail in new[]
        {
            "INNER JOIN @ s ON s.id = u.sid WHERE s.ended IS NULL",
            "INNER JOIN @ s ON s.id = u.sid WHERE s.ended IS NULL AND s.act < 1200",
            // The test is on the padded row, so it also keeps the users with no session.
            "LEFT JOIN @ s ON s.id = u.sid WHERE s.ended IS NULL",
            "LEFT JOIN @ s ON s.id = u.sid WHERE s.id IS NULL",
            "LEFT JOIN @ s ON s.id = u.sid AND s.ended IS NULL",
            "LEFT JOIN @ s ON s.id = u.sid AND s.ended IS NULL AND s.act > 1100 WHERE s.act IS NULL",
        })
        {
            foreach (ReadMode mode in new[] { ReadCommitted, SerializableReadWrite })
            {
                async Task<string[]> Rows(string table) =>
                    (await Query(executor, database, $"SELECT u.uid, s.id, s.act FROM users u {tail.Replace("@", table)} ORDER BY u.uid", mode))
                    .Select(r => string.Join(",", r.Row.Values.Select(v => v.Type == ColumnType.Null ? "NULL" : v.LongValue.ToString(CultureInfo.InvariantCulture))))
                    .ToArray();

                string[] expected = await Rows("plain");
                Assert.That(expected, Is.Not.Empty, tail);
                Assert.That(await Rows("sessions"), Is.EqualTo(expected), $"{mode.Name}: {tail}");
            }
        }
    }

    [Test]
    public async Task UpdateAndDelete_LocateTheNullRows()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        foreach ((string table, string? index) in new[] { ("plain", null), ("sessions", "INDEX ix_ended_act ON @ (ended, act)") })
        {
            await CreateTable(executor, database, table, index);
            // Each statement moves rows out of, or into, the key range it reads.
            await Write(executor, database, $"UPDATE {table} SET ended = 7777 WHERE ended IS NULL AND act < 1100");
            await Write(executor, database, $"UPDATE {table} SET act = NULL WHERE ended IS NULL AND act > 1250");
            await Write(executor, database, $"UPDATE {table} SET ended = NULL WHERE ended = 0 AND act IS NULL");
            await Write(executor, database, $"DELETE FROM {table} WHERE ended IS NULL AND act IS NULL AND id < 150");
        }

        foreach (string where in new[] { "", " WHERE ended IS NULL", " WHERE ended = 7777", " WHERE ended IS NULL AND act IS NULL" })
        {
            long[] expected = Sorted(Ids(await Query(executor, database, "SELECT id FROM plain" + where)));
            Assert.That(expected, Is.Not.Empty);
            Assert.That(Sorted(Ids(await Query(executor, database, "SELECT id FROM sessions" + where))), Is.EqualTo(expected), where);
        }
    }

    [Test]
    public async Task Branch_SeeksTheNullKeyOfEachLevel()
    {
        // BRANCH FROM names the root in SQL, so its name must start with a letter.
        string rootName = "nk_" + Guid.NewGuid().ToString("n");
        CommandExecutor executor = CreateCommandExecutor();
        DatabaseDescriptor root = await executor.CreateDatabase(new CreateDatabaseTicket(rootName, ifNotExists: false));
        TrackDatabase(rootName, executor);
        await Ddl(executor, root, "CREATE TABLE t (id int64 PRIMARY KEY, k int64, n int64)");
        await Ddl(executor, root, "CREATE INDEX ix_k ON t (k, n)");
        await Write(executor, root, "INSERT INTO t (id, k, n) VALUES (1, NULL, 1), (2, 0, 1), (3, NULL, NULL), (4, NULL, 9)");

        string branchName = "nkb_" + Guid.NewGuid().ToString("n");
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: rootName,
            sql: $"CREATE DATABASE {branchName} BRANCH FROM {rootName}", parameters: null));
        TrackDatabase(branchName, executor);
        DatabaseDescriptor branch = await executor.OpenDatabase(branchName);

        const string AllNull = "SELECT id FROM t WHERE k IS NULL", Bounded = "SELECT id FROM t WHERE k IS NULL AND n < 9";
        Assert.That(Shape(await Explain(executor, branch, AllNull)), Does.Contain("index-range-scan"));
        Assert.That(Sorted(Ids(await Query(executor, branch, AllNull))), Is.EqualTo(new long[] { 1, 3, 4 }));
        Assert.That(Sorted(Ids(await Query(executor, branch, Bounded))), Is.EqualTo(new long[] { 1 }));

        await Write(executor, branch, "UPDATE t SET k = 5 WHERE id = 1");
        await Write(executor, branch, "UPDATE t SET k = NULL WHERE id = 2");
        await Write(executor, branch, "DELETE FROM t WHERE id = 4");

        Assert.That(Sorted(Ids(await Query(executor, branch, AllNull))), Is.EqualTo(new long[] { 2, 3 }));
        Assert.That(Sorted(Ids(await Query(executor, branch, Bounded))), Is.EqualTo(new long[] { 2 }));
        Assert.That(Sorted(Ids(await Query(executor, root, AllNull))), Is.EqualTo(new long[] { 1, 3, 4 }), "the parent does not see the branch writes");
    }

    /// <summary>A Serializable read of the NULL key locks that key: a new NULL row is a phantom, and a row with a value is not.</summary>
    [Test]
    public async Task SerializableRead_LocksTheNullKeyOnly()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await CreateTable(executor, database, "sessions", "INDEX ix_ended_act ON @ (ended, act)");

        const string Read = "SELECT id FROM sessions WHERE ended IS NULL";
        KvTransaction reader = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

        try
        {
            long[] before = Ids(await Query(executor, database, Read, tx: reader));
            Assert.That(before, Has.Length.EqualTo(RowCount / 10));

            Assert.That(await TryWrite(executor, database, $"INSERT INTO sessions ({Columns}) VALUES (9001, 5, 1, 1)"), Is.True, "a row with a value");
            Assert.That(await TryWrite(executor, database, $"INSERT INTO sessions ({Columns}) VALUES (9002, NULL, 1, 1)"), Is.False, "a new NULL row");
            Assert.That(Ids(await Query(executor, database, Read, tx: reader)), Is.EqualTo(before), "the read repeats");
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }
    }
}
