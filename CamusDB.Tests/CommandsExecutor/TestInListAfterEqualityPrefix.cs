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

using Kahuna.Shared.KeyValue;
using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>column IN (...)</c> on a key column after the key columns that equalities fix: the statement
/// <c>studio_id = ? AND id IN (…)</c> over <c>PRIMARY KEY (studio_id, id)</c> that an ORM sends for
/// <c>ids.Contains(row.Id)</c>. Each list value seeks the key <c>(studio_id, value)</c>. When that is
/// the whole key of a unique index, each value is one point lookup, and the scan reads one row for
/// each value that exists. An OR of full-key equalities that differ in one column,
/// <c>(studio_id = ? AND id = ?) OR (studio_id = ? AND id = ?)</c>, is the same list.
///
/// <para>The table holds one large studio (400 rows) and eight small ones (5 rows each). The
/// equality on the large studio keeps most of the table, as in production, where one studio held
/// every row. A scan of that prefix costs as much as the table scan.</para>
///
/// <para>Plan checks run in each read mode. Read Committed and Serializable read-only take no
/// predicate lock, so the table scan competes on cost. A Serializable read-write scan holds
/// predicate locks and keeps a bounded scan at any cost.</para>
/// </summary>
[TestFixture(KeyValueTransactionLocking.Pessimistic)]
[TestFixture(KeyValueTransactionLocking.Optimistic)]
public sealed class TestInListAfterEqualityPrefix : SharedNodeBaseTest
{
    private const int LargeStudioRows = 400;

    private const int SmallStudios = 8;

    private const int SmallStudioRows = 5;

    private const long BaseTime = 1_700_000_000;

    private const string OrderedIndex = "ix_audit_ordered";

    private const string CodeIndex = "ux_audit_code";

    private const string ActorIndex = "ix_audit_actor";

    private const string AllColumns = "studio_id, id, code, actor_id, created_at, note";

    private static readonly Guid LargeStudio = Guid.Parse("019fee67-1234-7000-8000-00000000abcd");

    private static readonly Guid AbsentStudio = Guid.Parse("019fee67-1234-7000-8000-0000000fffff");

    private static readonly Guid AbsentId = RowGuid(999_999);

    private sealed record Row(Guid StudioId, Guid Id, string Code, long ActorId, long CreatedAt);

    private sealed record ReadMode(string Name, CamusIsolationLevel Level, CamusTransactionMode Mode);

    private static readonly ReadMode ReadCommitted = new("read committed", CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);

    private static readonly ReadMode SerializableReadOnly = new("serializable read-only", CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);

    private static readonly ReadMode SerializableReadWrite = new("serializable read-write", CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

    private static readonly ReadMode[] AllModes = { ReadCommitted, SerializableReadOnly, SerializableReadWrite };

    private readonly KeyValueTransactionLocking locking;

    public TestInListAfterEqualityPrefix(KeyValueTransactionLocking locking) => this.locking = locking;

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults)
        => defaults with { DefaultTransactionLocking = locking };

    private static Guid RowGuid(int i) =>
        Guid.Parse(string.Create(CultureInfo.InvariantCulture, $"00000000-0000-7000-8000-{i:x12}"));

    private static Guid SmallStudio(int s) =>
        Guid.Parse(string.Create(CultureInfo.InvariantCulture, $"019fee67-1234-7000-9000-{s:x12}"));

    /// <summary>A uuid literal, as the planner sees a constant the client wrote into the SQL.</summary>
    private static string Lit(Guid value) => $"CAST('{value}' AS UUID)";

    /// <summary>
    /// A uuid as a string literal, for an IN list: the list grammar takes literals and parameters
    /// only, and the analyzer coerces a string item to the uuid key of the column.
    /// </summary>
    private static string Item(Guid value) => $"'{value}'";

    private static ColumnValue Uuid(Guid value) => ColumnValue.FromUuid(value);

    private static List<Row> BuildRows(bool smallStudios)
    {
        List<Row> rows = new(LargeStudioRows + SmallStudios * SmallStudioRows);

        for (int i = 0; i < LargeStudioRows; i++)
            rows.Add(new Row(LargeStudio, RowGuid(i + 1), string.Create(CultureInfo.InvariantCulture, $"c{i:D4}"), i % 7, BaseTime + i / 2));

        for (int s = 0; smallStudios && s < SmallStudios; s++)
        {
            for (int j = 0; j < SmallStudioRows; j++)
            {
                int n = 10_000 + s * 100 + j;
                rows.Add(new Row(SmallStudio(s), RowGuid(n), string.Create(CultureInfo.InvariantCulture, $"c{j:D4}"), j % 7, BaseTime + j));
            }
        }

        return rows;
    }

    private static async Task ExecDdl(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: null);
        await executor.ExecuteDDLSQL(ticket);
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task ExecNonQuery(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: null);
        _ = await executor.ExecuteNonSQLQuery(ticket);
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> ExecQuery(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql,
        Dictionary<string, ColumnValue>? parameters = null, ReadMode? mode = null, KvTransaction? tx = null)
    {
        mode ??= ReadCommitted;

        KvTransaction own = tx ?? await database.Transactions.BeginAsync(mode.Level, mode.Mode);
        try
        {
            ExecuteSQLTicket ticket = new(txnState: own, database: dbname, sql: sql, parameters: parameters);
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
            List<QueryResultRow> rows = await cursor.ToListAsync();
            if (tx is null)
                await database.Transactions.CommitAsync(own);
            return rows;
        }
        finally
        {
            if (tx is null)
                await database.Transactions.RollbackIfNotCompletedAsync(own);
        }
    }

    /// <summary>True when the statement commits; false when a lock of another transaction refuses it.</summary>
    private static async Task<bool> TryWrite(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction writer = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(writer, dbname, sql, null));
            await database.Transactions.CommitAsync(writer);
            return true;
        }
        catch (CamusDBException)
        {
            return false;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(writer);
        }
    }

    /// <summary>
    /// Creates <c>audit</c> with the rows of <see cref="BuildRows"/>: the composite primary key, an
    /// index that gives <c>ORDER BY created_at DESC, id DESC</c> after the studio, a unique index on
    /// <c>(studio_id, code)</c>, and a non-unique index on <c>(studio_id, actor_id)</c>. Without the
    /// small studios the table holds the large studio only, as in production.
    /// </summary>
    private async Task<(string, DatabaseDescriptor, CommandExecutor, List<Row>)> CreateAudit(bool analyze, bool smallStudios = true)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        List<Row> rows = BuildRows(smallStudios);

        await ExecDdl(executor, database, dbname,
            "CREATE TABLE audit (studio_id uuid NOT NULL, id uuid NOT NULL, code string NOT NULL, actor_id int64 NOT NULL, " +
            "created_at int64 NOT NULL, note string, PRIMARY KEY (studio_id, id))");

        StringBuilder values = new();
        foreach (Row row in rows)
        {
            if (values.Length > 0)
                values.Append(", ");

            values.Append(string.Create(CultureInfo.InvariantCulture,
                $"({Lit(row.StudioId)}, {Lit(row.Id)}, '{row.Code}', {row.ActorId}, {row.CreatedAt}, 'note')"));
        }

        await ExecNonQuery(executor, database, dbname, $"INSERT INTO audit ({AllColumns}) VALUES {values}");

        await ExecDdl(executor, database, dbname, $"CREATE INDEX {OrderedIndex} ON audit (studio_id ASC, created_at DESC, id DESC)");
        await ExecDdl(executor, database, dbname, $"CREATE UNIQUE INDEX {CodeIndex} ON audit (studio_id, code)");
        await ExecDdl(executor, database, dbname, $"CREATE INDEX {ActorIndex} ON audit (studio_id, actor_id)");

        if (analyze)
            _ = await ExecQuery(executor, database, dbname, "ANALYZE audit");

        return (dbname, database, executor, rows);
    }

    /// <summary>The (node, detail, rows_read) rows of EXPLAIN ANALYZE for the statement.</summary>
    private static async Task<List<(string Node, string Detail, long? RowsRead)>> Explain(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string query,
        Dictionary<string, ColumnValue>? parameters, ReadMode mode)
    {
        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, "EXPLAIN (ANALYZE) " + query, parameters, mode);

        return rows.Select(r => (
                r.Row.TryGetValue("node", out ColumnValue? node) ? node.StrValue ?? "" : "",
                r.Row.TryGetValue("detail", out ColumnValue? detail) ? detail.StrValue ?? "" : "",
                r.Row.TryGetValue("rows_read", out ColumnValue? read) && read.Type == ColumnType.Integer64 ? (long?)read.LongValue : null))
            .ToList();
    }

    private static string Render(List<(string Node, string Detail, long? RowsRead)> plan) =>
        string.Join(" | ", plan.Select(p => $"{p.Node} {p.Detail} rows_read={p.RowsRead}"));

    private static Guid[] Ids(List<QueryResultRow> rows) => rows.Select(r => r.Row["id"].ToGuid()).ToArray();

    private static string[] Sorted(IEnumerable<Guid> ids) => ids.Select(g => g.ToString()).OrderBy(s => s, StringComparer.Ordinal).ToArray();

    /// <summary>
    /// Runs the statement in <paramref name="modes"/> and checks the rows and the IN-list scan: its
    /// index, its prefix length, its value count, and the rows it read. Collects every failure.
    /// </summary>
    private static async Task CheckListScan(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, List<string> failures, string note,
        string where, Dictionary<string, ColumnValue>? parameters, IEnumerable<ReadMode> modes,
        Guid[] expected, string index, int prefix, int values, long rowsRead)
    {
        string query = $"SELECT {AllColumns} FROM audit WHERE {where}";

        foreach (ReadMode mode in modes)
        {
            string label = $"{note}, {mode.Name}";

            Guid[] ids = Ids(await ExecQuery(executor, database, dbname, query, parameters, mode));
            if (!Sorted(ids).SequenceEqual(Sorted(expected)))
                failures.Add($"{label}: returned {ids.Length} rows, expected {expected.Length}");

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, parameters, mode);
            int scan = plan.FindIndex(p => p.Node == "index-in-list");

            string prefixText = prefix > 0 ? $", prefix={prefix}," : "";
            if (scan < 0)
                failures.Add($"{label}: no IN-list scan: {Render(plan)}");
            else if (!plan[scan].Detail.Contains($"index={index}", StringComparison.Ordinal)
                     || (prefix > 0 && !plan[scan].Detail.Contains(prefixText, StringComparison.Ordinal))
                     || (prefix == 0 && plan[scan].Detail.Contains("prefix=", StringComparison.Ordinal))
                     || !plan[scan].Detail.Contains($"values={values}", StringComparison.Ordinal))
                failures.Add($"{label}: wrong IN-list scan, expected index={index} prefix={prefix} values={values}: {Render(plan)}");
            else if (plan[scan].RowsRead != rowsRead)
                failures.Add($"{label}: the scan read {plan[scan].RowsRead} rows, expected {rowsRead}: {Render(plan)}");

            if (plan.Any(p => p.Node is "table-scan" or "index-range-scan"))
                failures.Add($"{label}: the plan also scans: {Render(plan)}");
        }
    }

    // ── A list on a later key column ─────────────────────────────────────────

    [TestCase(false)]
    [TestCase(true)]
    public async Task ListOnALaterKeyColumnTakesPointLookups(bool analyze)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, _) = await CreateAudit(analyze);

        Guid[] present = { RowGuid(4), RowGuid(150), RowGuid(301) };
        Guid s = LargeStudio;

        Dictionary<string, ColumnValue> parameters = new()
        {
            ["@s"] = Uuid(s),
            ["@a"] = Uuid(present[0]),
            ["@b"] = Uuid(present[1]),
            ["@c"] = Uuid(present[2]),
            ["@d"] = Uuid(AbsentId),
        };

        // String parameters for the uuid columns: the analyzer coerces them to uuid keys.
        Dictionary<string, ColumnValue> stringParameters = parameters.ToDictionary(
            p => p.Key, p => new ColumnValue(ColumnType.String, p.Value.ToGuid().ToString()));

        string list = $"{Item(present[0])}, {Item(present[1])}, {Item(present[2])}, {Item(AbsentId)}";

        (string Note, string Where, Dictionary<string, ColumnValue>? Parameters)[] forms =
        {
            ("literal list", $"studio_id = {Lit(s)} AND id IN ({list})", null),
            ("list before the equality", $"id IN ({list}) AND studio_id = {Lit(s)}", null),
            ("parameter list", "studio_id = @s AND id IN (@a, @b, @c, @d)", parameters),
            ("string parameter list", "studio_id = @s AND id IN (@a, @b, @c, @d)", stringParameters),
            ("OR of full keys",
                $"(studio_id = {Lit(s)} AND id = {Lit(present[0])}) OR (studio_id = {Lit(s)} AND id = {Lit(present[1])}) " +
                $"OR (id = {Lit(present[2])} AND studio_id = {Lit(s)}) OR (studio_id = {Lit(s)} AND id = {Lit(AbsentId)})", null),
            ("OR of full keys with parameters",
                "(studio_id = @s AND id = @a) OR (studio_id = @s AND id = @b) OR (studio_id = @s AND id = @c) OR (studio_id = @s AND id = @d)",
                parameters),
        };

        List<string> failures = new();

        foreach ((string note, string where, Dictionary<string, ColumnValue>? formParameters) in forms)
            await CheckListScan(executor, database, dbname, failures, $"analyze={analyze}, {note}", where, formParameters, AllModes,
                present, CamusDBConstants.PrimaryKeyInternalName, prefix: 1, values: 4, rowsRead: present.Length);

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    /// <summary>An equality on each key column is one point lookup, with no IN list.</summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task EqualityOnEachKeyColumnIsAnIndexLookup(bool analyze)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, _) = await CreateAudit(analyze);

        string query = $"SELECT {AllColumns} FROM audit WHERE studio_id = {Lit(LargeStudio)} AND id = {Lit(RowGuid(150))}";

        foreach (ReadMode mode in AllModes)
        {
            Assert.That(Ids(await ExecQuery(executor, database, dbname, query, null, mode)), Is.EqualTo(new[] { RowGuid(150) }), mode.Name);

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, null, mode);
            Assert.That(plan.Any(p => p.Node == "index-lookup" && p.Detail.Contains(CamusDBConstants.PrimaryKeyInternalName, StringComparison.Ordinal)),
                Is.True, $"{mode.Name}: {Render(plan)}");
        }
    }

    /// <summary>
    /// The list values seek in the order the client wrote them; the sort gives the ORDER BY order.
    /// The index on <c>(studio_id, created_at DESC, id DESC)</c> gives that order without a sort,
    /// but it reads every entry of the studio to find three rows, so the point lookups must win.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task ListUnderOrderByLimitBeatsTheOrderedIndex(bool analyze)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateAudit(analyze);

        Guid[] present = { RowGuid(301), RowGuid(4), RowGuid(150) };
        string query =
            $"SELECT {AllColumns} FROM audit WHERE studio_id = {Lit(LargeStudio)} " +
            $"AND id IN ({Item(present[0])}, {Item(present[1])}, {Item(present[2])}, {Item(AbsentId)}) " +
            "ORDER BY created_at DESC, id DESC LIMIT 51";

        Guid[] expected = rows
            .Where(r => r.StudioId == LargeStudio && present.Contains(r.Id))
            .OrderByDescending(r => r.CreatedAt)
            .ThenByDescending(r => r.Id.ToString(), StringComparer.Ordinal)
            .Select(r => r.Id)
            .ToArray();

        List<string> failures = new();

        foreach (ReadMode mode in AllModes)
        {
            Guid[] ids = Ids(await ExecQuery(executor, database, dbname, query, null, mode));
            if (!ids.SequenceEqual(expected))
                failures.Add($"{mode.Name}: returned the rows in another order");

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, null, mode);
            int scan = plan.FindIndex(p => p.Node == "index-in-list");

            if (scan < 0)
                failures.Add($"{mode.Name}: no IN-list scan: {Render(plan)}");
            else if (plan[scan].RowsRead != present.Length)
                failures.Add($"{mode.Name}: the scan read {plan[scan].RowsRead} rows: {Render(plan)}");

            if (plan.Any(p => p.Detail.Contains(OrderedIndex, StringComparison.Ordinal)))
                failures.Add($"{mode.Name}: the plan reads the ordered index: {Render(plan)}");
        }

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    /// <summary>
    /// A list of 300 keys in a table of 400 rows: 300 point lookups and 300 row fetches cost more
    /// than one pass over the table, so the read modes that take no predicate lock scan the table.
    /// A Serializable read-write read keeps the bounded list. Every mode returns the same rows.
    /// The table holds one studio: a uuid column has no histogram, so with several studios the
    /// estimate prices the large studio at its share of the distinct values.
    /// </summary>
    [Test]
    public async Task WideListOnALaterKeyColumnTakesTheTableScan()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, _) = await CreateAudit(analyze: true, smallStudios: false);

        Guid[] keys = Enumerable.Range(1, 300).Select(RowGuid).ToArray();
        string query =
            $"SELECT {AllColumns} FROM audit WHERE studio_id = {Lit(LargeStudio)} AND id IN ({string.Join(", ", keys.Select(Item))})";

        foreach (ReadMode mode in AllModes)
        {
            Guid[] ids = Ids(await ExecQuery(executor, database, dbname, query, null, mode));
            Assert.That(Sorted(ids), Is.EqualTo(Sorted(keys)), mode.Name);

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, null, mode);
            string expectedNode = mode == SerializableReadWrite ? "index-in-list" : "table-scan";
            Assert.That(plan.Any(p => p.Node == expectedNode), Is.True, $"{mode.Name}: {Render(plan)}");
        }
    }

    // ── A list on the first key column ───────────────────────────────────────

    [TestCase(false)]
    [TestCase(true)]
    public async Task ListOnTheFirstKeyColumnSeeksEachValue(bool analyze)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateAudit(analyze);

        Guid[] expected = rows.Where(r => r.StudioId == SmallStudio(1) || r.StudioId == SmallStudio(5)).Select(r => r.Id).ToArray();
        Dictionary<string, ColumnValue> parameters = new()
        {
            ["@s1"] = Uuid(SmallStudio(1)),
            ["@s2"] = Uuid(SmallStudio(5)),
            ["@s3"] = Uuid(AbsentStudio),
        };

        List<string> failures = new();

        await CheckListScan(executor, database, dbname, failures, $"analyze={analyze}, literal list",
            $"studio_id IN ({Item(SmallStudio(1))}, {Item(SmallStudio(5))}, {Item(AbsentStudio)})", null, AllModes,
            expected, CamusDBConstants.PrimaryKeyInternalName, prefix: 0, values: 3, rowsRead: expected.Length);

        await CheckListScan(executor, database, dbname, failures, $"analyze={analyze}, parameter list",
            "studio_id IN (@s1, @s2, @s3)", parameters, AllModes,
            expected, CamusDBConstants.PrimaryKeyInternalName, prefix: 0, values: 3, rowsRead: expected.Length);

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    // ── Other indexes ────────────────────────────────────────────────────────

    [TestCase(false)]
    [TestCase(true)]
    public async Task ListOnASecondaryUniqueIndexAfterThePrefix(bool analyze)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateAudit(analyze);

        Guid[] expected = rows.Where(r => r.StudioId == LargeStudio && r.Code is "c0003" or "c0017").Select(r => r.Id).ToArray();
        Dictionary<string, ColumnValue> parameters = new()
        {
            ["@s"] = Uuid(LargeStudio),
            ["@a"] = new ColumnValue(ColumnType.String, "c0003"),
            ["@b"] = new ColumnValue(ColumnType.String, "c0017"),
            ["@c"] = new ColumnValue(ColumnType.String, "zzz"),
        };

        List<string> failures = new();

        await CheckListScan(executor, database, dbname, failures, $"analyze={analyze}, literal list",
            $"studio_id = {Lit(LargeStudio)} AND code IN ('c0003', 'c0017', 'zzz')", null, AllModes,
            expected, CodeIndex, prefix: 1, values: 3, rowsRead: 2);

        await CheckListScan(executor, database, dbname, failures, $"analyze={analyze}, parameter list",
            "studio_id = @s AND code IN (@a, @b, @c)", parameters, AllModes,
            expected, CodeIndex, prefix: 1, values: 3, rowsRead: 2);

        await CheckListScan(executor, database, dbname, failures, $"analyze={analyze}, OR of full keys",
            $"(studio_id = {Lit(LargeStudio)} AND code = 'c0003') OR (studio_id = {Lit(LargeStudio)} AND code = 'c0017')", null, AllModes,
            expected, CodeIndex, prefix: 1, values: 2, rowsRead: 2);

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    /// <summary>
    /// A non-unique index after the prefix: each value is a seek over the entries of
    /// <c>(studio_id, value)</c>. On the ordered index the list column is descending.
    /// </summary>
    [Test]
    public async Task ListOnANonUniqueIndexAfterThePrefix()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateAudit(analyze: true);

        List<string> failures = new();

        Guid[] byActor = rows.Where(r => r.StudioId == LargeStudio && r.ActorId is 1 or 2).Select(r => r.Id).ToArray();
        await CheckListScan(executor, database, dbname, failures, "actor list",
            $"studio_id = {Lit(LargeStudio)} AND actor_id IN (1, 2)", null, AllModes,
            byActor, ActorIndex, prefix: 1, values: 2, rowsRead: byActor.Length);

        long t1 = BaseTime + 10, t2 = BaseTime + 150;
        Guid[] byTime = rows.Where(r => r.StudioId == LargeStudio && (r.CreatedAt == t1 || r.CreatedAt == t2)).Select(r => r.Id).ToArray();
        await CheckListScan(executor, database, dbname, failures, "descending column list",
            $"studio_id = {Lit(LargeStudio)} AND created_at IN ({t1}, {t2}, {BaseTime + 100_000})", null, AllModes,
            byTime, OrderedIndex, prefix: 1, values: 3, rowsRead: byTime.Length);

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    /// <summary>
    /// A unique index holds no entry for a row with NULL in a key column. A seek on <c>(s, a)</c> of
    /// <c>UNIQUE (s, a, b)</c> with a nullable <c>b</c> would lose the rows <c>(s, a, NULL)</c>, so the
    /// planner must not use that index for the list. A list on <c>b</c> after equalities on
    /// <c>s</c> and <c>a</c> seeks the whole key and is safe.
    /// </summary>
    [Test]
    public async Task UniqueIndexWithANullableLaterColumn()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE pairs (id INT64 PRIMARY KEY, s INT64 NOT NULL, a INT64 NOT NULL, b INT64)");
        await ExecDdl(executor, database, dbname, "CREATE UNIQUE INDEX pairs_sab ON pairs (s, a, b)");
        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO pairs (id, s, a, b) VALUES (1, 1, 1, 1), (2, 1, 1, NULL), (3, 1, 2, NULL), (4, 1, 3, 3), (5, 2, 1, NULL), (6, 1, 1, 5)");

        // Rows of another s, so three point lookups cost less than the table scan.
        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO pairs (id, s, a, b) VALUES " +
            string.Join(", ", Enumerable.Range(100, 100).Select(i => string.Create(CultureInfo.InvariantCulture, $"({i}, 3, {i}, {i})"))));

        const string partial = "SELECT id FROM pairs WHERE s = 1 AND a IN (1, 2)";
        List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, partial, null, ReadCommitted);
        Assert.That(plan.Any(p => p.Detail.Contains("pairs_sab", StringComparison.Ordinal)), Is.False, Render(plan));
        Assert.That((await ExecQuery(executor, database, dbname, partial)).Select(r => r.Row["id"].LongValue),
            Is.EquivalentTo(new long[] { 1, 2, 3, 6 }));

        const string whole = "SELECT id FROM pairs WHERE s = 1 AND a = 1 AND b IN (1, 5, 9)";
        plan = await Explain(executor, database, dbname, whole, null, ReadCommitted);
        Assert.That(plan.Any(p => p.Node == "index-in-list" && p.Detail.Contains("index=pairs_sab, prefix=2, values=3", StringComparison.Ordinal)),
            Is.True, Render(plan));
        Assert.That((await ExecQuery(executor, database, dbname, whole)).Select(r => r.Row["id"].LongValue),
            Is.EquivalentTo(new long[] { 1, 6 }));
    }

    // ── Results ──────────────────────────────────────────────────────────────

    /// <summary>
    /// The seek key uses the value of one equality on a prefix column. A second equality on that
    /// column with another value stays in the filter, so the statement returns no rows.
    /// </summary>
    [Test]
    public async Task ContradictoryPrefixReturnsNoRows()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, _) = await CreateAudit(analyze: true);

        string ids = $"{Item(RowGuid(4))}, {Item(RowGuid(150))}";
        string[] statements =
        {
            $"SELECT {AllColumns} FROM audit WHERE studio_id = {Lit(LargeStudio)} AND studio_id = {Lit(SmallStudio(1))} AND id IN ({ids})",
            $"SELECT {AllColumns} FROM audit WHERE studio_id = {Lit(SmallStudio(1))} AND id IN ({ids})",
            $"SELECT {AllColumns} FROM audit WHERE (studio_id = {Lit(SmallStudio(1))} AND id = {Lit(RowGuid(4))}) " +
            $"OR (studio_id = {Lit(SmallStudio(1))} AND id = {Lit(RowGuid(150))})",
        };

        foreach (ReadMode mode in AllModes)
        {
            foreach (string statement in statements)
                Assert.That(await ExecQuery(executor, database, dbname, statement, null, mode), Is.Empty, $"{mode.Name}: {statement}");
        }
    }

    /// <summary>
    /// ORs that are not one list: two columns vary, the operands name other columns, an operand has
    /// another number of equalities, or an operand compares with NULL. Each keeps its own meaning.
    /// </summary>
    [Test]
    public async Task OrThatIsNotAListKeepsItsMeaning()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateAudit(analyze: true);

        Guid a = LargeStudio, b = SmallStudio(2);
        Guid x = RowGuid(4), y = RowGuid(150), small = RowGuid(10_000 + 2 * 100 + 1);

        (string Where, Guid[] Expected)[] cases =
        {
            ($"(studio_id = {Lit(a)} AND id = {Lit(x)}) OR (studio_id = {Lit(b)} AND id = {Lit(small)})", new[] { x, small }),
            ($"(studio_id = {Lit(a)} AND id = {Lit(x)}) OR (studio_id = {Lit(b)} AND id = {Lit(y)})", new[] { x }),
            ($"(studio_id = {Lit(a)} AND id = {Lit(x)}) OR (studio_id = {Lit(a)} AND actor_id = 3)",
                rows.Where(r => r.StudioId == a && (r.Id == x || r.ActorId == 3)).Select(r => r.Id).ToArray()),
            ($"(studio_id = {Lit(a)} AND id = {Lit(x)}) OR id = {Lit(small)}", new[] { x, small }),
            ($"(studio_id = {Lit(a)} AND id = {Lit(x)}) OR (studio_id = {Lit(a)} AND id = NULL)", new[] { x }),
            ($"(studio_id = {Lit(a)} AND id = {Lit(x)} AND studio_id = {Lit(b)}) OR (studio_id = {Lit(a)} AND id = {Lit(y)} AND studio_id = {Lit(b)})",
                Array.Empty<Guid>()),
        };

        foreach (ReadMode mode in AllModes)
        {
            foreach ((string where, Guid[] expected) in cases)
            {
                Guid[] ids = Ids(await ExecQuery(executor, database, dbname, $"SELECT {AllColumns} FROM audit WHERE {where}", null, mode));
                Assert.That(Sorted(ids), Is.EqualTo(Sorted(expected)), $"{mode.Name}: {where}");
            }
        }
    }

    [Test]
    public async Task UpdateAndDeleteByTheList()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateAudit(analyze: true);

        Guid s = LargeStudio;
        await ExecNonQuery(executor, database, dbname,
            $"UPDATE audit SET note = 'changed' WHERE studio_id = {Lit(s)} AND id IN ({Item(RowGuid(4))}, {Item(RowGuid(150))}, {Item(AbsentId)})");

        Guid[] changed = Ids(await ExecQuery(executor, database, dbname, $"SELECT {AllColumns} FROM audit WHERE note = 'changed'"));
        Assert.That(Sorted(changed), Is.EqualTo(Sorted(new[] { RowGuid(4), RowGuid(150) })));

        await ExecNonQuery(executor, database, dbname,
            $"DELETE FROM audit WHERE (studio_id = {Lit(s)} AND id = {Lit(RowGuid(5))}) OR (studio_id = {Lit(s)} AND id = {Lit(RowGuid(6))})");

        Guid[] left = Ids(await ExecQuery(executor, database, dbname, $"SELECT {AllColumns} FROM audit"));
        Assert.That(left, Has.Length.EqualTo(rows.Count - 2));
        Assert.That(left, Does.Not.Contain(RowGuid(5)).And.Not.Contain(RowGuid(6)));
    }

    // ── Locks ────────────────────────────────────────────────────────────────

    /// <summary>
    /// A Serializable read-write read by the list locks each key it looks up, present or absent.
    /// Other keys of the studio, and the same key in another studio, stay writable.
    /// </summary>
    [Test]
    public async Task SerializableListReadLocksTheListedKeysOnly()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, _) = await CreateAudit(analyze: true);

        Guid s = LargeStudio, present = RowGuid(150);
        string read = $"SELECT {AllColumns} FROM audit WHERE studio_id = {Lit(s)} AND id IN ({Item(present)}, {Item(AbsentId)})";

        string Insert(Guid studio, Guid id, string code) =>
            $"INSERT INTO audit ({AllColumns}) VALUES ({Lit(studio)}, {Lit(id)}, '{code}', 1, {BaseTime}, 'new')";

        KvTransaction reader = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        try
        {
            List<QueryResultRow> plan = await ExecQuery(executor, database, dbname, "EXPLAIN " + read, tx: reader);
            Assert.That(plan.Any(r => r.Row["node"].StrValue == "index-in-list"), Is.True);
            Assert.That(Ids(await ExecQuery(executor, database, dbname, read, tx: reader)), Is.EqualTo(new[] { present }));

            Assert.That(await TryWrite(executor, database, dbname, Insert(SmallStudio(3), AbsentId, "n1")), Is.True,
                "the same id in another studio must not conflict with the read");
            Assert.That(await TryWrite(executor, database, dbname, Insert(s, RowGuid(700), "n2")), Is.True,
                "another id of the studio must not conflict with the read");

            Assert.That(await TryWrite(executor, database, dbname, Insert(s, AbsentId, "n3")), Is.False,
                "a listed key that matched nothing is locked: its insert is a phantom");
            Assert.That(await TryWrite(executor, database, dbname,
                $"UPDATE audit SET note = 'new' WHERE studio_id = {Lit(s)} AND id = {Lit(present)}"), Is.False,
                "a row the read returned is locked");

            Assert.That(Ids(await ExecQuery(executor, database, dbname, read, tx: reader)), Is.EqualTo(new[] { present }), "the read repeats");
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(reader);
        }
    }
}
