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
/// An equality on the first key column of an index, an ORDER BY that the rest of that index gives,
/// and a LIMIT: the index scan stops after <c>limit</c> entries, so it must beat the table scan plus
/// a top-k sort even when the index does not cover the projection. The schema is the one an audit
/// log table had in production: a composite primary key <c>(studio_id, id)</c>, one index
/// <c>(studio_id ASC, created_at DESC, id DESC)</c> that gives the order, and four more indexes that
/// start with <c>studio_id</c> and do not give it. <c>studio_id</c> holds one value, so the equality
/// keeps every row, and a range scan priced over its whole range costs twice the table scan.
///
/// <para>Each statement runs on <c>plain</c> (primary key only) and on <c>audit</c>, and both must
/// return the same rows in the same order. Pairs of rows share a <c>created_at</c> value, so the
/// <c>id DESC</c> tie-break shows in the result.</para>
///
/// <para>The statements run in each read mode. Read Committed and Serializable read-only take no
/// predicate lock, so the table scan competes on cost. A Serializable read-write scan holds
/// predicate locks, and the planner then keeps a bounded index scan over the table scan at any
/// cost; the ordered index must still win among the index scans.</para>
/// </summary>
public sealed class TestOrderedPrefixIndexWithLimit : SharedNodeBaseTest
{
    private const int RowCount = 400;

    private const long BaseTime = 1_700_000_000;

    private const int Limit = 51;

    private const string StudioId = "019fee67-1234-7000-8000-00000000abcd";

    private const string StudioLiteral = "CAST('" + StudioId + "' AS UUID)";

    private const string OrderedIndex = "IX_audit_studio_id_created_at_id";

    /// <summary>Every column of the table: the projection the ORM sends.</summary>
    private const string AllColumns = "studio_id, id, actor_id, action, target, env, payload_json, created_at";

    private sealed record Row(Guid Id, long ActorId, string Action, string Target, long Env, long CreatedAt);

    private sealed record ReadMode(string Name, CamusIsolationLevel Level, CamusTransactionMode Mode);

    private static readonly ReadMode ReadCommitted = new("read committed", CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);

    private static readonly ReadMode SerializableReadOnly = new("serializable read-only", CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);

    private static readonly ReadMode SerializableReadWrite = new("serializable read-write", CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

    private static Guid RowGuid(int i) =>
        Guid.Parse(string.Create(CultureInfo.InvariantCulture, $"00000000-0000-7000-8000-{i:x12}"));

    private static List<Row> BuildRows()
    {
        List<Row> rows = new(RowCount);

        for (int i = 0; i < RowCount; i++)
            rows.Add(new Row(RowGuid(i + 1), i % 7, "action" + (i % 3), "target" + (i % 5), i % 2, BaseTime + i / 2));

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
        Dictionary<string, ColumnValue>? parameters = null, ReadMode? mode = null)
    {
        mode ??= ReadCommitted;

        KvTransaction tx = await database.Transactions.BeginAsync(mode.Level, mode.Mode);
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: parameters);
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(tx);
        return rows;
    }

    /// <summary>
    /// Creates <c>plain</c> (primary key only) and <c>audit</c> (the production indexes) with the
    /// rows of <see cref="BuildRows"/>, and runs ANALYZE on <c>audit</c> when asked.
    /// </summary>
    private async Task<(string, DatabaseDescriptor, CommandExecutor, List<Row>)> CreateTables(bool analyze)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        List<Row> rows = BuildRows();

        StringBuilder values = new();
        foreach (Row row in rows)
        {
            if (values.Length > 0)
                values.Append(", ");

            values.Append(string.Create(CultureInfo.InvariantCulture,
                $"({StudioLiteral}, CAST('{row.Id}' AS UUID), {row.ActorId}, '{row.Action}', '{row.Target}', {row.Env}, " +
                $"'{{\"event\": \"deploy\", \"seq\": {row.CreatedAt}}}', {row.CreatedAt})"));
        }

        foreach (string table in new[] { "plain", "audit" })
        {
            await ExecDdl(executor, database, dbname,
                $"CREATE TABLE {table} (studio_id uuid NOT NULL, id uuid NOT NULL, actor_id int64, action string, " +
                "target string, env int64, payload_json string, created_at int64, PRIMARY KEY (studio_id, id))");
            await ExecNonQuery(executor, database, dbname,
                $"INSERT INTO {table} ({AllColumns}) VALUES {values}");
        }

        await ExecDdl(executor, database, dbname, $"CREATE INDEX {OrderedIndex} ON audit (studio_id ASC, created_at DESC, id DESC)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX IX_audit_studio_id_created_at ON audit (studio_id, created_at)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX IX_audit_studio_id_action_created_at ON audit (studio_id, action, created_at)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX IX_audit_studio_id_actor_id_created_at ON audit (studio_id, actor_id, created_at)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX IX_audit_studio_id_target_created_at ON audit (studio_id, target, created_at)");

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

    private static Guid[] ExpectedOrder(List<Row> rows, int? take)
    {
        IEnumerable<Row> ordered = rows
            .OrderByDescending(r => r.CreatedAt)
            .ThenByDescending(r => r.Id.ToString(), StringComparer.Ordinal);

        return (take is { } k ? ordered.Take(k) : ordered).Select(r => r.Id).ToArray();
    }

    /// <summary>
    /// The statement forms the application sends: the studio as a literal or a parameter, and the
    /// LIMIT as a literal or a parameter. Each form has its own parameter set.
    /// </summary>
    private static IEnumerable<(string Name, string Where, string LimitClause, Dictionary<string, ColumnValue> Parameters)> Forms()
    {
        ColumnValue studio = ColumnValue.FromUuid(Guid.Parse(StudioId));
        ColumnValue limit = new(ColumnType.Integer64, (long)Limit);

        yield return ("literal studio, literal limit", $"studio_id = {StudioLiteral}", $"LIMIT {Limit}", new());
        yield return ("parameter studio, literal limit", "studio_id = @studioId", $"LIMIT {Limit}", new() { ["@studioId"] = studio });
        yield return ("literal studio, parameter limit", $"studio_id = {StudioLiteral}", "LIMIT @p", new() { ["@p"] = limit });
        yield return ("parameter studio, parameter limit", "studio_id = @studioId", "LIMIT @p", new() { ["@studioId"] = studio, ["@p"] = limit });
    }

    private static async Task CheckLimitForms(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, List<Row> rows, string statisticsNote)
    {
        Guid[] expected = ExpectedOrder(rows, Limit);
        List<string> failures = new();

        foreach (ReadMode mode in new[] { ReadCommitted, SerializableReadOnly, SerializableReadWrite })
        {
            foreach ((string name, string where, string limitClause, Dictionary<string, ColumnValue> parameters) in Forms())
            {
                string note = $"{statisticsNote} {mode.Name}, {name}";

                string Statement(string source) =>
                    $"SELECT {AllColumns} FROM {source} WHERE {where} ORDER BY created_at DESC, id DESC {limitClause}";

                Guid[] plain = Ids(await ExecQuery(executor, database, dbname, Statement("plain"), parameters, mode));
                if (!plain.SequenceEqual(expected))
                    failures.Add($"{note}: plain returned another order");

                // Twice: the second run replays the cached plan.
                for (int run = 0; run < 2; run++)
                {
                    Guid[] ids = Ids(await ExecQuery(executor, database, dbname, Statement("audit"), parameters, mode));
                    if (!ids.SequenceEqual(expected))
                        failures.Add($"{note} run {run}: audit returned {ids.Length} rows in another order");
                }

                List<(string Node, string Detail, long? RowsRead)> plan =
                    await Explain(executor, database, dbname, Statement("audit"), parameters, mode);

                int scan = plan.FindIndex(p => p.Node == "index-range-scan" && p.Detail.Contains($"index={OrderedIndex}", StringComparison.Ordinal));

                if (scan < 0)
                    failures.Add($"{note}: no scan of {OrderedIndex}: {Render(plan)}");
                else if (plan[scan].RowsRead != Limit)
                    failures.Add($"{note}: the scan read {plan[scan].RowsRead} entries, expected {Limit}: {Render(plan)}");

                if (plan.Any(p => p.Node is "topk" or "sort"))
                    failures.Add($"{note}: the plan still sorts: {Render(plan)}");
            }
        }

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    [Test]
    public async Task OrderByLimit_NonCoveringProjection_WithStatistics_ReadsTheOrderedIndex()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateTables(analyze: true);

        await CheckLimitForms(executor, database, dbname, rows, "with statistics:");
    }

    [Test]
    public async Task OrderByLimit_NonCoveringProjection_WithoutStatistics_ReadsTheOrderedIndex()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateTables(analyze: false);

        await CheckLimitForms(executor, database, dbname, rows, "without statistics:");
    }

    /// <summary>
    /// Without a LIMIT the ordered index reads every entry and fetches a row for each, which costs
    /// more than the table scan plus a sort of the whole table. The table scan must still win in the
    /// read modes that take no predicate lock.
    /// </summary>
    [Test]
    public async Task OrderByWithoutLimit_NonCoveringProjection_WithStatistics_KeepsTheTableScan()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateTables(analyze: true);

        string query = $"SELECT {AllColumns} FROM audit WHERE studio_id = {StudioLiteral} ORDER BY created_at DESC, id DESC";
        Guid[] expected = ExpectedOrder(rows, take: null);

        foreach (ReadMode mode in new[] { ReadCommitted, SerializableReadOnly })
        {
            Assert.That(Ids(await ExecQuery(executor, database, dbname, query, null, mode)), Is.EqualTo(expected), mode.Name);

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, null, mode);
            Assert.That(plan.Any(p => p.Node == "table-scan"), Is.True, $"{mode.Name}: {Render(plan)}");
            Assert.That(plan.Any(p => p.Node == "index-range-scan"), Is.False, $"{mode.Name}: {Render(plan)}");
        }
    }

    /// <summary>
    /// A residual conjunct that the statistics price: <c>env</c> has two values, and no index binds
    /// it, so half of the entries survive the filter. The ordered index reads about
    /// <c>2 × limit</c> entries, which is still cheaper than the table scan, and the scan must stop
    /// once the LIMIT has its rows. In <c>created_at DESC, id DESC</c> order the rows alternate
    /// between the two <c>env</c> values, so the scan reads exactly <c>2 × limit</c> entries.
    /// </summary>
    [Test]
    public async Task OrderByLimit_WithPricedResidual_StopsOnceTheLimitIsMet()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateTables(analyze: true);

        string Statement(string source) =>
            $"SELECT {AllColumns} FROM {source} WHERE studio_id = {StudioLiteral} AND env = 0 " +
            $"ORDER BY created_at DESC, id DESC LIMIT {Limit}";

        Guid[] expected = rows
            .Where(r => r.Env == 0)
            .OrderByDescending(r => r.CreatedAt)
            .ThenByDescending(r => r.Id.ToString(), StringComparer.Ordinal)
            .Take(Limit)
            .Select(r => r.Id)
            .ToArray();

        foreach (ReadMode mode in new[] { ReadCommitted, SerializableReadOnly })
        {
            Assert.That(Ids(await ExecQuery(executor, database, dbname, Statement("plain"), null, mode)), Is.EqualTo(expected), mode.Name);
            Assert.That(Ids(await ExecQuery(executor, database, dbname, Statement("audit"), null, mode)), Is.EqualTo(expected), mode.Name);

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, Statement("audit"), null, mode);
            int scan = plan.FindIndex(p => p.Node == "index-range-scan" && p.Detail.Contains($"index={OrderedIndex}", StringComparison.Ordinal));

            Assert.That(scan, Is.GreaterThanOrEqualTo(0), $"{mode.Name}: {Render(plan)}");
            Assert.That(plan[scan].RowsRead, Is.EqualTo(2 * Limit), $"{mode.Name}: the scan did not stop once the LIMIT was met: {Render(plan)}");
            Assert.That(plan.Any(p => p.Node is "topk" or "sort"), Is.False, $"{mode.Name}: {Render(plan)}");
        }
    }

    /// <summary>
    /// A residual conjunct that the statistics cannot price counts at the fallback selectivity, so
    /// the ordered index must read about <c>limit / 0.1</c> entries to find the rows. On this table
    /// that is more than the table holds, and the table scan plus a top-k sort is the cheaper plan.
    /// The result must be the same rows whatever plan wins.
    /// </summary>
    [Test]
    public async Task OrderByLimit_WithUnpricedResidual_ReturnsTheSameRows()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Row> rows) = await CreateTables(analyze: true);

        string Statement(string source) =>
            $"SELECT {AllColumns} FROM {source} WHERE studio_id = {StudioLiteral} AND contains(lower(payload_json), 'deploy') " +
            $"ORDER BY created_at DESC, id DESC LIMIT {Limit}";

        Guid[] expected = ExpectedOrder(rows, Limit);

        foreach (ReadMode mode in new[] { ReadCommitted, SerializableReadOnly, SerializableReadWrite })
        {
            Assert.That(Ids(await ExecQuery(executor, database, dbname, Statement("plain"), null, mode)), Is.EqualTo(expected), mode.Name);
            Assert.That(Ids(await ExecQuery(executor, database, dbname, Statement("audit"), null, mode)), Is.EqualTo(expected), mode.Name);
        }
    }
}
