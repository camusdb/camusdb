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

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A range on a descending index column bounds the index scan. A descending column stores its high
/// values first, so the bounds swap in key order: <c>created_at &lt;= hi</c> starts the scan and
/// <c>created_at &gt;= lo</c> ends it. On <c>(studio_id ASC, created_at DESC, id DESC)</c> the range
/// <c>[lo, hi]</c> renders as <c>from&gt;=(studio, hi), to&lt;=(studio, lo)</c>, and the scan reads
/// only the entries in the range.
///
/// <para>Each statement checks the rows against the expected rows computed from the data, the
/// bounds that EXPLAIN shows, and the entries the scan read. The data gives pairs of rows the same
/// <c>created_at</c>, so an inclusive and an exclusive end differ by two rows.</para>
/// </summary>
public sealed class TestDescendingRangeBounds : SharedNodeBaseTest
{
    private const int LargeStudioRows = 400;

    private const int SmallStudioRows = 100;

    private const long BaseTime = 1000;

    private const string DescIndex = "ix_events_desc";

    private sealed record Event(long StudioId, long Id, long CreatedAt);

    private sealed record Stamp(long Id, long CreatedAt, long Kind);

    private sealed record ReadMode(string Name, CamusIsolationLevel Level, CamusTransactionMode Mode);

    private static readonly ReadMode ReadCommitted = new("read committed", CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);

    private static readonly ReadMode SerializableReadOnly = new("serializable read-only", CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);

    private static readonly ReadMode SerializableReadWrite = new("serializable read-write", CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);

    private static readonly ReadMode[] AllModes = { ReadCommitted, SerializableReadOnly, SerializableReadWrite };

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
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql, ReadMode? mode = null)
    {
        mode ??= ReadCommitted;

        KvTransaction tx = await database.Transactions.BeginAsync(mode.Level, mode.Mode);
        try
        {
            ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: null);
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
            List<QueryResultRow> rows = await cursor.ToListAsync();
            await database.Transactions.CommitAsync(tx);
            return rows;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>The (node, detail, rows_read) rows of EXPLAIN ANALYZE for the statement.</summary>
    private static async Task<List<(string Node, string Detail, long? RowsRead)>> Explain(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string query, ReadMode mode)
    {
        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, "EXPLAIN (ANALYZE) " + query, mode);

        return rows.Select(r => (
                r.Row.TryGetValue("node", out ColumnValue? node) ? node.StrValue ?? "" : "",
                r.Row.TryGetValue("detail", out ColumnValue? detail) ? detail.StrValue ?? "" : "",
                r.Row.TryGetValue("rows_read", out ColumnValue? read) && read.Type == ColumnType.Integer64 ? (long?)read.LongValue : null))
            .ToList();
    }

    private static string Render(List<(string Node, string Detail, long? RowsRead)> plan) =>
        string.Join(" | ", plan.Select(p => $"{p.Node} {p.Detail} rows_read={p.RowsRead}"));

    private static long[] Ids(List<QueryResultRow> rows) => rows.Select(r => r.Row["id"].LongValue).ToArray();

    private static long[] Sorted(IEnumerable<long> ids) => ids.OrderBy(i => i).ToArray();

    private static string Values<T>(IEnumerable<T> rows, Func<T, string> render)
    {
        StringBuilder values = new();
        foreach (T row in rows)
        {
            if (values.Length > 0)
                values.Append(", ");

            values.Append(render(row));
        }

        return values.ToString();
    }

    /// <summary>
    /// <c>events</c>: studio 1 holds 400 rows with <c>created_at</c> from 1000 to 1200, two rows for
    /// each value; studio 2 holds 100 rows. One secondary index,
    /// <c>(studio_id ASC, created_at DESC, id DESC)</c>.
    /// </summary>
    private async Task<(string, DatabaseDescriptor, CommandExecutor, List<Event>)> CreateEvents(bool analyze)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        List<Event> events = new();
        for (int i = 0; i < LargeStudioRows; i++)
            events.Add(new Event(1, i + 1, BaseTime + (i + 1) / 2));
        for (int i = 0; i < SmallStudioRows; i++)
            events.Add(new Event(2, i + 1, BaseTime + i));

        await ExecDdl(executor, database, dbname,
            "CREATE TABLE events (studio_id INT64 NOT NULL, id INT64 NOT NULL, created_at INT64 NOT NULL, note STRING, PRIMARY KEY (studio_id, id))");
        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO events (studio_id, id, created_at, note) VALUES " +
            Values(events, e => string.Create(CultureInfo.InvariantCulture, $"({e.StudioId}, {e.Id}, {e.CreatedAt}, 'n')")));
        await ExecDdl(executor, database, dbname, $"CREATE INDEX {DescIndex} ON events (studio_id ASC, created_at DESC, id DESC)");

        if (analyze)
            _ = await ExecQuery(executor, database, dbname, "ANALYZE events");

        return (dbname, database, executor, events);
    }

    /// <summary>
    /// <c>stamps</c>: 300 rows, <c>created_at</c> 2001 to 2300, <c>kind</c> 0 to 3. A descending
    /// index on <c>created_at</c> alone, and a mixed index <c>(kind DESC, created_at ASC)</c>.
    /// </summary>
    private async Task<(string, DatabaseDescriptor, CommandExecutor, List<Stamp>)> CreateStamps()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        List<Stamp> stamps = Enumerable.Range(1, 300).Select(i => new Stamp(i, 2000 + i, i % 4)).ToList();

        await ExecDdl(executor, database, dbname, "CREATE TABLE stamps (id INT64 PRIMARY KEY, created_at INT64 NOT NULL, kind INT64 NOT NULL)");
        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO stamps (id, created_at, kind) VALUES " +
            Values(stamps, s => string.Create(CultureInfo.InvariantCulture, $"({s.Id}, {s.CreatedAt}, {s.Kind})")));
        await ExecDdl(executor, database, dbname, "CREATE INDEX ix_stamps_desc ON stamps (created_at DESC)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX ix_stamps_mixed ON stamps (kind DESC, created_at ASC)");

        return (dbname, database, executor, stamps);
    }

    /// <summary>
    /// Runs the statement in each read mode and checks the rows, the bound fragments of the
    /// index-range-scan on <paramref name="index"/>, and the rows the scan read.
    /// </summary>
    private static async Task CheckRangeScan(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, List<string> failures,
        string query, string index, long[] expected, string[] bounds, IEnumerable<ReadMode> modes)
    {
        foreach (ReadMode mode in modes)
        {
            string label = $"{mode.Name}: {query}";

            long[] ids = Ids(await ExecQuery(executor, database, dbname, query, mode));
            if (!Sorted(ids).SequenceEqual(Sorted(expected)))
                failures.Add($"{label}: returned {ids.Length} rows, expected {expected.Length}");

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, mode);
            int scan = plan.FindIndex(p => p.Node == "index-range-scan" && p.Detail.Contains($"index={index}", StringComparison.Ordinal));

            if (scan < 0)
            {
                failures.Add($"{label}: no range scan of {index}: {Render(plan)}");
                continue;
            }

            foreach (string bound in bounds)
            {
                if (!plan[scan].Detail.Contains(bound, StringComparison.Ordinal))
                    failures.Add($"{label}: the scan has no bound {bound}: {Render(plan)}");
            }

            if (plan[scan].RowsRead != expected.Length)
                failures.Add($"{label}: the scan read {plan[scan].RowsRead} rows, expected {expected.Length}: {Render(plan)}");
        }
    }

    // ── A descending column after an equality prefix ─────────────────────────

    /// <summary>
    /// Each comparison operator, alone and in pairs, on the descending column after the equality on
    /// <c>studio_id</c>. The index is forced, as the application does, so each form shows its bounds.
    /// </summary>
    [Test]
    public async Task RangeAfterTheEqualityPrefixBoundsTheScan()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Event> events) = await CreateEvents(analyze: true);

        const long lo = 1020, hi = 1040;

        (string Predicate, Func<long, bool> Matches, string[] Bounds)[] forms =
        {
            ($"created_at >= {lo} AND created_at <= {hi}", t => t >= lo && t <= hi, new[] { $"from>=(1, {hi})", $"to<=(1, {lo})" }),
            ($"created_at BETWEEN {lo} AND {hi}", t => t >= lo && t <= hi, new[] { $"from>=(1, {hi})", $"to<=(1, {lo})" }),
            ($"created_at > {lo} AND created_at < {hi}", t => t > lo && t < hi, new[] { $"from>(1, {hi})", $"to<(1, {lo})" }),
            ($"created_at >= {lo} AND created_at < {hi}", t => t >= lo && t < hi, new[] { $"from>(1, {hi})", $"to<=(1, {lo})" }),
            ($"created_at > {lo} AND created_at <= {hi}", t => t > lo && t <= hi, new[] { $"from>=(1, {hi})", $"to<(1, {lo})" }),
            ($"created_at <= {lo}", t => t <= lo, new[] { $"from>=(1, {lo})" }),
            ($"created_at < {lo}", t => t < lo, new[] { $"from>(1, {lo})" }),
            ($"created_at >= {1180}", t => t >= 1180, new[] { "from>=1", $"to<=(1, {1180})" }),
            ($"created_at > {1180}", t => t > 1180, new[] { "from>=1", $"to<(1, {1180})" }),
        };

        List<string> failures = new();

        foreach ((string predicate, Func<long, bool> matches, string[] bounds) in forms)
        {
            long[] expected = events.Where(e => e.StudioId == 1 && matches(e.CreatedAt)).Select(e => e.Id).ToArray();
            await CheckRangeScan(executor, database, dbname, failures,
                $"SELECT id, created_at, note FROM events@{{FORCE_INDEX={DescIndex}}} WHERE studio_id = 1 AND {predicate}",
                DescIndex, expected, bounds, AllModes);
        }

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    /// <summary>
    /// Without a hint the planner picks the descending index for a narrow range: it reads the range
    /// only, and the prefix alone holds most of the table.
    /// </summary>
    [TestCase(false)]
    [TestCase(true)]
    public async Task PlannerPicksTheDescendingIndexForANarrowRange(bool analyze)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Event> events) = await CreateEvents(analyze);

        long[] expected = events.Where(e => e.StudioId == 1 && e.CreatedAt >= 1020 && e.CreatedAt <= 1040).Select(e => e.Id).ToArray();
        List<string> failures = new();

        await CheckRangeScan(executor, database, dbname, failures,
            "SELECT id, created_at, note FROM events WHERE studio_id = 1 AND created_at >= 1020 AND created_at <= 1040",
            DescIndex, expected, new[] { "from>=(1, 1040)", "to<=(1, 1020)" }, AllModes);

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    /// <summary>
    /// The range plus <c>ORDER BY created_at DESC, id DESC LIMIT</c>: the scan gives the order, so
    /// it starts at the high end of the range and stops after the LIMIT.
    /// </summary>
    [Test]
    public async Task RangeWithOrderByLimitStopsAfterTheLimit()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Event> events) = await CreateEvents(analyze: true);

        const string query =
            "SELECT id, created_at, note FROM events WHERE studio_id = 1 AND created_at >= 1020 AND created_at <= 1100 " +
            "ORDER BY created_at DESC, id DESC LIMIT 10";

        long[] expected = events
            .Where(e => e.StudioId == 1 && e.CreatedAt >= 1020 && e.CreatedAt <= 1100)
            .OrderByDescending(e => e.CreatedAt).ThenByDescending(e => e.Id)
            .Take(10).Select(e => e.Id).ToArray();

        foreach (ReadMode mode in AllModes)
        {
            Assert.That(Ids(await ExecQuery(executor, database, dbname, query, mode)), Is.EqualTo(expected), mode.Name);

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, mode);
            int scan = plan.FindIndex(p => p.Node == "index-range-scan" && p.Detail.Contains($"index={DescIndex}", StringComparison.Ordinal));

            Assert.That(scan, Is.GreaterThanOrEqualTo(0), $"{mode.Name}: {Render(plan)}");
            Assert.That(plan[scan].Detail, Does.Contain("from>=(1, 1100)").And.Contain("to<=(1, 1020)"), $"{mode.Name}: {Render(plan)}");
            Assert.That(plan[scan].RowsRead, Is.EqualTo(10), $"{mode.Name}: {Render(plan)}");
            Assert.That(plan.Any(p => p.Node is "topk" or "sort"), Is.False, $"{mode.Name}: {Render(plan)}");
        }
    }

    /// <summary>
    /// A keyset cursor: the next page after <c>(c, i)</c> in <c>created_at DESC, id DESC</c> order.
    /// The scan starts at <c>(studio, c)</c>. Only the rows at <c>c</c> with an id at or above
    /// <c>i</c> are read and dropped before the page.
    /// </summary>
    [Test]
    public async Task KeysetCursorStartsTheScanAtTheCursor()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Event> events) = await CreateEvents(analyze: true);

        const long c = 1100, i = 200;
        string query =
            $"SELECT id, created_at, note FROM events@{{FORCE_INDEX={DescIndex}}} WHERE studio_id = 1 AND created_at <= {c} " +
            $"AND (created_at < {c} OR id < {i}) ORDER BY created_at DESC, id DESC LIMIT 10";

        long[] expected = events
            .Where(e => e.StudioId == 1 && e.CreatedAt <= c && (e.CreatedAt < c || e.Id < i))
            .OrderByDescending(e => e.CreatedAt).ThenByDescending(e => e.Id)
            .Take(10).Select(e => e.Id).ToArray();

        int skipped = events.Count(e => e.StudioId == 1 && e.CreatedAt == c && e.Id >= i);

        foreach (ReadMode mode in AllModes)
        {
            Assert.That(Ids(await ExecQuery(executor, database, dbname, query, mode)), Is.EqualTo(expected), mode.Name);

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, mode);
            int scan = plan.FindIndex(p => p.Node == "index-range-scan" && p.Detail.Contains($"index={DescIndex}", StringComparison.Ordinal));

            Assert.That(scan, Is.GreaterThanOrEqualTo(0), $"{mode.Name}: {Render(plan)}");
            Assert.That(plan[scan].Detail, Does.Contain($"from>=(1, {c})"), $"{mode.Name}: {Render(plan)}");
            Assert.That(plan[scan].RowsRead, Is.EqualTo(10 + skipped), $"{mode.Name}: {Render(plan)}");
        }
    }

    /// <summary>
    /// A list on the descending column after the prefix seeks each value. Each seek covers the
    /// entries of one value whatever the direction of the column.
    /// </summary>
    [Test]
    public async Task InListOnTheDescendingColumnSeeksEachValue()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Event> events) = await CreateEvents(analyze: true);

        const string query = "SELECT id, created_at, note FROM events WHERE studio_id = 1 AND created_at IN (1020, 1150, 5000)";
        long[] expected = events.Where(e => e.StudioId == 1 && e.CreatedAt is 1020 or 1150).Select(e => e.Id).ToArray();

        foreach (ReadMode mode in AllModes)
        {
            Assert.That(Sorted(Ids(await ExecQuery(executor, database, dbname, query, mode))), Is.EqualTo(Sorted(expected)), mode.Name);

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, mode);
            int scan = plan.FindIndex(p => p.Node == "index-in-list");
            Assert.That(scan, Is.GreaterThanOrEqualTo(0), $"{mode.Name}: {Render(plan)}");
            Assert.That(plan[scan].Detail, Does.Contain($"index={DescIndex}, prefix=1, values=3"), $"{mode.Name}: {Render(plan)}");
            Assert.That(plan[scan].RowsRead, Is.EqualTo(expected.Length), $"{mode.Name}: {Render(plan)}");
        }
    }

    /// <summary>
    /// A join leaf scans the descending index with the same key-order bounds. The rows prove the
    /// bounds: a scan that compared them in value order would return nothing.
    /// </summary>
    [Test]
    public async Task JoinLeafRangeOnTheDescendingColumn()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Event> events) = await CreateEvents(analyze: true);
        await ExecDdl(executor, database, dbname, "CREATE TABLE studios (id INT64 PRIMARY KEY, name STRING)");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO studios (id, name) VALUES (1, 'one'), (2, 'two')");

        const string query =
            "SELECT e.id AS id FROM studios s JOIN events e ON e.studio_id = s.id " +
            "WHERE s.name = 'one' AND e.studio_id = 1 AND e.created_at >= 1020 AND e.created_at < 1040";

        long[] expected = events.Where(e => e.StudioId == 1 && e.CreatedAt >= 1020 && e.CreatedAt < 1040).Select(e => e.Id).ToArray();

        foreach (ReadMode mode in AllModes)
        {
            Assert.That(Sorted(Ids(await ExecQuery(executor, database, dbname, query, mode))), Is.EqualTo(Sorted(expected)), mode.Name);

            List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, mode);
            Assert.That(plan.Any(p => p.Detail.Contains(DescIndex, StringComparison.Ordinal)), Is.True, $"{mode.Name}: {Render(plan)}");
        }
    }

    /// <summary>
    /// The production statement: the index is forced, the projection is the index columns, so the
    /// scan reads the index only, and the ORDER BY and LIMIT follow the index. The scan starts at the
    /// high end of the range and reads as many entries as the LIMIT; without the LIMIT it reads the
    /// entries of the range only.
    /// </summary>
    [Test]
    public async Task CoveringRangeReadsTheIndexOnly()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Event> events) = await CreateEvents(analyze: true);

        IEnumerable<Event> matching = events
            .Where(e => e.StudioId == 1 && e.CreatedAt >= 1020 && e.CreatedAt <= 1060)
            .OrderByDescending(e => e.CreatedAt).ThenByDescending(e => e.Id);

        string from = $"FROM events@{{FORCE_INDEX={DescIndex}}} WHERE studio_id = 1 AND created_at >= 1020 AND created_at <= 1060";

        (string Query, long[] Expected)[] cases =
        {
            ($"SELECT studio_id, id, created_at {from} ORDER BY created_at DESC, id DESC LIMIT 51", matching.Take(51).Select(e => e.Id).ToArray()),
            ($"SELECT studio_id, id, created_at {from} ORDER BY created_at DESC, id DESC", matching.Select(e => e.Id).ToArray()),
        };

        foreach (ReadMode mode in AllModes)
        {
            foreach ((string query, long[] expected) in cases)
            {
                string label = $"{mode.Name}: {query}";
                Assert.That(Ids(await ExecQuery(executor, database, dbname, query, mode)), Is.EqualTo(expected), label);

                List<(string Node, string Detail, long? RowsRead)> plan = await Explain(executor, database, dbname, query, mode);
                int scan = plan.FindIndex(p => p.Node == "index-range-scan" && p.Detail.Contains($"index={DescIndex}", StringComparison.Ordinal));

                Assert.That(scan, Is.GreaterThanOrEqualTo(0), $"{label}: {Render(plan)}");
                Assert.That(plan[scan].Detail, Does.Contain("from>=(1, 1060)").And.Contain("to<=(1, 1020)").And.Contain("index-only=true"),
                    $"{label}: {Render(plan)}");
                Assert.That(plan.Any(p => p.Node is "topk" or "sort" or "filter"), Is.False, $"{label}: {Render(plan)}");

                // An index-only scan fetches no row: the entries it reads count in kv_scan_entries.
                List<QueryResultRow> analyzed = await ExecQuery(executor, database, dbname, "EXPLAIN (ANALYZE) " + query, mode);
                QueryResultRow scanRow = analyzed.Single(r => r.Row["node"].StrValue == "index-range-scan");
                Assert.That(scanRow.Row["kv_scan_entries"].LongValue, Is.EqualTo(expected.Length), $"{label}: {Render(plan)}");
            }
        }
    }

    /// <summary>
    /// Negative values on a descending column, with ranges that cross zero, after a prefix and as
    /// the first index column.
    /// </summary>
    [Test]
    public async Task NegativeValuesOnADescendingColumn()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE neg (id INT64 PRIMARY KEY, g INT64 NOT NULL, v INT64 NOT NULL)");

        List<(long Id, long G, long V)> rows = Enumerable.Range(1, 82).Select(i => ((long)i, (long)(i <= 41 ? 1 : 2), (long)((i - 1) % 41 - 20))).ToList();
        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO neg (id, g, v) VALUES " + Values(rows, r => string.Create(CultureInfo.InvariantCulture, $"({r.Id}, {r.G}, {r.V})")));
        await ExecDdl(executor, database, dbname, "CREATE INDEX ix_neg_gv ON neg (g ASC, v DESC)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX ix_neg_v ON neg (v DESC)");

        (string Query, string Index, Func<(long Id, long G, long V), bool> Matches, string[] Bounds)[] forms =
        {
            ("SELECT id FROM neg@{FORCE_INDEX=ix_neg_gv} WHERE g = 1 AND v BETWEEN -5 AND 3", "ix_neg_gv",
                r => r.G == 1 && r.V >= -5 && r.V <= 3, new[] { "from>=(1, 3)", "to<=(1, -5)" }),
            ("SELECT id FROM neg@{FORCE_INDEX=ix_neg_gv} WHERE g = 1 AND v < 0", "ix_neg_gv",
                r => r.G == 1 && r.V < 0, new[] { "from>(1, 0)" }),
            ("SELECT id FROM neg@{FORCE_INDEX=ix_neg_gv} WHERE g = 2 AND v > -3 AND v <= 2", "ix_neg_gv",
                r => r.G == 2 && r.V > -3 && r.V <= 2, new[] { "from>=(2, 2)", "to<(2, -3)" }),
            ("SELECT id FROM neg@{FORCE_INDEX=ix_neg_v} WHERE v >= -2 AND v < 4", "ix_neg_v",
                r => r.V >= -2 && r.V < 4, new[] { "from>4", "to<=-2" }),
            ("SELECT id FROM neg@{FORCE_INDEX=ix_neg_v} WHERE v <= -19", "ix_neg_v",
                r => r.V <= -19, new[] { "from>=-19" }),
        };

        List<string> failures = new();

        foreach ((string query, string index, Func<(long Id, long G, long V), bool> matches, string[] bounds) in forms)
            await CheckRangeScan(executor, database, dbname, failures, query, index,
                rows.Where(matches).Select(r => r.Id).ToArray(), bounds, AllModes);

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    /// <summary>
    /// <c>(a ASC, b DESC)</c> and <c>(a ASC, b ASC)</c> return the same rows in the same order for a
    /// range on <c>b</c>, inclusive and exclusive at each end, and both equal the rows computed from
    /// the data. Only the descending column swaps its bounds.
    /// </summary>
    [Test]
    public async Task MixedDirectionIndexMatchesTheAscendingIndex()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE ab (id INT64 PRIMARY KEY, a INT64 NOT NULL, b INT64 NOT NULL)");

        List<(long Id, long A, long B)> rows = new();
        for (int a = 1; a <= 3; a++)
        {
            for (int b = -10; b <= 10; b++)
                rows.Add((rows.Count + 1, a, b));
        }

        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO ab (id, a, b) VALUES " + Values(rows, r => string.Create(CultureInfo.InvariantCulture, $"({r.Id}, {r.A}, {r.B})")));
        await ExecDdl(executor, database, dbname, "CREATE INDEX ix_ab_desc ON ab (a ASC, b DESC)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX ix_ab_asc ON ab (a ASC, b ASC)");

        (string Predicate, Func<long, bool> Matches, string[] DescBounds)[] forms =
        {
            ("b >= -3 AND b <= 4", b => b >= -3 && b <= 4, new[] { "from>=(2, 4)", "to<=(2, -3)" }),
            ("b > -3 AND b < 4", b => b > -3 && b < 4, new[] { "from>(2, 4)", "to<(2, -3)" }),
            ("b >= -3 AND b < 4", b => b >= -3 && b < 4, new[] { "from>(2, 4)", "to<=(2, -3)" }),
            ("b > -3 AND b <= 4", b => b > -3 && b <= 4, new[] { "from>=(2, 4)", "to<(2, -3)" }),
            ("b BETWEEN -10 AND -10", b => b == -10, new[] { "from>=(2, -10)", "to<=(2, -10)" }),
            ("b < 0", b => b < 0, new[] { "from>(2, 0)" }),
            ("b >= 5", b => b >= 5, new[] { "to<=(2, 5)" }),
        };

        List<string> failures = new();

        foreach ((string predicate, Func<long, bool> matches, string[] descBounds) in forms)
        {
            long[] expected = rows.Where(r => r.A == 2 && matches(r.B)).OrderBy(r => r.B).Select(r => r.Id).ToArray();

            foreach (string index in new[] { "ix_ab_desc", "ix_ab_asc" })
            {
                string query = $"SELECT id FROM ab@{{FORCE_INDEX={index}}} WHERE a = 2 AND {predicate} ORDER BY b";
                long[] ids = Ids(await ExecQuery(executor, database, dbname, query));
                if (!ids.SequenceEqual(expected))
                    failures.Add($"{query}: returned [{string.Join(", ", ids)}], expected [{string.Join(", ", expected)}]");
            }

            await CheckRangeScan(executor, database, dbname, failures,
                $"SELECT id FROM ab@{{FORCE_INDEX=ix_ab_desc}} WHERE a = 2 AND {predicate}", "ix_ab_desc",
                expected, descBounds, new[] { ReadCommitted, SerializableReadWrite });
        }

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    // ── A descending column first in the index ───────────────────────────────

    [Test]
    public async Task RangeOnALeadingDescendingColumnBoundsTheScan()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Stamp> stamps) = await CreateStamps();

        (string Predicate, Func<long, bool> Matches, string[] Bounds)[] forms =
        {
            ("created_at BETWEEN 2050 AND 2080", t => t >= 2050 && t <= 2080, new[] { "from>=2080", "to<=2050" }),
            ("created_at > 2050 AND created_at < 2080", t => t > 2050 && t < 2080, new[] { "from>2080", "to<2050" }),
            ("created_at > 2290", t => t > 2290, new[] { "to<2290" }),
            ("created_at >= 2290", t => t >= 2290, new[] { "to<=2290" }),
            ("created_at < 2010", t => t < 2010, new[] { "from>2010" }),
            ("created_at <= 2010", t => t <= 2010, new[] { "from>=2010" }),
        };

        List<string> failures = new();

        foreach ((string predicate, Func<long, bool> matches, string[] bounds) in forms)
        {
            long[] expected = stamps.Where(s => matches(s.CreatedAt)).Select(s => s.Id).ToArray();
            await CheckRangeScan(executor, database, dbname, failures,
                $"SELECT id, created_at FROM stamps@{{FORCE_INDEX=ix_stamps_desc}} WHERE {predicate}",
                "ix_stamps_desc", expected, bounds, AllModes);
        }

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    /// <summary>
    /// The descending index and an ORDER BY in each direction return the same rows, in the order
    /// asked, as a sort of the matching rows.
    /// </summary>
    [Test]
    public async Task DescendingIndexMatchesAnAscendingSort()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Stamp> stamps) = await CreateStamps();

        long[] ascending = stamps.Where(s => s.CreatedAt >= 2050 && s.CreatedAt < 2080).OrderBy(s => s.CreatedAt).Select(s => s.Id).ToArray();

        Assert.That(Ids(await ExecQuery(executor, database, dbname,
                "SELECT id FROM stamps@{FORCE_INDEX=ix_stamps_desc} WHERE created_at >= 2050 AND created_at < 2080 ORDER BY created_at")),
            Is.EqualTo(ascending));
        Assert.That(Ids(await ExecQuery(executor, database, dbname,
                "SELECT id FROM stamps@{FORCE_INDEX=ix_stamps_desc} WHERE created_at >= 2050 AND created_at < 2080 ORDER BY created_at DESC")),
            Is.EqualTo(ascending.Reverse().ToArray()));
    }

    // ── Mixed directions ─────────────────────────────────────────────────────

    /// <summary>
    /// <c>(kind DESC, created_at ASC)</c>: a range on the descending first column, an ascending
    /// range after an equality on the descending column, and a one-sided range after it.
    /// </summary>
    [Test]
    public async Task MixedDirectionIndexBoundsEachColumnInItsOwnOrder()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor, List<Stamp> stamps) = await CreateStamps();

        (string Predicate, Func<Stamp, bool> Matches, string[] Bounds)[] forms =
        {
            ("kind > 0 AND kind <= 2", s => s.Kind > 0 && s.Kind <= 2, new[] { "from>=2", "to<0" }),
            ("kind >= 1 AND kind < 3", s => s.Kind >= 1 && s.Kind < 3, new[] { "from>3", "to<=1" }),
            ("kind = 2 AND created_at > 2100 AND created_at <= 2150", s => s.Kind == 2 && s.CreatedAt > 2100 && s.CreatedAt <= 2150,
                new[] { "from>(2, 2100)", "to<=(2, 2150)" }),
            ("kind = 1 AND created_at >= 2200", s => s.Kind == 1 && s.CreatedAt >= 2200, new[] { "from>=(1, 2200)" }),
            ("kind = 3 AND created_at < 2050", s => s.Kind == 3 && s.CreatedAt < 2050, new[] { "from>=3", "to<(3, 2050)" }),
        };

        List<string> failures = new();

        foreach ((string predicate, Func<Stamp, bool> matches, string[] bounds) in forms)
        {
            long[] expected = stamps.Where(matches).Select(s => s.Id).ToArray();
            await CheckRangeScan(executor, database, dbname, failures,
                $"SELECT id, created_at, kind FROM stamps@{{FORCE_INDEX=ix_stamps_mixed}} WHERE {predicate}",
                "ix_stamps_mixed", expected, bounds, AllModes);
        }

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    // ── NULLs ────────────────────────────────────────────────────────────────

    /// <summary>
    /// NULL sorts last on a descending column, so a range open at the low end reaches the NULL
    /// entries. No comparison matches NULL, and the scan must not return those rows.
    /// </summary>
    [Test]
    public async Task NullsNeverMatchARangeOnADescendingColumn()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE nstamps (id INT64 PRIMARY KEY, s INT64 NOT NULL, t INT64)");
        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO nstamps (id, s, t) VALUES (1, 1, 1), (2, 1, 5), (3, 1, NULL), (4, 1, 9), (5, 2, NULL), (6, 2, 3), (7, 1, NULL)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX ix_nstamps_st ON nstamps (s ASC, t DESC)");
        await ExecDdl(executor, database, dbname, "CREATE INDEX ix_nstamps_t ON nstamps (t DESC)");

        (string Query, long[] Expected)[] cases =
        {
            ("SELECT id FROM nstamps@{FORCE_INDEX=ix_nstamps_st} WHERE s = 1 AND t <= 5", new long[] { 1, 2 }),
            ("SELECT id FROM nstamps@{FORCE_INDEX=ix_nstamps_st} WHERE s = 1 AND t < 9", new long[] { 1, 2 }),
            ("SELECT id FROM nstamps@{FORCE_INDEX=ix_nstamps_st} WHERE s = 1 AND t >= 5", new long[] { 2, 4 }),
            ("SELECT id FROM nstamps@{FORCE_INDEX=ix_nstamps_st} WHERE s = 1 AND t BETWEEN 0 AND 100", new long[] { 1, 2, 4 }),
            ("SELECT id FROM nstamps@{FORCE_INDEX=ix_nstamps_t} WHERE t <= 5", new long[] { 1, 2, 6 }),
            ("SELECT id FROM nstamps@{FORCE_INDEX=ix_nstamps_t} WHERE t < 100", new long[] { 1, 2, 4, 6 }),
        };

        foreach (ReadMode mode in AllModes)
        {
            foreach ((string query, long[] expected) in cases)
                Assert.That(Sorted(Ids(await ExecQuery(executor, database, dbname, query, mode))), Is.EqualTo(expected), $"{mode.Name}: {query}");
        }
    }
}
