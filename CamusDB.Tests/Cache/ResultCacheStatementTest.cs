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
using System.Threading.Tasks;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Base of the fixtures that check the rows a hinted <c>SELECT</c> returns against the rows of the same
/// statement with no hint. Every engine it builds has its own result cache, so a second engine over the
/// same store stands for another node: it writes to the store, and it cannot evict an entry of the first.
/// </summary>
public abstract class ResultCacheStatementTest : CommandsExecutor.BaseTest
{
    /// <summary>One run of a statement: its rows in the order returned, and the cache fields of the response.</summary>
    protected sealed record Read(string Rows, QueryCacheStatus Status, string? Reason);

    /// <summary>The cache of the engine that was built last.</summary>
    protected QueryResultCache Cache { get; private set; } = null!;

    /// <summary>True when the engines run as nodes of a cluster, so their caches watch the store.</summary>
    protected virtual bool IsClusterMode => false;

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        Cache = new QueryResultCache(options, sweepIntervalMs: -1);

        return new(new CommandValidator(options), new CatalogsManager(logger), logger, options,
                   sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: IsClusterMode, cache: Cache);
    }

    /// <summary>
    /// The shapes of a <c>SELECT</c>: each statement reads <c>orders</c> and <c>refunds</c>, and returns a row over the
    /// rows of <see cref="CreateOrders"/>. A delete of order b, or of its refund, changes the rows. The statements
    /// need the views and the index of <see cref="CreateOrdersViewsAndIndex"/>.
    /// </summary>
    protected static readonly TestCaseData[] TwoTableShapes = new (string Name, string Sql)[]
    {
        ("join", "SELECT o.id, r.id AS r FROM orders o JOIN refunds r ON r.order_id = o.id"),
        ("left join", "SELECT o.id, r.id AS r FROM orders o LEFT JOIN refunds r ON r.order_id = o.id"),
        ("cross join", "SELECT o.id, r.id AS r FROM orders o CROSS JOIN refunds r"),
        ("join with an index probe", "SELECT o.id, r.id AS r FROM orders o JOIN refunds r @{FORCE_INDEX=refunds_order} ON r.order_id = o.id"),
        ("join with an IN list on a key", "SELECT o.id, r.id AS r FROM orders o JOIN refunds r ON r.order_id = o.id WHERE r.id IN ('r1', 'r2')"),
        ("join with an IN list on an index", "SELECT o.id, r.id AS r FROM orders o JOIN refunds r @{FORCE_INDEX=refunds_order} ON r.order_id = o.id WHERE r.order_id IN ('a', 'b')"),
        ("join with a range on an index", "SELECT o.id, r.id AS r FROM orders o CROSS JOIN refunds r @{FORCE_INDEX=refunds_order} WHERE r.order_id >= 'a'"),
        ("join on the primary key", "SELECT r.id AS r, o.amount FROM refunds r JOIN orders o ON o.id = r.order_id WHERE r.id = 'r1'"),
        ("derived table", "SELECT d.order_id FROM (SELECT order_id FROM refunds) AS d JOIN orders o ON o.id = d.order_id"),
        ("derived table that keeps its rows", "SELECT d.order_id FROM (SELECT DISTINCT order_id FROM refunds LIMIT 5) AS d JOIN orders o ON o.id = d.order_id"),
        ("view", "SELECT v.order_id FROM refunded v JOIN orders o ON o.id = v.order_id"),
        ("CTE", "WITH c AS (SELECT order_id FROM refunds) SELECT o.id FROM orders o JOIN c ON c.order_id = o.id"),
        ("CTE that is read two times", "WITH c AS (SELECT order_id FROM refunds) SELECT o.id FROM orders o JOIN c ON c.order_id = o.id JOIN c AS d ON d.order_id = o.id"),
        ("recursive CTE", "WITH RECURSIVE c (id) AS (SELECT id FROM orders WHERE id = 'b' UNION ALL SELECT r.id FROM refunds r JOIN c ON r.order_id = c.id) SELECT id FROM c"),
        ("LATERAL", "SELECT o.id, l.id AS r FROM orders o, LATERAL (SELECT r.id FROM refunds r WHERE r.order_id = o.id LIMIT 1) AS l"),
        ("UNION ALL", "SELECT id FROM orders UNION ALL SELECT order_id FROM refunds"),
        ("UNION", "SELECT id FROM orders UNION SELECT id FROM refunds"),
        ("INTERSECT", "SELECT id FROM orders INTERSECT SELECT order_id FROM refunds"),
        ("EXCEPT", "SELECT id FROM orders EXCEPT SELECT order_id FROM refunds"),
        ("scalar subquery", "SELECT id FROM orders WHERE id = (SELECT MAX(order_id) FROM refunds)"),
        ("scalar subquery in the select list", "SELECT id, (SELECT COUNT(*) FROM refunds) AS n FROM orders"),
        ("scalar subquery in HAVING", "SELECT id, COUNT(*) AS n FROM orders GROUP BY id HAVING COUNT(*) = (SELECT COUNT(*) FROM refunds)"),
        ("IN", "SELECT id FROM orders WHERE id IN (SELECT order_id FROM refunds)"),
        ("NOT IN", "SELECT id FROM orders WHERE id NOT IN (SELECT order_id FROM refunds)"),
        ("IN under OR", "SELECT id FROM orders WHERE amount = 1 OR id IN (SELECT order_id FROM refunds)"),
        ("EXISTS", "SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = orders.id)"),
        ("NOT EXISTS", "SELECT id FROM orders WHERE NOT EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = orders.id)"),
        ("EXISTS under OR, with an index seek", "SELECT id FROM orders WHERE amount = 9 OR EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = orders.id)"),
        ("EXISTS under OR, with a table scan", "SELECT id FROM orders WHERE amount = 9 OR EXISTS (SELECT 1 FROM refunds r WHERE r.order_id > orders.id)"),
        ("EXISTS with no equality", "SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM refunds r WHERE r.order_id > orders.id)"),
        ("NOT EXISTS in the select list", "SELECT id, NOT EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = orders.id) AS e FROM orders"),
        ("ANY", "SELECT id FROM orders WHERE id = ANY (SELECT order_id FROM refunds)"),
        ("ALL", "SELECT id FROM orders WHERE id >= ALL (SELECT order_id FROM refunds)"),
        ("correlated scalar subquery", "SELECT id, (SELECT COUNT(*) FROM refunds r WHERE r.order_id = orders.id) AS n FROM orders"),
        ("correlated scalar subquery in WHERE", "SELECT id FROM orders WHERE amount > 2 * (SELECT COUNT(*) FROM refunds r WHERE r.order_id = orders.id)"),
        ("correlated EXISTS of a grouped query", "SELECT id FROM orders WHERE amount = 9 OR EXISTS (SELECT r.order_id FROM refunds r WHERE r.order_id = orders.id GROUP BY r.order_id HAVING COUNT(*) = 1)"),
        ("subquery in a subquery", "SELECT id FROM orders WHERE id = (SELECT MAX(d.order_id) FROM (SELECT order_id FROM refunds) AS d)"),
        ("window over a derived table", "SELECT d.order_id, ROW_NUMBER() OVER (ORDER BY d.order_id) AS n FROM (SELECT order_id FROM refunds UNION ALL SELECT id FROM orders) AS d"),
        ("aggregate of a join", "SELECT o.id, COUNT(*) AS n FROM orders o JOIN refunds r ON r.order_id = o.id GROUP BY o.id ORDER BY n DESC LIMIT 1"),
        ("join with a function in FROM", "SELECT o.id, r.id AS r, s AS n FROM orders o JOIN refunds r ON r.order_id = o.id JOIN generate_series(1, 2) AS s ON s = o.amount"),
        ("self-join", "SELECT a.id, b.amount, r.id AS r FROM orders a JOIN orders b ON b.id = a.id JOIN refunds r ON r.order_id = b.id"),
        ("join of three tables with an index probe", "SELECT p.id, r.id AS r FROM orders o JOIN refunds r @{FORCE_INDEX=refunds_order} ON r.order_id = o.id JOIN orders p ON p.id = r.order_id"),
        ("view on a view", "SELECT v.order_id FROM refunded_again v JOIN orders o ON o.id = v.order_id"),
        ("VALUES in FROM", "SELECT o.id, r.id AS r, v.n FROM orders o JOIN refunds r ON r.order_id = o.id JOIN (VALUES ('b', 1)) AS v (k, n) ON v.k = o.id"),
        ("DISTINCT of a join", "SELECT DISTINCT o.amount FROM orders o JOIN refunds r ON r.order_id = o.id"),
        ("HAVING of a join", "SELECT o.id, COUNT(*) AS n FROM orders o JOIN refunds r ON r.order_id = o.id GROUP BY o.id HAVING COUNT(*) > 0"),
        ("sorted join with a limit", "SELECT o.id, r.id AS r FROM orders o JOIN refunds r ON r.order_id = o.id ORDER BY o.amount DESC LIMIT 1"),
        ("window over a join", "SELECT o.id, ROW_NUMBER() OVER (ORDER BY o.id) AS n FROM orders o JOIN refunds r ON r.order_id = o.id"),
    }.Select(shape => new TestCaseData(shape.Sql).SetArgDisplayNames(shape.Name)).ToArray();

    /// <summary>
    /// Writes the hint after the first table of the text. That table is in the outer query, in a subquery, in a
    /// <c>WITH</c> query or in a branch of a set operation, so the shapes also cover the places of a hint.
    /// </summary>
    protected static string Hinted(string sql, string hint = "{cache=c}")
    {
        string hinted = new System.Text.RegularExpressions.Regex(@"FROM (orders|refunds|refunded|refunded_again)\b( [a-z]\b)?").Replace(sql, $"$0 {hint}", 1);
        Assert.That(hinted, Is.Not.EqualTo(sql));
        return hinted;
    }

    /// <summary>Orders a (1), b (2) and c (3), and one refund, r1, of order b.</summary>
    protected async Task<(string DbName, DatabaseDescriptor Database, CommandExecutor Executor)> CreateOrders(CamusDBOptions? options = null)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = options is null
            ? await CreateDatabase()
            : await CreateDatabase(options);

        await Write(dbname, database, executor, "CREATE TABLE orders (id STRING NOT NULL PRIMARY KEY, amount INT64 NOT NULL)");
        await Write(dbname, database, executor, "CREATE TABLE refunds (id STRING NOT NULL PRIMARY KEY, order_id STRING NOT NULL)");
        await Write(dbname, database, executor, "INSERT INTO orders (id, amount) VALUES ('a', 1), ('b', 2), ('c', 3)");
        await Write(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES ('r1', 'b')");

        return (dbname, database, executor);
    }

    /// <summary><see cref="CreateOrders"/>, with an index on <c>refunds.order_id</c>, a view of that column and a view of the view.</summary>
    protected async Task<(string DbName, DatabaseDescriptor Database, CommandExecutor Executor)> CreateOrdersViewsAndIndex(CamusDBOptions? options = null)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders(options);
        await Ddl(dbname, database, executor, "CREATE INDEX refunds_order ON refunds (order_id)");
        await Ddl(dbname, database, executor, "CREATE VIEW refunded AS SELECT order_id FROM refunds");
        await Ddl(dbname, database, executor, "CREATE VIEW refunded_again AS SELECT order_id FROM refunded");

        return (dbname, database, executor);
    }

    protected static async Task Write(string dbname, DatabaseDescriptor database, CommandExecutor executor, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    /// <summary>Runs a DDL statement in the way a client sends one: outside a transaction of its own.</summary>
    protected static async Task Ddl(string dbname, DatabaseDescriptor database, CommandExecutor executor, string sql)
        => await executor.ExecuteDDLSQL(new ExecuteSQLTicket(await database.Transactions.BeginAsync(), dbname, sql, null));

    /// <summary>
    /// Runs <paramref name="sql"/> as an autocommit read of its own snapshot, or in <paramref name="tx"/>.
    /// </summary>
    /// <param name="afterFirstRow">Awaited once, after the first row and before the second.</param>
    protected static async Task<Read> Select(
        string dbname,
        DatabaseDescriptor database,
        CommandExecutor executor,
        string sql,
        Dictionary<string, ColumnValue>? parameters = null,
        KvTransaction? tx = null,
        Func<Task>? afterFirstRow = null)
    {
        CacheMetadataHolder meta = new();

        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(tx ?? database.Transactions.BeginReadOnly(), dbname, sql, parameters), meta);

        List<string> rows = [];

        await foreach (QueryResultRow row in cursor)
        {
            rows.Add(Render(row));

            if (afterFirstRow is not null)
            {
                await afterFirstRow();
                afterFirstRow = null;
            }
        }

        return new Read(string.Join(",", rows), meta.Status, CacheMetadataHolder.ToBypassReasonString(meta.BypassReason));
    }

    /// <summary>
    /// The cache key of <paramref name="sql"/>, which has a cache hint, no index hint and no parameters, against the present catalog.
    /// </summary>
    /// <param name="relations">The relations of the statement, in the order of its text.</param>
    internal static string KeyOf(DatabaseDescriptor database, string sql, params string[] relations)
    {
        HintedStatement statement = HintedStatement.Of(SQLParserProcessor.Parse(sql))!;

        return ResultFingerprintBuilder.Build(
            database.Id, statement.Hint.CacheName, statement.ValueHash, null,
            [.. relations.Select(name => database.Schema.Tables[name]).Select(table => (table.Id!, table.Version, table.ContentsGeneration))],
            statement.Hint, database.Schema.CallableStamp);
    }

    /// <summary>
    /// Runs a statement with no hint and stores its rows as the cached path stores the rows of a hinted one:
    /// the same collector, runner, gate and eviction, with the text as the key. The collector is returned, so a
    /// test can read what the statement recorded.
    /// </summary>
    private protected static async Task<(string Rows, QueryCacheStatus Status, QueryDependencyCollector Collector)> Keep(
        string dbname, DatabaseDescriptor database, CommandExecutor executor, string sql, bool strict = false)
    {
        KvTransaction tx = database.Transactions.BeginReadOnly();
        QueryDependencyCollector collector = new(database.Cache!.PublishGate, tx.ReadTimestamp, database.Options, strict);
        CachedQueryRunner runner = new(
            database.Cache,
            new CachedQueryResult("kept", database.Id, [], sql, tx.ReadTimestamp, QueryCacheStatus.Miss, HintTtlMs: 600_000, HintIsStrict: strict),
            collector, database.Options);

        tx.BeginDependencyCapture(collector);
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

        List<string> rows = [];
        await foreach (QueryResultRow row in runner.DrainAsync(cursor))
            rows.Add(Render(row));

        tx.EndDependencyCapture(collector);
        (QueryCacheStatus status, _) = await runner.FinalizeAsync();

        return (string.Join(",", rows), status, collector);
    }

    /// <summary>The entry that <see cref="Keep"/> stored for <paramref name="sql"/>, or null when it is gone.</summary>
    private protected static Task<(CachedQueryResult Result, QueryDependencySet Deps)?> Kept(DatabaseDescriptor database, string sql) =>
        database.Cache!.TryGetWithDepsAsync(database.Id, "kept", sql);

    /// <summary>The rows of the statement with every cache hint removed.</summary>
    protected static async Task<string> LiveRows(
        string dbname, DatabaseDescriptor database, CommandExecutor executor, string sql, Dictionary<string, ColumnValue>? parameters = null)
    {
        string live = System.Text.RegularExpressions.Regex.Replace(sql, @"\s*\{cache=[^}]*\}", "");

        return (await Select(dbname, database, executor, live, parameters)).Rows;
    }

    // The column name and the type are part of the text: two results that differ only in one of them differ.
    protected static string Render(QueryResultRow row) => string.Join("/", row.Row
        .OrderBy(cell => cell.Key, StringComparer.Ordinal)
        .Select(cell => $"{cell.Key}={Render(cell.Value)}"));

    private static string Render(ColumnValue value) => value.Type switch
    {
        ColumnType.String or ColumnType.Id => $"'{value.StrValue}'",
        ColumnType.Bool => value.BoolValue ? "true" : "false",
        ColumnType.Integer64 => value.LongValue.ToString(CultureInfo.InvariantCulture),
        ColumnType.Float64 => value.FloatValue.ToString("R", CultureInfo.InvariantCulture) + "f",
        ColumnType.Array => "[" + string.Join(";", (value.ArrayValues ?? []).Select(Render)) + "]",
        ColumnType.Jsonb or ColumnType.Bytes => Convert.ToHexString(value.BytesValue ?? []),
        ColumnType.Null => "NULL",
        _ => $"{value.Type}:{value.UuidHigh}:{value.LongValue}",
    };
}
