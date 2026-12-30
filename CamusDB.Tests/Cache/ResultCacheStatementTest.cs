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
using CamusDB.Core.Transactions;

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

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        Cache = new QueryResultCache(options, sweepIntervalMs: -1);

        return new(new CommandValidator(options), new CatalogsManager(logger), logger, options,
                   sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false, cache: Cache);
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
    /// Runs a statement with no hint and stores its rows as the cached path stores the rows of a hinted one:
    /// the same collector, runner, gate and eviction, with the text as the key. It serves the shapes that
    /// the cached path refuses, so a test can show what a write does to an entry of such a shape.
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
    private static string Render(QueryResultRow row) => string.Join("/", row.Row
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
