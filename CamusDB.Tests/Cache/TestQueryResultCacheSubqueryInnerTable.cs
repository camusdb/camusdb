/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cache;

/// <summary>
/// A cached result of a single-table query with a subquery in its <c>WHERE</c> depends on the
/// subquery's table as much as on the outer table. A committed write to the inner table changes the
/// answer of <c>IN</c>, <c>NOT IN</c>, <c>EXISTS</c> and <c>NOT EXISTS</c>, so the next read must not
/// be served the entry stored before it. Each form is run as a semi or anti join, which records the
/// inner table as a dependency of the entry, and through the general path: a materialized list, and a
/// body evaluated for each row, which bypasses the cache.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCacheSubqueryInnerTable : CommandsExecutor.BaseTest
{
    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        QueryResultCache cache = new(options, sweepIntervalMs: -1);
        CommandValidator validator = new(options);
        CatalogsManager catalogsManager = new(logger);
        return new(validator, catalogsManager, logger, options,
                   sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false,
                   cache: cache);
    }

    private static async Task Run(string dbname, DatabaseDescriptor database, CommandExecutor executor, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<string>> Ids(string dbname, CommandExecutor executor, string sql, CacheMetadataHolder? meta = null)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), dbname, sql, null), meta);

        List<string> ids = [];
        await foreach (QueryResultRow row in cursor)
            ids.Add(row.Row["id"].StrValue!);

        ids.Sort(string.CompareOrdinal);
        return ids;
    }

    /// <param name="sql">The query; it reads orders a, b and c and refunds of order b.</param>
    /// <param name="before">The ids it returns before the refund of order a.</param>
    /// <param name="after">The ids it returns after the refund of order a.</param>
    [TestCase("SELECT id FROM orders {cache=c} WHERE id IN (SELECT order_id FROM refunds)",
        "b", "a,b", TestName = "In_AsASemiJoin")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id NOT IN (SELECT order_id FROM refunds)",
        "a,c", "c", TestName = "NotIn_AsAnAntiJoin")]
    [TestCase("SELECT id FROM orders o {cache=c} WHERE EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = o.id)",
        "b", "a,b", TestName = "Exists_AsASemiJoin")]
    [TestCase("SELECT id FROM orders o {cache=c} WHERE NOT EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = o.id)",
        "a,c", "c", TestName = "NotExists_AsAnAntiJoin")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id IN (SELECT order_id FROM refunds GROUP BY order_id)",
        "b", "a,b", TestName = "In_AsAMaterializedList")]
    [TestCase("SELECT id FROM orders o {cache=c} WHERE NOT EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = o.id) OR o.id = 'z'",
        "a,c", "c", TestName = "NotExists_ForEachRow")]
    public async Task AWriteToTheInnerTable_IsSeenByTheNextRead(string sql, string before, string after)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Run(dbname, database, executor, "CREATE TABLE orders (id STRING NOT NULL PRIMARY KEY, amount INT64 NOT NULL)");
        await Run(dbname, database, executor, "CREATE TABLE refunds (id STRING NOT NULL PRIMARY KEY, order_id STRING NOT NULL)");
        await Run(dbname, database, executor, "INSERT INTO orders (id, amount) VALUES ('a', 1), ('b', 2), ('c', 3)");
        await Run(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES ('r1', 'b')");

        Assert.That(string.Join(",", await Ids(dbname, executor, sql)), Is.EqualTo(before), "the first read");
        CacheMetadataHolder second = new();
        Assert.That(string.Join(",", await Ids(dbname, executor, sql, second)), Is.EqualTo(before), "the second read, which the cache can serve");

        // A subquery that runs as a semi or anti join, or as a materialized list, keeps the statement
        // cacheable; one that runs for each row bypasses the cache.
        string status = second.Status == QueryCacheStatus.Bypass
            ? CacheMetadataHolder.ToBypassReasonString(second.BypassReason)!
            : CacheMetadataHolder.ToStatusString(second.Status);
        Assert.That(status, Is.EqualTo(sql.Contains(" OR ") ? "correlated-subquery" : "hit"), "the cache status of the second read");

        await Run(dbname, database, executor, "INSERT INTO refunds (id, order_id) VALUES ('r2', 'a')");

        Assert.That(string.Join(",", await Ids(dbname, executor, sql)), Is.EqualTo(after),
            "a read after a committed write to the inner table must see the write");
    }
}
