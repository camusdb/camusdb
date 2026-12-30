/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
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
/// A hinted <c>SELECT</c> that cannot use the cache says so in the response: without that, the response looks like
/// the response of a statement with no hint. The case here is a read inside an explicit transaction that can write,
/// which must read live storage and reports <c>bypass</c> with the reason <c>in-transaction</c>.
/// </summary>
[TestFixture]
public sealed class TestQueryResultCacheBypassSurface : CommandsExecutor.BaseTest
{
    private QueryResultCache? _cache;

    /// <summary>
    /// Every engine this fixture builds gets its own cache, and honours <paramref name="options"/>.
    /// The options-taking overload is the one to override: the parameterless factory routes through it,
    /// so a test that asks for particular cache limits still gets the injected cache.
    /// </summary>
    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        _cache = new QueryResultCache(options, sweepIntervalMs: -1);
        CommandValidator validator = new(options);
        CatalogsManager catalogsManager = new(logger);
        return new(validator, catalogsManager, logger, options,
                   sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false,
                   cache: _cache);
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static async Task SetupTables(string dbname, DatabaseDescriptor db, CommandExecutor exec)
    {
        KvTransaction tx = await db.Transactions.BeginAsync();
        await exec.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname,
            "CREATE TABLE orders (id STRING NOT NULL PRIMARY KEY, amount int64 NOT NULL)", null));
        await exec.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname,
            "CREATE TABLE items (id STRING NOT NULL PRIMARY KEY, label STRING NOT NULL)", null));

        KvTransaction ins = await db.Transactions.BeginAsync();
        await exec.ExecuteNonSQLQuery(new ExecuteSQLTicket(ins, dbname,
            "INSERT INTO orders (id, amount) VALUES (\"o1\", 100)", null));
        await exec.ExecuteNonSQLQuery(new ExecuteSQLTicket(ins, dbname,
            "INSERT INTO items (id, label) VALUES (\"o1\", \"widget\")", null));
        await db.Transactions.CommitAsync(ins);
    }

    [Test]
    public async Task HintedExplicitTransaction_BypassesWithInTransactionReason()
    {
        (string dbname, DatabaseDescriptor db, CommandExecutor exec) = await CreateDatabase();
        await SetupTables(dbname, db, exec);

        // Use an explicit read-write transaction (not an autocommit read).
        var meta = new CacheMetadataHolder();
        KvTransaction tx = await db.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await exec.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, dbname,
                    "SELECT * FROM orders{cache=tx_test}", null), meta);
            await foreach (QueryResultRow _ in cursor) { }
        }
        finally
        {
            await db.Transactions.RollbackAsync(tx);
        }

        Assert.That(meta.CacheName, Is.EqualTo("tx_test"),
            "cacheName must be set so the hint is visible in the response");
        Assert.That(meta.Status, Is.EqualTo(QueryCacheStatus.Bypass),
            "a hinted query inside an explicit transaction must bypass the result cache");
        Assert.That(meta.BypassReason, Is.EqualTo(QueryCacheBypassReason.InTransaction),
            "bypass reason must be InTransaction");
        Assert.That(CacheMetadataHolder.ToBypassReasonString(meta.BypassReason), Is.EqualTo("in-transaction"),
            "the wire string surfaced in the JSON envelope must be \"in-transaction\"");
    }
}
