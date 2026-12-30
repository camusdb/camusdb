
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Storage;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The statements of a transaction whose session close gets no answer: a cached query of a written table runs
/// again, and the tables that the transaction recorded cover every key that the coordinator has.
/// </summary>
[TestFixture]
public sealed class TestCommitWithoutCloseAnswerSql : CommandsExecutor.BaseTest
{
    private QueryResultCache? cache;

    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        // The results live longer than the test, so only an eviction can remove one.
        cache = new QueryResultCache(options with { QueryResultCacheDefaultTtlMs = 600_000 }, sweepIntervalMs: -1);

        return new(new CommandValidator(options), new CatalogsManager(logger), logger, options,
                   sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false, cache: cache);
    }

    /// <summary>Keeps the working set that the node answers to a close, and hides it from the commit.</summary>
    private sealed class HiddenCloseKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        internal List<string> ServerKeys { get; } = [];

        public override async Task<(KeyValueResponseType, TransactionWorkingSet?)> LocateAndCloseTransaction(
            string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken)
        {
            (KeyValueResponseType type, TransactionWorkingSet? set) =
                await base.LocateAndCloseTransaction(coordinatorKey, transactionId, cancellationToken);

            Assert.That(type, Is.EqualTo(KeyValueResponseType.Set));
            ServerKeys.AddRange(set!.ModifiedKeys.Select(k => k.Key!));

            return (KeyValueResponseType.MustRetry, null);
        }
    }

    private static async Task RunAsync(CommandExecutor executor, KvTransaction tx, string dbname, string sql, bool ddl = false)
    {
        ExecuteSQLTicket ticket = new(tx, dbname, sql, null);

        if (ddl)
            await executor.ExecuteDDLSQL(ticket);
        else
            await executor.ExecuteNonSQLQuery(ticket);
    }

    private static async Task<(QueryCacheStatus Status, int Rows)> SelectAsync(CommandExecutor executor, string dbname, string sql)
    {
        CacheMetadataHolder meta = new();
        (_, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), dbname, sql, null), meta);

        int rows = 0;
        await foreach (QueryResultRow _ in cursor)
            rows++;

        return (meta.Status, rows);
    }

    [Test]
    public async Task WritesOfEachKind_AreCoveredByTheRecordedTables_AndEvictTheirResults()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        foreach (string table in new[] { "a", "b", "untouched" })
        {
            await RunAsync(executor, await database.Transactions.BeginAsync(), dbname,
                $"CREATE TABLE {table} (id INT64 PRIMARY KEY NOT NULL, code INT64 NOT NULL, note STRING)", ddl: true);
            await RunAsync(executor, await database.Transactions.BeginAsync(), dbname, $"CREATE INDEX by_code ON {table} (code)", ddl: true);
        }

        KvTransaction seed = await database.Transactions.BeginAsync();
        foreach (string table in new[] { "a", "b", "untouched" })
            await RunAsync(executor, seed, dbname, $"INSERT INTO {table} (id, code, note) VALUES (1, 10, 'x'), (2, 20, 'y')");
        await database.Transactions.CommitAsync(seed);

        string[] queries =
        [
            "SELECT * FROM a{cache=a_rows}",
            "SELECT code FROM a{cache=a_index} WHERE code >= 10",
            "SELECT * FROM b{cache=b_rows}",
            "SELECT * FROM untouched{cache=u_rows}",
        ];

        foreach (string query in queries)
        {
            Assert.That((await SelectAsync(executor, dbname, query)).Status, Is.EqualTo(QueryCacheStatus.Miss), query);
            Assert.That((await SelectAsync(executor, dbname, query)).Status, Is.EqualTo(QueryCacheStatus.Hit), query);
        }

        HiddenCloseKahuna kahuna = new(database.Kahuna.Kahuna);
        using KvTransactionsManager transactions = new(kahuna, Options, cache: cache);

        KvTransaction tx = await transactions.BeginAsync();
        await RunAsync(executor, tx, dbname, "INSERT INTO a (id, code, note) VALUES (3, 30, 'z')");
        await RunAsync(executor, tx, dbname, "UPDATE a SET code = 11 WHERE id = 1");
        await RunAsync(executor, tx, dbname, "DELETE FROM b WHERE id = 2");
        await RunAsync(executor, tx, dbname, "INSERT INTO b (id, code, note) SELECT id + 100, code, note FROM untouched");
        await transactions.CommitAsync(tx);

        Assert.That(kahuna.ServerKeys, Is.Not.Empty);
        HashSet<string> recorded = [.. tx.GetWrittenRowKeySpaces().Select(TableOf)];
        Assert.That(kahuna.ServerKeys.Where(k => k.Contains('|')).Select(TableOf).Distinct(), Is.EquivalentTo(recorded));

        Assert.That(await SelectAsync(executor, dbname, queries[0]), Is.EqualTo((QueryCacheStatus.Miss, 3)));
        Assert.That(await SelectAsync(executor, dbname, queries[1]), Is.EqualTo((QueryCacheStatus.Miss, 3)));
        Assert.That(await SelectAsync(executor, dbname, queries[2]), Is.EqualTo((QueryCacheStatus.Miss, 3)));
        Assert.That(await SelectAsync(executor, dbname, queries[3]), Is.EqualTo((QueryCacheStatus.Hit, 2)));
    }

    // "{dbId}:{tableId}" of a key or a key space of a table.
    private static string TableOf(string key) => key[..key.IndexOf('|')];
}
