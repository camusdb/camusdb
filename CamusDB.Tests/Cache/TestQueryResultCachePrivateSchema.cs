
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Threading.Tasks;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The result cache beside a transaction that has a staged schema change. Only that transaction reads its private
/// schema, so an eviction that it asks for must reach the entries that all other requests share.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCachePrivateSchema : ResultCacheStatementTest
{
    private const string Cached = "SELECT id, amount FROM orders {cache=fam} WHERE id = 'a'";

    [TestCase("EVICT CACHE ALL")]
    [TestCase("EVICT CACHE 'fam'")]
    public async Task EvictCache_InATransactionWithAStagedSchemaChange_EvictsForEveryReader(string evict)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        await Select(db, database, executor, Cached);
        Assert.That((await Select(db, database, executor, Cached)).Status, Is.EqualTo(QueryCacheStatus.Hit));

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();

        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "CREATE TABLE scratch (id INT64 PRIMARY KEY)", null));
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, evict, null));

            Assert.That((await Select(db, database, executor, Cached)).Status, Is.EqualTo(QueryCacheStatus.Miss));
            Assert.That((await Select(db, database, executor, Cached)).Status, Is.EqualTo(QueryCacheStatus.Hit), "the staged schema change stops no other reader");
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    [Test]
    public async Task AStatementOfTheTransactionWithAStagedSchemaChange_ReadsLive()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        await Select(db, database, executor, Cached);

        KvTransaction tx = await database.Transactions.BeginAsync();
        tx.MarkSessionOwned();

        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "CREATE TABLE scratch (id INT64 PRIMARY KEY)", null));

            Read inside = await Select(db, database, executor, Cached, tx: tx);
            Assert.That((inside.Status, inside.Reason), Is.EqualTo((QueryCacheStatus.Bypass, "in-transaction")));
            Assert.That((await Select(db, database, executor, "EXPLAIN " + Cached, tx: tx)).Rows, Does.Contain("eligible=false, reason=in-transaction"));
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }
}
