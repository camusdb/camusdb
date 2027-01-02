
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The result cache during a live edition migration. A statement of the previous edition uses no entry, and an
/// eviction that is sent from the previous edition still removes the entries of every other reader.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private const string CachedOrder = "SELECT id FROM orders {cache=fam} WHERE id = 1";

    [TestCase("", "EVICT CACHE ALL")]
    [TestCase("", "EVICT CACHE 'fam'")]
    [TestCase("@base", "EVICT CACHE ALL")]
    [TestCase("@v1", "EVICT CACHE ALL")]
    public async Task EvictCache_DuringAMigration_EvictsWhenItReturns(string edition, string evict)
    {
        nextEngineResultCache = new QueryResultCache(Options, sweepIntervalMs: -1);
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Block(executor, database, "v1", RenameAmountIndex);
        await WarmAsync(executor, db + "@v1", CachedOrder);

        await WriteAs(executor, database, db + edition, evict);

        (_, CacheMetadataHolder after) = await CachedIdsAs(executor, db + "@v1", CachedOrder);
        Assert.AreNotEqual(QueryCacheStatus.Hit, after.Status);
    }

    [Test]
    public async Task AStatementOfThePreviousEdition_BypassesTheCache_AndSaysWhy()
    {
        nextEngineResultCache = new QueryResultCache(Options, sweepIntervalMs: -1);
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesAsync();

        await Block(executor, database, "v1", RenameAmountIndex);
        await WarmAsync(executor, db + "@v1", CachedOrder);

        (long[] ids, CacheMetadataHolder previous) = await CachedIdsAs(executor, db + "@base", CachedOrder);
        CollectionAssert.AreEqual(new long[] { 1 }, ids);
        Assert.AreEqual((QueryCacheStatus.Bypass, QueryCacheBypassReason.PreviousEdition), (previous.Status, previous.BypassReason));
        Assert.AreEqual("previous-edition", CacheMetadataHolder.ToBypassReasonString(previous.BypassReason));

        Assert.That(await ExplainCacheRow(db + "@base"), Does.Contain("eligible=false, reason=previous-edition"));
        Assert.That(await ExplainCacheRow(db + "@v1"), Does.Contain("eligible=true"));

        async Task<string> ExplainCacheRow(string name)
        {
            foreach (var row in await QueryAs(executor, database, name, "EXPLAIN " + CachedOrder))
            {
                if (row["node"].StrValue == "cache")
                    return row["detail"].StrValue!;
            }

            throw new InvalidOperationException("EXPLAIN gave no cache row");
        }
    }
}
