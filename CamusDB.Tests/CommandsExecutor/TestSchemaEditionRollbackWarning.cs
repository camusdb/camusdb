/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The warning of <c>ROLLBACK EDITION</c> names each object that the rollback dropped by its name in the new edition,
/// the edition whose application used it, and never by a hidden name that the rollback gave it on the way.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    private static readonly string[] BlockWithLosses =
    [
        "ALTER TABLE prices ADD COLUMN region string NOT NULL USING ('unknown')",
        "ALTER TABLE prices ALTER COLUMN total TYPE int64 USING (CAST(total * 100 AS int64)) DOWN USING (CAST(total AS float64) / 100)",
        "ALTER TABLE prices RENAME TO customer_prices",
        "CREATE TABLE regions (id int64 PRIMARY KEY)",
        "CREATE VIEW region_ids AS SELECT id FROM regions",
    ];

    private async Task<(string Db, DatabaseDescriptor Database, CommandExecutor Executor)> CreatePricesWithLossesAsync()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();
        await Ddl(executor, database, "CREATE TABLE prices (id int64 PRIMARY KEY, total float64 NULL)");
        await Write(executor, database, "INSERT INTO prices (id, total) VALUES (1, 12.5)");

        await Block(executor, database, "v2", BlockWithLosses);
        return (db, database, executor);
    }

    /// <summary>
    /// The fault this test covers: the warning named the new column of a type change by its hidden name
    /// (<c>orders.#moving_{id}</c>), because the rollback moves it to that name before the drop. Each dropped object is now
    /// named by kind and by its name in the new edition.
    /// </summary>
    [Test]
    public async Task Rollback_Warning_NamesEachDroppedObject_ByItsNameInTheNewEdition()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesWithLossesAsync();

        ExecuteDDLSQLResult result = await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v2'");

        Assert.AreEqual(
            "The rollback of edition 'v2' dropped what only that edition had: column customer_prices.region, table regions, " +
            "the new type of column customer_prices.total, view region_ids",
            result.Warning);
    }

    /// <summary>
    /// A rollback that stopped after it moved the renamed objects to hidden names, and runs again: the names of the new
    /// edition are gone from the schema, so the warning names each object by the name that the rollback gives it back.
    /// It still holds no hidden name.
    /// </summary>
    [Test]
    public async Task Rollback_Warning_OfASecondRun_HoldsNoHiddenName()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreatePricesWithLossesAsync();

        executor.EditionLifecycle.TestBeforeStep = step => step == "rollback:drop"
            ? throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, "test: the rollback stops before its drops")
            : Task.CompletedTask;
        try
        {
            await Refused(() => Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v2'"));
        }
        finally
        {
            executor.EditionLifecycle.TestBeforeStep = null;
        }

        Assert.AreEqual("RollingBack", (await Editions(executor, database))["v2"]["state"].StrValue);

        ExecuteDDLSQLResult result = await Lifecycle(executor, database, $"ALTER DATABASE {db} ROLLBACK EDITION 'v2'");

        Assert.AreEqual(
            "The rollback of edition 'v2' dropped what only that edition had: column prices.region, table regions, " +
            "the new type of column prices.total, view region_ids",
            result.Warning);

        Assert.AreEqual(12.5, (await Query(executor, database, "SELECT total FROM prices WHERE id = 1"))[0]["total"].FloatValue);
    }
}
