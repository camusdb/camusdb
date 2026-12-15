/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Statements that run while an edition block commits. A write that meets the pending change set of the block waits
/// for its publish and then resolves its table again. It selected its edition before the migration existed, so it
/// selects again, and the name it holds resolves in the previous edition.
/// </summary>
internal abstract partial class SchemaEditionScenarios
{
    /// <summary>
    /// The fault this test covers: the write resolved the old name against the shared schema after the publish, which
    /// has the new name only, and failed with <c>CADB0011</c>, which no client retries. The block is held after every
    /// node applied its pending entry. Writes of the previous edition and with no edition then start, wait for the
    /// publish, and must commit.
    /// </summary>
    [Test]
    public async Task WritesThroughTheOldName_ThatWaitForThePublishOfTheBlock_Commit()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateSeededAsync();

        KvTransaction block = await database.Transactions.BeginAsync();
        block.MarkSessionOwned();

        TaskCompletionSource announced = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Task commit;
        List<Task> writes = [];

        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(block, database.Name, "BEGIN EDITION 'v1'", null));
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(block, database.Name, "ALTER TABLE orders RENAME TO purchases", null));

            ((TransactionSchemaOverlay)block.SchemaChanges!).Committer.TestAtStep = async step =>
            {
                if (step != ChangeSetStep.Announced)
                    return;

                announced.TrySetResult();
                await release.Task;
            };

            commit = database.Transactions.CommitAsync(block);
            await announced.Task.WaitAsync(TimeSpan.FromSeconds(30));
            Assert.IsNotNull(database.SharedSchema.PendingChangeSet);

            writes.Add(WriteAs(executor, database, db + "@base", "INSERT INTO orders (id, total) VALUES (2, 20)"));
            writes.Add(WriteAs(executor, database, db + "@base", "UPDATE orders SET total = 11 WHERE id = 1"));
            writes.Add(WriteAs(executor, database, db, "INSERT INTO orders (id, total) VALUES (3, 30)"));

            // Each write waits for the publish.
            await Task.Delay(300);
            Assert.That(writes.Select(w => w.IsCompleted), Is.All.False);

            release.TrySetResult();
            await commit.WaitAsync(TimeSpan.FromSeconds(30));
            await Task.WhenAll(writes).WaitAsync(TimeSpan.FromSeconds(30));
        }
        finally
        {
            release.TrySetResult();
            await database.Transactions.RollbackIfNotCompletedAsync(block);
        }

        Dictionary<long, long> totals = (await QueryAs(executor, database, db + "@v1", "SELECT id, total FROM purchases"))
            .ToDictionary(r => r["id"].LongValue, r => r["total"].LongValue);
        Assert.That(totals, Is.EqualTo(new Dictionary<long, long> { [1] = 11, [2] = 20, [3] = 30 }));
    }
}
