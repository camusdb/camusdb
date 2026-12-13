/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Queries.Spill;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A semi or anti join that spills its hash to partition files deletes them on every way out: at the end
/// of its rows, when the reader stops early, and when the statement is cancelled while it emits rows.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestSemiJoinSpillCleanup : SharedNodeBaseTest
{
    private string _dataDir = null!;

    [SetUp]
    public void SetUpSpill()
    {
        _dataDir = Path.Combine(Path.GetTempPath(), "camusdb_semi_spill_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_dataDir);

        SpillFileManager.AcquireInstanceLock(_dataDir);
    }

    [TearDown]
    public void TearDownSpill()
    {
        SpillFileManager.ReleaseInstanceLock();

        try { Directory.Delete(_dataDir, recursive: true); } catch { }
    }

    private const string NotExists = "SELECT o.id FROM o WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.k = o.k)";

    private async Task<(string Name, DatabaseDescriptor Database, CommandExecutor Executor)> SetupAsync()
    {
        // One row passes the threshold, so the build of the inner side spills.
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(
            Options with { SpillEnabled = true, ForceSpillThresholdRows = 1, DataDirectory = _dataDir, AutoAnalyzeEnabled = false });

        await Run(database, executor, dbname, "CREATE TABLE o (id int64 PRIMARY KEY, k int64)", ddl: true);
        await Run(database, executor, dbname, "CREATE TABLE s (id int64 PRIMARY KEY, k int64)", ddl: true);

        string outer = string.Join(", ", Enumerable.Range(1, 200).Select(i => $"({i}, {i % 50})"));
        await Run(database, executor, dbname, $"INSERT INTO o (id, k) VALUES {outer}");

        string inner = string.Join(", ", Enumerable.Range(1, 40).Select(i => $"({i}, {i})"));
        await Run(database, executor, dbname, $"INSERT INTO s (id, k) VALUES {inner}");

        return (dbname, database, executor);
    }

    private static async Task Run(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql, bool ddl = false)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();

        if (ddl)
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));
        else
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));

        await database.Transactions.CommitAsync(tx);
    }

    private string[] SpillFiles() => Directory.GetFiles(_dataDir, "*.spill", SearchOption.AllDirectories);

    [Test]
    public async Task SpilledAntiJoin_DeletesItsFilesAtTheEnd()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction tx = KvTransaction.CreateReadOnly();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, NotExists, null));
        List<QueryResultRow> rows = await cursor.ToListAsync();

        // k = 0 and k = 41..49 have no inner row: 4 outer rows for each of the 10 values.
        Assert.That(rows, Has.Count.EqualTo(40));
        Assert.That(SpillFiles(), Is.Empty);
    }

    [Test]
    public async Task SpilledAntiJoin_DeletesItsFilesWhenTheReaderStopsEarly()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        KvTransaction tx = KvTransaction.CreateReadOnly();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, NotExists, null));

        await using (IAsyncEnumerator<QueryResultRow> reader = cursor.GetAsyncEnumerator())
        {
            Assert.That(await reader.MoveNextAsync(), Is.True);
        }

        Assert.That(SpillFiles(), Is.Empty);
    }

    [Test]
    public async Task SpilledAntiJoin_DeletesItsFilesWhenCancelled()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        using CancellationTokenSource cancellation = new();
        KvTransaction tx = KvTransaction.CreateReadOnly();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(tx, dbname, NotExists, null, cancellationToken: cancellation.Token));

        Assert.That(async () =>
        {
            await foreach (QueryResultRow _ in cursor)
                cancellation.Cancel();
        }, Throws.InstanceOf<OperationCanceledException>());

        Assert.That(SpillFiles(), Is.Empty);
    }
}
