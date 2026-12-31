/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// How often <see cref="ScanRowStage"/> runs the filter and what it decodes for a rejected row, which the
/// result of a query does not show.
/// </summary>
[NonParallelizable]
internal sealed class TestScanRowStage : BaseTest
{
    private const int Rows = 400;

    /// <summary>
    /// Feeds the stored rows of <c>docs</c> to a stage whose filter reads <c>num</c> and whose query also reads
    /// <c>body</c>, and keeps the rows with <c>num % 100 &lt; keptOfHundred</c>.
    /// </summary>
    private async Task<(List<QueryResultRow> kept, int filterRuns, int fullRowsFiltered)> RunAsync(
        int keptOfHundred, IReadOnlySet<string>? required, IReadOnlySet<string>? filterColumns, bool sharesEmptyRow = false)
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(null!, db, "CREATE TABLE docs (id INT64 PRIMARY KEY, num INT64, body STRING)", null));

        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db,
            $"INSERT INTO docs (id, num, body) SELECT g, g, 'body' || CAST(g AS STRING) FROM generate_series(0, {Rows - 1}) g", null));
        await database.Transactions.CommitAsync(tx);

        TableDescriptor table = await executor.OpenTable(new OpenTableTicket(db, "docs"));
        KvTransaction reader = await database.Transactions.BeginAsync();
        int filterRuns = 0, fullRows = 0;

        TableScanSpec spec = new()
        {
            Table = table,
            Ticket = new QueryTicket(reader, db, "docs", null, null, null, null, null, null, null, null),
            Options = database.Options,
            TxId = reader.TransactionId,
            SchemaVersion = table.Schema.Version,
            RequiredColumns = required,
            FilterColumns = filterColumns,
            Filter = null,
            KeepsRow = row =>
            {
                filterRuns++;
                if (row.Layout.IndexOf("body") >= 0)
                    fullRows++;

                return new(row.Layout.Count == 0 || row["num"].LongValue % 100 < keptOfHundred);
            },
            SharesEmptyRow = sharesEmptyRow,
        };

        ScanRowStage stage = new(spec);
        List<QueryResultRow> kept = [];

        await foreach ((ObjectIdValue rowId, System.ReadOnlyMemory<byte> data) in table.Store.ScanRows(reader, largeValues: spec.ScanFetch))
            await stage.AddAsync(rowId, data, kept, CancellationToken.None);

        await stage.FlushAsync(kept, CancellationToken.None);
        await database.Transactions.RollbackIfNotCompletedAsync(reader);

        return (kept, filterRuns, fullRows);
    }

    private static readonly HashSet<string> NumAndBody = ["num", "body"];

    private static readonly HashSet<string> Num = ["num"];

    /// <summary>
    /// The query can defer the fetch of <c>body</c>, but no row stores it out of line. Each row is then decoded
    /// once and filtered once.
    /// </summary>
    [Test]
    public async Task RowsWithNoLargeValue_ThatMostlyPass_AreDecodedAndFilteredOnce()
    {
        (List<QueryResultRow> kept, int filterRuns, int fullRows) = await RunAsync(98, NumAndBody, Num);

        Assert.That(kept.ConvertAll(row => row.Row["num"].LongValue), Is.EqualTo(Enumerable.Range(0, Rows).Where(n => n % 100 < 98).Select(n => (long)n)));
        Assert.That(kept.All(row => row.Row["body"].StrValue == "body" + row.Row["num"].LongValue), Is.True);
        Assert.That(filterRuns, Is.EqualTo(Rows));
        Assert.That(fullRows, Is.EqualTo(Rows));
    }

    /// <summary>With few kept rows, a rejected row is decoded with the filter columns only.</summary>
    [Test]
    public async Task RowsWithNoLargeValue_ThatMostlyFail_DecodeTheFilterColumnsFirst()
    {
        (List<QueryResultRow> kept, int filterRuns, int fullRows) = await RunAsync(5, NumAndBody, Num);

        Assert.That(kept.ConvertAll(row => row.Row["num"].LongValue), Is.EqualTo(Enumerable.Range(0, Rows).Where(n => n % 100 < 5).Select(n => (long)n)));
        Assert.That(kept.All(row => row.Row["body"].StrValue == "body" + row.Row["num"].LongValue), Is.True);
        Assert.That(filterRuns, Is.EqualTo(Rows));
        Assert.That(fullRows, Is.EqualTo(32), "only the rows read before the share of kept rows is known");
    }

    /// <summary>A scan that reads no column returns one shared row, and each result keeps its own row id.</summary>
    [Test]
    public async Task ScanWithNoColumn_SharesOneRow_OnlyWhenAsked()
    {
        (List<QueryResultRow> shared, _, _) = await RunAsync(100, new HashSet<string>(), null, sharesEmptyRow: true);
        Assert.That(shared.Select(row => row.RowId).Distinct().Count(), Is.EqualTo(Rows));
        Assert.That(shared.All(row => ReferenceEquals(row.Row, shared[0].Row)), Is.True);

        (List<QueryResultRow> own, _, _) = await RunAsync(100, new HashSet<string>(), null);
        Assert.That(own.All(row => ((QueryRow)row.Row).RowId.Equals(row.RowId)), Is.True, "a sort that spills reads the id from the row");
    }
}
