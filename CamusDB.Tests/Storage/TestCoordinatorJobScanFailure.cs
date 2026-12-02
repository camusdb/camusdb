/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Tests.CommandsExecutor;

namespace CamusDB.Tests.Storage;

/// <summary>
/// The scan that lists the schema change jobs of a database, when Kahuna gives up on a page. A statement
/// that adds a constraint runs this scan, and a page stays unanswered while the leader of the meta
/// bucket's partition is stopped. The statement must then end with the retryable code.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestCoordinatorJobScanFailure : BaseTest
{
    [Test]
    public async Task JobScan_ThatKahunaGivesUpOn_IsARetryableRefusal()
    {
        (_, DatabaseDescriptor database, CommandExecutor _) = await CreateDatabase();

        FailingScanKahuna failing = new(database.Kahuna.Kahuna, KeyValueResponseType.MustRetry);

        CamusDBException? refusal = Assert.ThrowsAsync<CamusDBException>(async () =>
        {
            await foreach (PersistedCoordinatorJob _ in CoordinatorJobStore.ScanJobRecordsAsync(
                failing, database.Id, database.Name, null, null))
            {
            }
        });

        Assert.That(refusal!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry));
        Assert.That(refusal.Message, Does.Contain($"schema change jobs of database '{database.Name}'"));
    }

    [Test]
    public async Task JobScan_ThatKahunaAnswers_ListsTheJobRecords()
    {
        (_, DatabaseDescriptor database, CommandExecutor _) = await CreateDatabase();

        // The same wrapper with no failure: the scan reaches the store and finds no job in a new database.
        FailingScanKahuna passing = new(database.Kahuna.Kahuna, failWith: null);
        List<PersistedCoordinatorJob> jobs = [];

        await foreach (PersistedCoordinatorJob job in CoordinatorJobStore.ScanJobRecordsAsync(
            passing, database.Id, database.Name, null, null))
            jobs.Add(job);

        Assert.That(jobs, Is.Empty);
        Assert.That(passing.Scans, Is.EqualTo(1), "the listing went through the wrapper");
    }

    /// <summary>Test-only: a node whose range scans fail with the given answer, or pass through when it is null.</summary>
    private sealed class FailingScanKahuna(IKahuna inner, KeyValueResponseType? failWith) : DelegatingKahuna(inner)
    {
        public int Scans { get; private set; }

        public override IAsyncEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)> LocateAndScanRange(
            HLCTimestamp txId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive,
            int pageSize, HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken ct,
            string coordinatorKey = "", TransactionOperationId operationId = default,
            KeyValueScanObservationSink? observations = null, KeyValueReadMode readMode = KeyValueReadMode.Default)
        {
            Scans++;

            if (failWith is KeyValueResponseType type)
                return FailingScan(prefix, type, ct);

            return inner.LocateAndScanRange(
                txId, prefix, startKey, startInclusive, endKey, endInclusive, pageSize, readTimestamp, durability, ct,
                coordinatorKey, operationId, observations, readMode);
        }

        private static async IAsyncEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)> FailingScan(
            string prefix, KeyValueResponseType type, [EnumeratorCancellation] CancellationToken ct)
        {
            await Task.Yield();
            throw new KahunaServerException(
                $"Range scan page over '{prefix}' did not settle within 5000 ms (last response: {type}); a key in the page may hold an unresolved write intent. Retry the scan.",
                type);
#pragma warning disable CS0162 // unreachable: the iterator must contain a yield to be an iterator
            yield break;
#pragma warning restore CS0162
        }
    }
}
