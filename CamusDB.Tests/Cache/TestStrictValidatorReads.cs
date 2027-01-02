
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
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Storage.Kv;
using CamusDB.Tests.Storage;
using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// What the check of a strict entry reads from the store, and what it finds there. The keys have the shape of the keys
/// of a table, and no table exists.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestStrictValidatorReads
{
    private const string Rows = "db:t|r";

    private const string Index = "db:t|i:ix";

    private sealed class CountingKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        internal int Scans, RowBatches, IntervalBatches;

        public override IAsyncEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)> LocateAndScanRange(
            HLCTimestamp txId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int pageSize,
            HLCTimestamp readTimestamp, KeyValueDurability durability, CancellationToken ct, string coordinatorKey = "",
            TransactionOperationId operationId = default, KeyValueScanObservationSink? observations = null,
            KeyValueReadMode readMode = KeyValueReadMode.Default)
        {
            Scans++;
            return base.LocateAndScanRange(
                txId, prefix, startKey, startInclusive, endKey, endInclusive, pageSize, readTimestamp, durability, ct, coordinatorKey,
                operationId, observations, readMode);
        }

        public override Task<KeyValueProbeResult[]> LocateAndTryProbeMany(
            HLCTimestamp transactionId, HLCTimestamp readTimestamp, IReadOnlyList<string> keys, KeyValueProbeLock lockMode, int expiresMs,
            KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "",
            TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default)
        {
            RowBatches++;
            return base.LocateAndTryProbeMany(
                transactionId, readTimestamp, keys, lockMode, expiresMs, durability, cancellationToken, coordinatorKey, operationId, readMode, intentWait);
        }

        public override Task<KeyValueProbeRangeResult[]> LocateAndTryProbeManyRanges(
            HLCTimestamp transactionId, HLCTimestamp readTimestamp, string prefix, IReadOnlyList<KeyValueProbeRange> seeks, KeyValueProbeLock lockMode,
            int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "",
            TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default)
        {
            IntervalBatches++;
            return base.LocateAndTryProbeManyRanges(
                transactionId, readTimestamp, prefix, seeks, lockMode, expiresMs, durability, cancellationToken, coordinatorKey, operationId, readMode);
        }
    }

    private EmbeddedKahuna node = null!;

    private CountingKahuna kahuna = null!;

    private HLCTimestamp snapshot;

    /// <summary>600 rows and 600 index keys, all from before the snapshot.</summary>
    [SetUp]
    public async Task StartAsync()
    {
        node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync("strict/warmup", CancellationToken.None);
        kahuna = new(node.Kahuna);

        for (int i = 0; i < 600; i++)
        {
            await SetAsync(Row(i));
            await SetAsync(Entry(i));
        }

        snapshot = node.Clock.Now();
    }

    [TearDown]
    public async Task StopAsync() => await node.DisposeAsync();

    private static string Row(int i) => $"{Rows}/{i:D4}";

    private static string Entry(int i) => $"{Index}/{i:D4}";

    private async Task SetAsync(string key)
    {
        KeyValueWriteAnswer answer = await node.Kahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, key, [1], null, -1, KeyValueFlags.Set, 0, KeyValueDurability.Persistent, CancellationToken.None);
        Assert.That(answer.Type, Is.EqualTo(KeyValueResponseType.Set));
    }

    private async Task DeleteAsync(string key)
    {
        KeyValueWriteAnswer answer = await node.Kahuna.LocateAndTryDeleteKeyValue(
            HLCTimestamp.Zero, key, KeyValueDurability.Persistent, CancellationToken.None);
        Assert.That(answer.Type, Is.EqualTo(KeyValueResponseType.Deleted));
    }

    private async Task<StrictValidation> CheckAsync(QueryDependencySet deps, int maxKeys = 10_000)
    {
        kahuna.Scans = kahuna.RowBatches = kahuna.IntervalBatches = 0;

        return await StrictValidator.ValidateAsync(
            new CachedQueryResult("c", "db", [], "fp", snapshot, QueryCacheStatus.Miss, HintIsStrict: true),
            deps, CamusDBOptions.Default with { QueryResultCacheStrictValidationMaxKeys = maxKeys }, kahuna, CancellationToken.None);
    }

    private static QueryDependencySet IndexDeps(IEnumerable<int> rows, params KeyInterval[] intervals) =>
        new([Index], [.. rows.Select(Row)], []) { IndexReads = new Dictionary<string, IReadOnlyList<KeyInterval>> { [Index] = intervals } };

    [Test]
    public async Task ALookup_CostsTwoSmallReads_WhateverTheSizeOfTheTable()
    {
        QueryDependencySet deps = IndexDeps([7], KeyInterval.Of(Entry(7)));

        Assert.That(await CheckAsync(deps, maxKeys: 2), Is.EqualTo(StrictValidation.Valid));
        Assert.That((kahuna.RowBatches, kahuna.IntervalBatches, kahuna.Scans), Is.EqualTo((1, 1, 0)));
        Assert.That(await CheckAsync(deps, maxKeys: 1), Is.EqualTo(StrictValidation.LimitReached));

        await SetAsync(Entry(8));
        await SetAsync(Row(8));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Valid), "another row");

        await SetAsync(Row(7));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Stale));
    }

    /// <summary>A lookup that found nothing rests on an absent key.</summary>
    [Test]
    public async Task ALookupWithNoRow_IsValidUntilTheKeyAppears()
    {
        QueryDependencySet deps = IndexDeps([], KeyInterval.Of(Entry(7_000)));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Valid));

        await SetAsync(Entry(7_000));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Stale));
    }

    /// <summary>The batch returns the first keys of an interval, and a scan reads the others.</summary>
    [TestCase(100, true, TestName = "ALongInterval_FindsAChange(first key)")]
    [TestCase(350, true, TestName = "ALongInterval_FindsAChange(key in the middle)")]
    [TestCase(399, true, TestName = "ALongInterval_FindsAChange(last key)")]
    [TestCase(99, false, TestName = "ALongInterval_FindsAChange(key before it)")]
    [TestCase(400, false, TestName = "ALongInterval_FindsAChange(key at the open end)")]
    public async Task ALongInterval(int changed, bool stale)
    {
        QueryDependencySet deps = IndexDeps([], KeyInterval.Of(Entry(5)), new(Entry(100), true, Entry(400), false));
        Assert.That(await CheckAsync(deps, maxKeys: 301), Is.EqualTo(StrictValidation.Valid));
        Assert.That((kahuna.IntervalBatches, kahuna.Scans), Is.EqualTo((1, 1)));
        Assert.That(await CheckAsync(deps, maxKeys: 300), Is.EqualTo(StrictValidation.LimitReached));

        await SetAsync(Entry(changed));
        Assert.That(await CheckAsync(deps), Is.EqualTo(stale ? StrictValidation.Stale : StrictValidation.Valid));
    }

    [Test]
    public async Task ManyIntervalsAndRows_AreReadInBatches()
    {
        QueryDependencySet deps = IndexDeps(Enumerable.Range(0, 600), [.. Enumerable.Range(0, 600).Select(i => KeyInterval.Of(Entry(i)))]);

        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Valid));
        Assert.That((kahuna.RowBatches, kahuna.IntervalBatches, kahuna.Scans), Is.EqualTo((2, 2, 0)));

        await DeleteAsync(Row(599));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Stale), "the last row of the last batch");

        await SetAsync(Entry(599));
        Assert.That(await CheckAsync(IndexDeps([], [.. Enumerable.Range(0, 600).Select(i => KeyInterval.Of(Entry(i)))])), Is.EqualTo(StrictValidation.Stale));
    }

    /// <summary>The scan of a table returns every row, so the rows of the entry need no read of their own.</summary>
    [Test]
    public async Task AScannedTable_IsReadOneTime_AndShowsADeletedRow()
    {
        QueryDependencySet deps = new([Rows], [Row(3), Row(4)], []);

        Assert.That(await CheckAsync(deps, maxKeys: 600), Is.EqualTo(StrictValidation.Valid));
        Assert.That((kahuna.RowBatches, kahuna.IntervalBatches, kahuna.Scans), Is.EqualTo((0, 0, 1)));
        Assert.That(await CheckAsync(deps, maxKeys: 599), Is.EqualTo(StrictValidation.LimitReached));

        await DeleteAsync(Row(500));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Valid), "the entry does not rest on this row");

        await DeleteAsync(Row(4));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Stale));
    }

    /// <summary>An index with no interval, for example one with too many of them, is read whole.</summary>
    [Test]
    public async Task AnIndexWithNoIntervals_IsReadWhole()
    {
        QueryDependencySet deps = new([Index], [Row(3)], []);
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Valid));
        Assert.That((kahuna.RowBatches, kahuna.IntervalBatches, kahuna.Scans), Is.EqualTo((1, 0, 1)));

        await SetAsync(Entry(590));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Stale));
    }
}
