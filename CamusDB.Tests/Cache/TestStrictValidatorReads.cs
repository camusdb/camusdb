
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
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

        /// <summary>The keys that the store returned to the check.</summary>
        internal int KeysReturned;

        /// <summary>Runs before the read with this number, counted over every kind of read from zero.</summary>
        internal Dictionary<int, Func<Task>> BeforeRead { get; } = [];

        /// <summary>When set, the store answers every read with it and reads nothing.</summary>
        internal KeyValueResponseType? Refusal;

        private int reads;

        internal void Reset()
        {
            Scans = RowBatches = IntervalBatches = KeysReturned = reads = 0;
        }

        private Task NextReadAsync() => BeforeRead.Remove(reads++, out Func<Task>? write) ? write() : Task.CompletedTask;

        public override async IAsyncEnumerable<(string Key, ReadOnlyKeyValueEntry Entry)> LocateAndScanRange(
            HLCTimestamp txId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive, int pageSize,
            HLCTimestamp readTimestamp, KeyValueDurability durability, [EnumeratorCancellation] CancellationToken ct, string coordinatorKey = "",
            TransactionOperationId operationId = default, KeyValueScanObservationSink? observations = null,
            KeyValueReadMode readMode = KeyValueReadMode.Default)
        {
            Scans++;

            if (Refusal is { } refusal)
                throw new KahunaServerException("the page is refused", refusal);

            await using IAsyncEnumerator<(string Key, ReadOnlyKeyValueEntry Entry)> items = base.LocateAndScanRange(
                txId, prefix, startKey, startInclusive, endKey, endInclusive, pageSize, readTimestamp, durability, ct, coordinatorKey,
                operationId, observations, readMode).GetAsyncEnumerator(ct);

            List<(string Key, ReadOnlyKeyValueEntry Entry)> page = [];

            do
            {
                page.Clear();
                await NextReadAsync();

                while (page.Count < pageSize && await items.MoveNextAsync())
                    page.Add(items.Current);

                KeysReturned += page.Count;

                foreach ((string Key, ReadOnlyKeyValueEntry Entry) item in page)
                    yield return item;
            }
            while (page.Count == pageSize);
        }

        public override async Task<KeyValueProbeResult[]> LocateAndTryProbeMany(
            HLCTimestamp transactionId, HLCTimestamp readTimestamp, IReadOnlyList<string> keys, KeyValueProbeLock lockMode, int expiresMs,
            KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "",
            TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default, KeyValueIntentWait intentWait = default)
        {
            RowBatches++;
            KeysReturned += keys.Count;
            await NextReadAsync();

            if (Refusal is { } refusal)
                return [.. keys.Select(_ => new KeyValueProbeResult(refusal, null, HLCTimestamp.Zero, false))];

            return await base.LocateAndTryProbeMany(
                transactionId, readTimestamp, keys, lockMode, expiresMs, durability, cancellationToken, coordinatorKey, operationId, readMode, intentWait);
        }

        public override async Task<KeyValueProbeRangeResult[]> LocateAndTryProbeManyRanges(
            HLCTimestamp transactionId, HLCTimestamp readTimestamp, string prefix, IReadOnlyList<KeyValueProbeRange> seeks, KeyValueProbeLock lockMode,
            int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, string coordinatorKey = "",
            TransactionOperationId operationId = default, KeyValueReadMode readMode = KeyValueReadMode.Default)
        {
            IntervalBatches++;
            await NextReadAsync();

            if (Refusal is { } refusal)
                return [.. seeks.Select(_ => new KeyValueProbeRangeResult(refusal, [], false, null, HLCTimestamp.Zero, false))];

            KeyValueProbeRangeResult[] answers = await base.LocateAndTryProbeManyRanges(
                transactionId, readTimestamp, prefix, seeks, lockMode, expiresMs, durability, cancellationToken, coordinatorKey, operationId, readMode);
            KeysReturned += answers.Sum(answer => answer.Items.Count);
            return answers;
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
        kahuna.Reset();

        return await StrictValidator.ValidateAsync(
            new CachedQueryResult("c", "db", [], "fp", snapshot, QueryCacheStatus.Miss, HintIsStrict: true),
            deps, node.Clock.Now(), CamusDBOptions.Default with { QueryResultCacheStrictValidationMaxKeys = maxKeys }, kahuna, CancellationToken.None);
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

    // ── One read time ─────────────────────────────────────────────────────────

    private const string OtherIndex = "db:u|i:ix";

    private static QueryDependencySet EmptyLookups(string first, string second) =>
        new([Index, OtherIndex], [], [])
        {
            IndexReads = new Dictionary<string, IReadOnlyList<KeyInterval>> { [Index] = [KeyInterval.Of(first)], [OtherIndex] = [KeyInterval.Of(second)] }
        };

    /// <summary>
    /// The result of the entry is empty, and it was not correct at any moment of the check: the key of the second
    /// index is there when the check begins, and the key of the first one comes before that key goes. A read of the
    /// latest values finds both places empty.
    /// </summary>
    [Test]
    public async Task AKeyThatGoesDuringTheCheck_IsFound_WhenItWasThereAtItsStart()
    {
        string first = Entry(9_000), second = $"{OtherIndex}/9000";
        QueryDependencySet deps = EmptyLookups(first, second);
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Valid));

        await SetAsync(second);

        kahuna.BeforeRead[1] = async () =>
        {
            await SetAsync(first);
            await DeleteAsync(second);
        };

        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Stale));
        Assert.That(kahuna.BeforeRead, Is.Empty, "the writes ran between the two reads");
    }

    /// <summary>The same writes, with both keys in one interval that the check reads in several parts.</summary>
    [TestCase(1, TestName = "AKeyThatGoesDuringTheCheck_IsFoundInALaterPart(scan after the batch)")]
    [TestCase(2, TestName = "AKeyThatGoesDuringTheCheck_IsFoundInALaterPart(second page of the scan)")]
    public async Task AKeyThatGoesDuringTheCheck_IsFoundInALaterPart(int read)
    {
        QueryDependencySet deps = IndexDeps([], new KeyInterval(Entry(0), true, Entry(600), false));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Valid));
        Assert.That((kahuna.IntervalBatches, kahuna.Scans), Is.EqualTo((1, 1)));

        // Keys that are between two others, at the start and at the end of the interval.
        string early = Entry(3) + "a", late = Entry(590) + "a";
        await SetAsync(late);

        kahuna.BeforeRead[read] = async () =>
        {
            await SetAsync(early);
            await DeleteAsync(late);
        };

        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Stale));
        Assert.That(kahuna.BeforeRead, Is.Empty);
    }

    /// <summary>
    /// The check answers for the moment at which it began. A write that commits after that moment is later than the
    /// statement, which is as correct as a live read at that moment.
    /// </summary>
    [Test]
    public async Task AWriteAfterTheStartOfTheCheck_IsLaterThanTheStatement()
    {
        QueryDependencySet deps = IndexDeps([7], KeyInterval.Of(Entry(7)));

        kahuna.BeforeRead[1] = async () => await SetAsync(Entry(7));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Valid));
        Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Stale), "the next statement");

        await SetAsync(Row(8));
        kahuna.BeforeRead[0] = async () => await DeleteAsync(Row(9));
        Assert.That(await CheckAsync(new([], [Row(9)], [])), Is.EqualTo(StrictValidation.Valid));
        Assert.That(await CheckAsync(new([], [Row(9)], [])), Is.EqualTo(StrictValidation.Stale));
    }

    // ── Reads that the store refuses ──────────────────────────────────────────

    private static readonly TestCaseData[] KindsOfRead =
    [
        new TestCaseData(new QueryDependencySet([], [Row(1)], [])).SetArgDisplayNames("rows"),
        new TestCaseData(IndexDeps([], KeyInterval.Of(Entry(1)))).SetArgDisplayNames("intervals"),
        new TestCaseData(new QueryDependencySet([Rows], [], [])).SetArgDisplayNames("scan"),
    ];

    /// <summary>
    /// An entry that cannot be compared is stale, and the live run of the statement gives the rows or the error. A
    /// damaged store is an error here too, because a live run can read other keys and hide it.
    /// </summary>
    [TestCaseSource(nameof(KindsOfRead))]
    public async Task ARefusedRead_MakesTheEntryStale_AndDamagedDataIsAnError(QueryDependencySet deps)
    {
        foreach (KeyValueResponseType refusal in (KeyValueResponseType[])[KeyValueResponseType.SnapshotTooOld, KeyValueResponseType.Aborted])
        {
            kahuna.Refusal = refusal;
            Assert.That(await CheckAsync(deps), Is.EqualTo(StrictValidation.Stale), refusal.ToString());
        }

        kahuna.Refusal = KeyValueResponseType.StorageCorrupt;
        Assert.That(
            async () => await CheckAsync(deps),
            Throws.TypeOf<CamusDBException>().With.Property(nameof(CamusDBException.Code)).EqualTo(CamusDBErrorCodes.StorageCorrupted));
    }

    // ── The limit of keys ─────────────────────────────────────────────────────

    /// <summary>A read that finds nothing costs one key, so a check of many absent keys has a limit too.</summary>
    [Test]
    public async Task AReadThatFindsNothing_CountsAsOneKey()
    {
        QueryDependencySet deps = IndexDeps([], [.. Enumerable.Range(1_000, 40).Select(i => KeyInterval.Of(Entry(i)))]);

        Assert.That(await CheckAsync(deps, maxKeys: 40), Is.EqualTo(StrictValidation.Valid));
        Assert.That(await CheckAsync(deps, maxKeys: 39), Is.EqualTo(StrictValidation.LimitReached));
        Assert.That((kahuna.RowBatches, kahuna.IntervalBatches, kahuna.Scans), Is.EqualTo((0, 0, 0)), "the entry names too many keys to begin");
    }

    /// <summary>The entry names more keys than the limit permits, so the check reads none of them.</summary>
    [Test]
    public async Task AnEntryThatNamesTooManyKeys_IsRefusedBeforeTheFirstRead()
    {
        QueryDependencySet[] entries =
        [
            new([], [Row(1), Row(2), Row(3)], []),
            IndexDeps([1], KeyInterval.Of(Entry(1)), KeyInterval.Of(Entry(2))),
            new([Rows], [Row(1), Row(2), Row(3)], []),
            new([Rows, Index, OtherIndex], [], []),
        ];

        foreach (QueryDependencySet deps in entries)
        {
            Assert.That(await CheckAsync(deps, maxKeys: 2), Is.EqualTo(StrictValidation.LimitReached));
            Assert.That((kahuna.RowBatches, kahuna.IntervalBatches, kahuna.Scans), Is.EqualTo((0, 0, 0)));
        }

        Assert.That(await CheckAsync(entries[0], maxKeys: 3), Is.EqualTo(StrictValidation.Valid));
        Assert.That(await CheckAsync(entries[1], maxKeys: 3), Is.EqualTo(StrictValidation.Valid));
    }

    /// <summary>
    /// The check asks the store only for the keys that are left of its limit. One key more can come, because a scan
    /// needs it to see that there are more. A scan with more than one page left can read one page more.
    /// </summary>
    [TestCase(1)]
    [TestCase(100)]
    [TestCase(512)]
    [TestCase(700)]
    public async Task TheCheck_ReadsNoMoreThanItsLimit(int maxKeys)
    {
        // Each interval holds 10 keys.
        QueryDependencySet intervals = IndexDeps([], [.. Enumerable.Range(0, 60).Select(i => new KeyInterval(Entry(i * 10), true, Entry((i * 10) + 10), false))]);
        QueryDependencySet interval = IndexDeps([], new KeyInterval(Entry(0), true, Entry(600), false));
        QueryDependencySet scan = new([Rows], [Row(3)], []);

        foreach (QueryDependencySet deps in new[] { intervals, interval, scan })
        {
            Assert.That(await CheckAsync(deps, maxKeys), Is.EqualTo(maxKeys >= 600 ? StrictValidation.Valid : StrictValidation.LimitReached));
            Assert.That(kahuna.KeysReturned, Is.LessThanOrEqualTo(maxKeys < 256 ? maxKeys + 1 : maxKeys + 256));
        }
    }
}
