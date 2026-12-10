
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kahuna.Shared.Communication.Rest;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Tests.Storage;

/// <summary>
/// Shared ground for the fixtures that let a range divide itself: an engine whose Kahuna node has the
/// load branch of range auto-split switched on, and the helpers for driving load and reading the
/// outcome counters back.
///
/// <para>The knobs are set on the node rather than on <see cref="CamusDBOptions"/>, because that is
/// where they live. A node fixes its configuration when it is constructed, so
/// <see cref="ConfigureNodeOptions"/> is the only point at which they take effect.</para>
/// </summary>
public abstract class KeyRangeLoadSplitFixture : KeyRangeSplitFixture
{
    protected const string SplitsMetric = "kahuna.range.splits";

    protected const string SettleSkipsMetric = "kahuna.range.split.settle_skips";

    protected const string IndivisibleRefusalsMetric = "kahuna.range.split.indivisible_refusals";

    /// <summary>How long to keep writing before checking what the splitter did.</summary>
    protected static readonly TimeSpan LoadDuration = TimeSpan.FromSeconds(6);

    /// <summary>
    /// Test timings, all far below their production defaults. The load predicate must hold for a whole
    /// window before a split is considered, so the default 15 s window and 5 s poll would turn every
    /// test here into a half-minute wait.
    /// </summary>
    protected override void ConfigureNodeOptions(EmbeddedKahunaOptions options)
    {
        // Any write rate at all counts as hot. These fixtures are about the decision path, not about
        // calibrating a realistic threshold.
        options.RangeSplitLoadThreshold = 0.001;

        // A memory WAL drains as fast as it fills, so a queue-depth gate above zero would never pass
        // and the predicate could never hold — a test would time out instead of failing honestly.
        options.RangeSplitLoadMinQueueDepth = 0;

        options.RangeSplitLoadWindow = TimeSpan.FromMilliseconds(300);
        options.RangeSplitLoadPollInterval = TimeSpan.FromMilliseconds(100);

        // Kahuna requires the settle window to cover the leader-stability window, so the two move down
        // together. The settle window still has to be long enough to observe, because one test here
        // asserts that a fresh child really is left alone for it.
        options.RangeSplitSettleWindow = TimeSpan.FromSeconds(1);
        options.MinLeaderStability = TimeSpan.FromSeconds(1);
    }

    /// <summary>
    /// Inserts in small committed batches for the whole budget and returns the amounts that were
    /// actually acknowledged. Each commit replays its intents as ordinary KV writes, which is what
    /// raises the partition's log rate and feeds the write-frequency histogram the split key comes
    /// from.
    ///
    /// <para>An aborted batch is counted and skipped, not failed, and its amounts are not returned.
    /// The split checker samples the same key range these writes stage into, so a batch can lose a
    /// conflict or miss its deadline while a boundary moves — the retry contract a real client works
    /// under. The counts are returned so the caller can prove the load was real rather than entirely
    /// refused.</para>
    /// </summary>
    protected static async Task<(int Committed, int Aborted, List<long> Amounts)> DriveWriteLoadAsync(
        string db, CommandExecutor executor, TimeSpan budget)
    {
        const int BatchSize = 10;

        Stopwatch elapsed = Stopwatch.StartNew();
        List<long> amounts = [];
        int committed = 0;
        int aborted = 0;

        for (int batch = 0; elapsed.Elapsed < budget; batch++)
        {
            int startingAt = RowCount + (batch * BatchSize);

            try
            {
                await InsertRowsAsync(db, executor, count: BatchSize, startingAt: startingAt);
                committed++;

                // InsertRowsAsync writes amount = startingAt + i, so a batch's amounts are known once
                // it commits. They identify the rows by a value the caller supplied, which the minted
                // KV row id does not.
                for (int i = 0; i < BatchSize; i++)
                    amounts.Add(startingAt + i);
            }
            catch (CamusDBException)
            {
                aborted++;
            }
        }

        return (committed, aborted, amounts);
    }

    /// <summary>
    /// Polls the descriptor set until it reaches <paramref name="atLeast"/> or the budget runs out. The
    /// split checker runs on its own timer, so the map usually changes after the load stops rather than
    /// during it.
    /// </summary>
    protected async Task<int> WaitForDescriptorsAsync(string keySpace, int atLeast, TimeSpan budget)
    {
        Stopwatch elapsed = Stopwatch.StartNew();
        int count = Descriptors(keySpace).Count;

        while (count < atLeast && elapsed.Elapsed < budget)
        {
            await Task.Delay(250);
            count = Descriptors(keySpace).Count;
        }

        return count;
    }

    /// <summary>Polls a counter until it passes <paramref name="baseline"/>, and returns the last value read.</summary>
    protected static async Task<double> WaitForCounterAboveAsync(
        CommandExecutor executor, string db, string metric, double baseline, TimeSpan budget)
    {
        Stopwatch elapsed = Stopwatch.StartNew();
        double total = baseline;

        while (elapsed.Elapsed < budget)
        {
            total = await ReadCounterTotalAsync(executor, db, metric);

            if (total > baseline)
                return total;

            await Task.Delay(250);
        }

        return total;
    }

    /// <summary>
    /// Reads one counter's total out of <c>SHOW ENGINE STATS</c>, summed over every tag-set, and
    /// returns 0 when the counter has never fired.
    ///
    /// <para>Summing matters: Kahuna tags each of these counters with the key space, so one row per
    /// space appears and a test that read the first row would assert against whichever space happened
    /// to sort first. The read goes through the SQL statement rather than the collector, so what is
    /// proven is the path an operator actually uses.</para>
    /// </summary>
    protected static async Task<double> ReadCounterTotalAsync(CommandExecutor executor, string db, string metric)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: null!, database: db, sql: "SHOW ENGINE STATS", parameters: null));

        double total = 0;

        await foreach (QueryResultRow row in cursor)
        {
            if (!row.Row.TryGetValue("metric", out ColumnValue? name) || name.StrValue != metric)
                continue;

            if (row.Row.TryGetValue("total", out ColumnValue? value) && value.Type != ColumnType.Null)
                total += value.FloatValue;
        }

        return total;
    }
}

/// <summary>
/// Proves a hot range divides itself with no administrative call, driven only by configuration.
///
/// <para>Every other split fixture in this suite calls <c>SplitRangeAtKeyWithOutcomeAsync</c> by hand
/// and therefore proves only that a split <i>can</i> be performed. This one sets the load thresholds,
/// writes, and waits — so a regression that leaves the knobs unreachable, stops the load-check actor
/// from starting, or stops CamusDB's writes from reaching the write-frequency histogram fails here and
/// nowhere else.</para>
///
/// <para>The split is worthless if it loses data, so the fixture also reads every acknowledged row
/// back afterwards. A boundary moving underneath concurrent writes is exactly where a lost row would
/// come from.</para>
/// </summary>
[TestFixture]
// Serial: boots an embedded node, drives sustained writes, and asserts on the process-wide Kahuna
// meter, all of which a fixture running alongside would disturb.
[NonParallelizable]
public sealed class TestKeyRangeLoadSplitStandalone : KeyRangeLoadSplitFixture
{
    [Test]
    public async Task SustainedWriteLoad_SplitsTheRowSpace_WithNoAdminCall()
    {
        (string db, CommandExecutor executor, TableDescriptor table, List<string> initialIds) = await SetupTableAsync();

        string keySpace = table.Store.RowKeySpace;

        Assert.That(RoutingMode(keySpace), Is.EqualTo("KeyRange"),
            "A hash-routed space has no descriptor for the split checker to act on, so this test " +
            "would pass without exercising the load branch at all");

        Assert.That(Descriptors(keySpace), Has.Count.EqualTo(1),
            "A freshly registered space starts as one whole-space range");

        double splitsBefore = await ReadCounterTotalAsync(executor, db, SplitsMetric);

        // Sustained traffic, not one burst: the predicate is sampled every poll interval and must hold
        // across a whole window, so a single batch can finish between two samples.
        (int committed, int aborted, List<long> loadAmounts) = await DriveWriteLoadAsync(db, executor, LoadDuration);

        Assert.That(committed, Is.GreaterThan(0),
            $"Every write batch was aborted ({aborted} of them), so the partition never went hot and " +
            "nothing below would prove anything");

        int descriptors = await WaitForDescriptorsAsync(keySpace, atLeast: 2, budget: TimeSpan.FromSeconds(15));

        Assert.That(descriptors, Is.GreaterThan(1),
            "The row space never divided. No test here calls the split API, so either the load knobs " +
            "did not reach the node, the load-check actor never started, or CamusDB's writes are not " +
            "reaching the write-frequency histogram the split key comes from.");

        List<KahunaRangeDescriptorResponse> after = Descriptors(keySpace);
        AssertCoversSpaceContiguously(after, keySpace);

        Assert.That(after.Select(d => d.PartitionId).Distinct().Count(), Is.GreaterThan(1),
            "A child range that stays on its parent's partition relieves nothing — the whole point of " +
            "the split is a second Raft leader for the hot half");

        Assert.That(await ReadCounterTotalAsync(executor, db, SplitsMetric), Is.GreaterThan(splitsBefore),
            $"The descriptor set grew, so '{SplitsMetric}' must have moved with it");

        // Data must survive the boundary moving underneath concurrent writes. The check is on the
        // amount column rather than on KV row ids, because the inserter mints a row id independently
        // of the id column and the two sequences cannot be compared.
        HashSet<long> expected = [.. Enumerable.Range(0, initialIds.Count).Select(value => (long)value)];
        expected.UnionWith(loadAmounts);

        List<long> readBack = await ScanAmountsAsync(executor, db);

        Assert.That(readBack, Has.Count.EqualTo(expected.Count),
            "Every acknowledged row must still be readable after the splits, and none may be duplicated");

        foreach (long amount in expected)
            Assert.That(readBack, Does.Contain(amount), $"The row with amount={amount} was acknowledged and is now missing");

        Assert.That(await ScanRowIdsAsync(table, executor, db), Has.Count.EqualTo(expected.Count),
            "The row key space must hold exactly one KV row per acknowledged insert");
    }

    [Test]
    public async Task AFreshChildRange_IsLeftAloneForItsSettleWindow()
    {
        // A child inherits a filtered write histogram, so it starts warm and would re-split at once
        // without the settle window. Its skip counter is what tells an operator "it just split, wait"
        // apart from "it is not hot".
        (string db, CommandExecutor executor, TableDescriptor table, List<string> _) = await SetupTableAsync();

        string keySpace = table.Store.RowKeySpace;
        double skipsBefore = await ReadCounterTotalAsync(executor, db, SettleSkipsMetric);

        (int committed, int aborted, List<long> _) = await DriveWriteLoadAsync(db, executor, LoadDuration);

        Assert.That(committed, Is.GreaterThan(0), $"Every write batch was aborted ({aborted} of them)");

        await WaitForDescriptorsAsync(keySpace, atLeast: 2, budget: TimeSpan.FromSeconds(15));

        double skipsAfter = await WaitForCounterAboveAsync(
            executor, db, SettleSkipsMetric, skipsBefore, TimeSpan.FromSeconds(10));

        Assert.That(skipsAfter, Is.GreaterThan(skipsBefore),
            $"'{SettleSkipsMetric}' never moved, so a fresh child was re-evaluated immediately after " +
            "its split and the settle window is not being honored");
    }

    /// <summary>Reads every row's <c>amount</c> through an ordinary autocommit SELECT.</summary>
    private static async Task<List<long>> ScanAmountsAsync(CommandExecutor executor, string db)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), db, "SELECT amount FROM readings", null));

        List<long> amounts = [];

        await foreach (QueryResultRow row in cursor)
            amounts.Add(row.Row["amount"].LongValue);

        return amounts;
    }
}

/// <summary>
/// Proves that load concentrated on a single key ends in refusal, not in a split, and that the
/// refusal reaches the counter an operator reads.
///
/// <para>A split moves a boundary. When one key carries the whole write rate, no boundary puts less
/// than all of it on one child, so a split adds a Raft group and relieves nothing. Kahuna refuses
/// that shape in two places, and the fixture proves each on the path that owns it:</para>
/// <list type="bullet">
///   <item>A range below the sampling floor (<c>2 x range_split_min_range_size</c> keys) can never
///   yield a split key, so the load checker reports it through the hot-key concentration probe.
///   <see cref="LoadOnASingleKey_IsRefusedAsIndivisible"/> seeds such a range.</item>
///   <item>A range above the floor yields a candidate boundary, and the imbalance guard refuses it
///   when the best boundary still leaves more than the configured share of the writes on one child.
///   <see cref="LoadOnASingleKey_AboveTheSamplingFloor_IsRefusedWithoutASplit"/> drives that path.</item>
/// </list>
///
/// <para>Neither test lets the checker attempt a real split on the way to the refusal. An earlier
/// shape of this fixture seeded a range above the floor and hammered it from a balanced histogram,
/// accepting that the first attempts would divide the range before the hot key outweighed the seed
/// rows. That is a race against machine speed. On a fast machine the first attempt fails cheaply
/// (an indeterminate probe, a quiesce lock already held) and the next one refuses. On a slow one
/// the attempt reaches the quiesced drain, and a drain that is refused there puts the range into a
/// backoff whose base is the node's collection interval: a full minute by default, longer than any
/// budget this test can afford, during which the load branch skips the range and the counter stays
/// silent. The two tests below remove the attempt instead of racing it. The first keeps the range
/// too small to divide; the second makes the hot key dominate the histogram before the range grows
/// past the floor, so the very first attempt already refuses.</para>
///
/// <para>The row range is not alone on its partition. Every index space of the table is placed with
/// the row space, and the seed inserts give each index range recorded writes. In each load window the
/// load branch tries one range of the partition, the one with the most recorded writes, and it tries a
/// range in its indivisible cooldown only when no other range of the partition has recorded writes. The
/// hot range is therefore refused at most once per cooldown. The fixture shortens the cooldown so the
/// steady phase sees the refusal repeat, and the load writes only the hot row key, so the row range is
/// the most written range each time its cooldown ends.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestKeyRangeHotKeyRefusalStandalone : KeyRangeLoadSplitFixture
{
    /// <summary>
    /// Rows seeded for the below-the-floor test. The test asserts this against the node's actual
    /// <c>range_split_min_range_size</c>, so a changed default fails loudly instead of silently
    /// reopening the split route.
    /// </summary>
    private const int BelowFloorRowCount = 10;

    /// <summary>
    /// Committed updates of the hot key before the above-the-floor range is grown to
    /// <see cref="KeyRangeSplitFixture.RowCount"/> keys. Every seed row enters the histogram with a
    /// weight of one, and the guard refuses once the best boundary still leaves 80 % of the writes
    /// on one child. With the default minimum child size of ten keys, that needs the hot key to carry
    /// roughly three times the seeds' total weight; 200 is nearly twice the amount needed, so the
    /// margin does not depend on how many histogram records one commit produces beyond its one.
    /// </summary>
    private const int DominanceCommits = 200;

    /// <summary>
    /// Ceiling on the single-key phase. A runner that cannot commit three single-row updates per
    /// second has no business running this suite at all, and the test says so rather than timing out.
    /// </summary>
    private static readonly TimeSpan DominanceBudget = TimeSpan.FromSeconds(90);

    /// <summary>
    /// Ceiling on the drive-until-refused phase. The below-the-floor route needs about forty
    /// committed updates before the hot key carries 80 % of the sampled writes; the above-the-floor
    /// route refuses on its first attempt, within one debounce window of the first write.
    /// </summary>
    private static readonly TimeSpan ConvergenceBudget = TimeSpan.FromSeconds(60);

    protected override void ConfigureNodeOptions(EmbeddedKahunaOptions options)
    {
        base.ConfigureNodeOptions(options);

        // Every write-frequency histogram halves on each collection pass. The above-the-floor test
        // establishes the hot key's dominance by count and then relies on it, and a pass between the
        // count and the first attempt would halve the hot key's weight while the seed rows keep
        // theirs — enough to hand the checker a balanced histogram again and reopen the split route.
        // Ten minutes puts the first pass beyond any run of this fixture. Nothing else here depends
        // on the pass: the count branch is off, and no transaction lives long enough to meet the
        // reapers the same interval paces.
        options.CollectionInterval = TimeSpan.FromMinutes(10);

        // After a refusal the hot range is in its indivisible cooldown, and the load branch passes it
        // over while an index range of the same partition has recorded writes. With the five-minute
        // default the counter moves once and then stays still for longer than any budget here. One
        // second lets the steady phase see a second refusal. The same option caps the drain-refusal
        // backoff, which the shorter value also ends sooner.
        options.RangeSplitIndivisibleCooldown = TimeSpan.FromSeconds(1);
    }

    [Test]
    public async Task LoadOnASingleKey_IsRefusedAsIndivisible()
    {
        int minRangeSize = TestNode!.Options.RangeSplitMinRangeSize;

        Assert.That(BelowFloorRowCount, Is.LessThan(2 * minRangeSize),
            $"The seeded range must sit below the sampling floor of {2 * minRangeSize} keys, or the " +
            "checker can compute a split key for it and this test is racing a real split again");

        (string db, CommandExecutor executor, TableDescriptor table, List<string> _) =
            await SetupTableAsync(rowCount: BelowFloorRowCount);

        string keySpace = table.Store.RowKeySpace;

        Assert.That(Descriptors(keySpace), Has.Count.EqualTo(1),
            "A freshly registered space starts as one whole-space range");

        await AssertHotKeyIsRefusedAndNeverSplitAsync(db, executor, keySpace);
    }

    [Test]
    public async Task LoadOnASingleKey_AboveTheSamplingFloor_IsRefusedWithoutASplit()
    {
        int minRangeSize = TestNode!.Options.RangeSplitMinRangeSize;

        Assert.That(RowCount, Is.GreaterThanOrEqualTo(2 * minRangeSize),
            $"The grown range must reach the sampling floor of {2 * minRangeSize} keys, or the " +
            "imbalance guard is never consulted and this test proves the same probe as its sibling");

        // The table starts as the hot row alone. While the range holds one key it cannot be
        // divided, so the checker can only refuse it, and every commit here lands on the key the
        // histogram will be asked about once the range has grown.
        (string db, CommandExecutor executor, TableDescriptor table, List<string> _) =
            await SetupTableAsync(rowCount: 1);

        string keySpace = table.Store.RowKeySpace;

        int committed = await HammerOneRowAsync(db, executor, DominanceBudget, untilCommitted: DominanceCommits);

        Assert.That(committed, Is.GreaterThanOrEqualTo(DominanceCommits),
            $"Only {committed} of {DominanceCommits} single-row updates committed within " +
            $"{DominanceBudget.TotalSeconds:F0} s, so the hot key's dominance cannot be established " +
            "and nothing below would prove anything");

        // One commit takes the range past the floor. Each new row enters the histogram with a
        // weight of one, far below the hot key's, so the first attempt that samples the grown range
        // already finds every candidate boundary lopsided.
        await InsertRowsAsync(db, executor, count: RowCount - 1, startingAt: 1);

        Assert.That(Descriptors(keySpace), Has.Count.EqualTo(1),
            "A single-key range cannot be divided, so the space must still be one range when it grows");

        await AssertHotKeyIsRefusedAndNeverSplitAsync(db, executor, keySpace);
    }

    /// <summary>
    /// The shared proof: load on the hot key moves the refusal counter, keeps moving it, and never
    /// moves a boundary of <paramref name="keySpace"/>.
    ///
    /// <para>The counter is read between bursts rather than concurrently, because attempts only fire
    /// while the load predicate holds; the bursts are what create the attempts. Once the guard has
    /// refused, the hot key's dominance only grows, so each window that tries the hot range after its
    /// indivisible cooldown must refuse it again, and no load may move a boundary.</para>
    /// </summary>
    private async Task AssertHotKeyIsRefusedAndNeverSplitAsync(string db, CommandExecutor executor, string keySpace)
    {
        int descriptorsBefore = Descriptors(keySpace).Count;
        double refusalsBefore = await ReadCounterTotalAsync(executor, db, IndivisibleRefusalsMetric);

        double refusals = refusalsBefore;
        Stopwatch elapsed = Stopwatch.StartNew();

        while (refusals <= refusalsBefore && elapsed.Elapsed < ConvergenceBudget)
        {
            await HammerOneRowAsync(db, executor, TimeSpan.FromSeconds(2));
            refusals = await ReadCounterTotalAsync(executor, db, IndivisibleRefusalsMetric);
        }

        Assert.That(refusals, Is.GreaterThan(refusalsBefore),
            $"'{IndivisibleRefusalsMetric}' never moved. A range whose writes all land on one key must " +
            "end in a refusal, yet the guard stayed silent for the whole budget.");

        await HammerOneRowAsync(db, executor, LoadDuration);

        double refusalsSteady = await WaitForCounterAboveAsync(
            executor, db, IndivisibleRefusalsMetric, refusals, TimeSpan.FromSeconds(10));

        Assert.That(refusalsSteady, Is.GreaterThan(refusals),
            $"'{IndivisibleRefusalsMetric}' moved once and then went quiet under continued load, for " +
            "longer than the node's one-second indivisible cooldown. The guard must keep refusing for " +
            "as long as the hot key dominates, or an operator watching the counter would conclude the " +
            "workload changed when it did not.");

        Assert.That(Descriptors(keySpace), Has.Count.EqualTo(descriptorsBefore),
            "Concentrated load must not divide the range: a split cannot relieve a single hot key, " +
            "so the boundaries must stay where the refusal found them");
    }

    /// <summary>
    /// Rewrites the same row until <paramref name="budget"/> runs out, or until
    /// <paramref name="untilCommitted"/> updates committed when a count is given, and returns the
    /// number that committed. The write-frequency histogram collapses onto one key as it runs, so
    /// every candidate boundary becomes maximally lopsided.
    ///
    /// <para>The statement writes the label back with the value it already has. An UPDATE rewrites
    /// the row key even when no value changes, and it writes no index entry because no indexed column
    /// changes, so every write lands on the hot row key. An update of <c>amount</c> would also write
    /// the amount index on each commit, and that index range could then carry more recorded writes
    /// than the row range and be the range the load branch tries.</para>
    /// </summary>
    private static async Task<int> HammerOneRowAsync(
        string db, CommandExecutor executor, TimeSpan budget, int? untilCommitted = null)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
        Stopwatch elapsed = Stopwatch.StartNew();
        int committed = 0;

        while (elapsed.Elapsed < budget && committed < (untilCommitted ?? int.MaxValue))
        {
            KvTransaction? tx = null;

            try
            {
                tx = await database.Transactions.BeginAsync();

                await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(
                    tx, db, "UPDATE readings SET label = 'reading-0' WHERE label = 'reading-0'", null));

                await database.Transactions.CommitAsync(tx);
                committed++;
            }
            catch (CamusDBException)
            {
                // The same retry contract as the insert loop: a conflict or a missed deadline is a
                // skipped iteration, not a failure — but the dead transaction must still be rolled
                // back, or its staged intents stay planted and block every later snapshot read of
                // the range (including the split machinery this fixture exists to exercise).
                if (tx is not null)
                    await database.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }

        return committed;
    }
}
