/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using CamusDB.Core.Auth;

namespace CamusDB.Core.Diagnostics;

/// <summary>
/// Per-statement-shape counters, read by <c>SHOW STATEMENT STATS</c>: the CamusDB counterpart of
/// PostgreSQL's <c>pg_stat_statements</c>. One entry per (database, shape) — see
/// <see cref="StatementShape"/> — accumulates every finished execution of that shape on this node.
///
/// <para><b>Totals, not averages.</b> Every additive value is kept and reported as a running total
/// since the shape was first seen: calls, errors, milliseconds, squared milliseconds, rows. A reader
/// takes two readings and subtracts them to get any window it wants, including the variance of the
/// window (from the sum and the sum of squares). A table of means could not be windowed at all.</para>
///
/// <para><b>Bounded, with eviction.</b> At most <see cref="Capacity"/> shapes are held. A new shape
/// that arrives when the table is full takes the place of an old one, so a burst of shapes that run
/// once — a dump that reads each table of each database — cannot block every later shape. The rules:</para>
/// <list type="bullet">
/// <item>A shape with one call can be evicted at any time. It holds nothing to compare.</item>
/// <item>A shape with more calls can be evicted only when it has been idle for
/// <see cref="ActiveWindow"/>, so a reader that polls more often than that never sees the totals of a
/// shape in use start again.</item>
/// <item>The shape with the lowest score goes first. The score is the time of the last call plus one
/// day for each doubling of the calls. A burst of new one-call shapes therefore replaces its own
/// oldest shapes before it replaces regular work that is idle, and a shape that left the workload
/// goes in the end however many calls it has.</item>
/// </list>
/// <para>When no shape can be evicted, the working set is larger than the table. The new shape is not
/// admitted and <see cref="Dropped"/> counts its execution. <c>SHOW ENGINE STATS</c> publishes both
/// outcomes, as <c>statement_stats.evicted</c> and <c>statement_stats.dropped</c>.</para>
///
/// <para><b>Totals can start again.</b> A shape that is evicted and then runs again is a new entry with
/// a new <see cref="StatementStatsSnapshot.FirstSeenAt"/>. A reader that subtracts two readings must
/// compare that value, and take the second reading as the whole change when it differs.</para>
///
/// <para><b>Concurrency.</b> Each entry has its own lock, held for a handful of field updates, and the
/// table itself is a concurrent dictionary, so two statements of known shapes never contend. Only the
/// admission of a new shape takes <see cref="admission"/>, which also covers eviction. An eviction reads
/// every entry, so it removes a batch: the cost of one pass is spread over the admissions, or the
/// refusals, that follow it. An entry is retired under its own lock before it is removed, and a
/// retired entry refuses an execution, which then goes through admission. No execution is lost
/// between the lookup of an entry and its eviction.</para>
///
/// <para>Node-local and volatile, like the slow query log: it describes what this process ran, it is
/// never gathered from peers, and it does not survive a restart.</para>
/// </summary>
public sealed class StatementStatsTable
{
    /// <summary>
    /// How long a shape with more than one call stays after its last call, whatever arrives. It is
    /// longer than any sensible polling interval of a reader that subtracts two readings.
    /// </summary>
    internal static readonly TimeSpan ActiveWindow = TimeSpan.FromHours(1);

    /// <summary>One eviction pass removes the capacity divided by this many shapes, and at least one.</summary>
    private const int EvictionBatchDivisor = 20;

    private readonly ConcurrentDictionary<(string Database, string ShapeId), StatementStatsEntry> entries = new();

    /// <summary>Serializes every change of the set of shapes: admission, eviction and a new capacity.</summary>
    private readonly object admission = new();

    /// <summary>
    /// Shapes held. Written under <see cref="admission"/>. It is kept apart from the dictionary because
    /// <see cref="ConcurrentDictionary{TKey,TValue}.Count"/> takes every bucket lock.
    /// </summary>
    private int count;

    /// <summary>Written under <see cref="admission"/>.</summary>
    private int capacity;

    /// <summary>
    /// New shapes to refuse before the next eviction pass. A pass that finds less than a batch sets it,
    /// so a working set larger than the table does not read every entry for each refused execution.
    /// </summary>
    private int refusalsBeforeNextPass;

    private long dropped;

    private long evicted;

    private long evictedCalls;

    /// <summary>
    /// SQL text length kept as a shape's sample. Runtime-mutable through <see cref="ApplyOptions"/>; it
    /// shares the slow query log's setting so one knob bounds the statement text both features hold.
    /// </summary>
    private volatile int maxSqlLength;

    /// <summary>Shapes this table holds at most. Runtime-mutable through <see cref="ApplyOptions"/>.</summary>
    public int Capacity => Volatile.Read(ref capacity);

    /// <summary>
    /// Executions not counted because their shape was new, the table was full and no shape could be
    /// evicted, since this node started. A refused shape leaves no trace in the table, so each of its
    /// executions adds one.
    /// </summary>
    public long Dropped => Interlocked.Read(ref dropped);

    /// <summary>Shapes removed, with their totals, to make room since this node started.</summary>
    public long Evicted => Interlocked.Read(ref evicted);

    /// <summary>
    /// Calls that the evicted shapes held. With <see cref="Dropped"/> and the calls of the shapes held
    /// now, it accounts for every recorded execution, which is what the concurrency tests check.
    /// </summary>
    internal long EvictedCalls => Interlocked.Read(ref evictedCalls);

    /// <summary>Shapes held now.</summary>
    public int Count => Volatile.Read(ref count);

    public StatementStatsTable(int capacity, int maxSqlLength)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxSqlLength, 1);
        this.capacity = capacity;
        this.maxSqlLength = maxSqlLength;
    }

    /// <summary>
    /// Adopts the sample truncation length and the capacity of a newly published configuration
    /// snapshot. The length applies to the samples taken from now on. A lower capacity evicts the
    /// excess at once, shapes in use included, because the setting bounds the memory of the table.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next)
    {
        if (next.SlowQueryLogMaxSqlLength >= 1)
            maxSqlLength = next.SlowQueryLogMaxSqlLength;

        if (next.StatementStatsMaxShapes < 1 || next.StatementStatsMaxShapes == Capacity)
            return;

        lock (admission)
        {
            Volatile.Write(ref capacity, next.StatementStatsMaxShapes);
            Volatile.Write(ref refusalsBeforeNextPass, 0);

            int excess = count - capacity;
            if (excess > 0)
                Evict(excess, DateTime.UtcNow, includeActive: true);
        }
    }

    /// <summary>
    /// Adds one finished execution to its shape. The first execution of a shape creates the entry, and
    /// evicts older shapes when the table is full.
    ///
    /// <para>The sample text is redacted and truncated only when an entry is created, so a statement
    /// of an already-known shape pays neither.</para>
    /// </summary>
    /// <param name="planFingerprint">
    /// The probe's plan hash, or zero when the execution built no plan; zero never counts as a plan
    /// change, so a statement that failed before planning does not look like a plan flip.
    /// </param>
    public void Record(
        string database,
        string shapeId,
        string kind,
        string sql,
        DateTime finishedAtUtc,
        double durationMs,
        long rowsRead,
        long rowsReturned,
        bool fullScan,
        bool spilled,
        bool failed,
        bool retryable,
        ulong planFingerprint)
    {
        StatementExecution execution = new(
            finishedAtUtc, durationMs, rowsRead, rowsReturned, fullScan, spilled, failed, retryable, planFingerprint);

        if (entries.TryGetValue((database, shapeId), out StatementStatsEntry? entry) && entry.TryAdd(execution))
            return;

        if (RefuseWithoutPass())
            return;

        StatementStatsEntry created = new(database, shapeId, kind, Sample(sql), finishedAtUtc);
        created.TryAdd(execution);

        lock (admission)
        {
            // Another thread can add this shape after the lookup above. Entries are retired only under
            // this lock, so the one found here accepts the execution.
            if (entries.TryGetValue((database, shapeId), out entry))
            {
                entry.TryAdd(execution);
                return;
            }

            if (count >= capacity)
            {
                // A thread that waited here for a pass that found nothing must not start another one.
                if (RefuseWithoutPass())
                    return;

                if (!MakeRoom(finishedAtUtc))
                {
                    Interlocked.Increment(ref dropped);
                    return;
                }
            }

            entries[(database, shapeId)] = created;
            Volatile.Write(ref count, count + 1);
        }
    }

    /// <summary>
    /// Refuses a new shape, and counts it as dropped, when the table is full and the last eviction pass
    /// found less than a batch a short time ago. It takes no lock, so refused executions do not contend.
    /// </summary>
    private bool RefuseWithoutPass()
    {
        if (Count < Capacity || Volatile.Read(ref refusalsBeforeNextPass) <= 0)
            return false;

        Interlocked.Decrement(ref refusalsBeforeNextPass);
        Interlocked.Increment(ref dropped);
        return true;
    }

    /// <summary>
    /// Evicts one batch from a full table and returns whether there is room for a new shape. The caller
    /// holds <see cref="admission"/>.
    /// </summary>
    private bool MakeRoom(DateTime nowUtc)
    {
        int batch = Math.Max(1, capacity / EvictionBatchDivisor);
        int freed = Evict(batch, nowUtc, includeActive: false);

        Volatile.Write(ref refusalsBeforeNextPass, freed < batch ? batch - 1 : 0);

        return freed > 0;
    }

    /// <summary>
    /// Removes up to <paramref name="target"/> shapes, lowest score first, and returns how many it
    /// removed. The caller holds <see cref="admission"/>.
    /// </summary>
    /// <param name="includeActive">
    /// True to remove shapes in use as well, which only a lower capacity does.
    /// </param>
    private int Evict(int target, DateTime nowUtc, bool includeActive)
    {
        // The queue gives back its lowest priority first. With the score negated, it holds the lowest
        // scores seen so far and gives back the highest of them when a lower one arrives.
        PriorityQueue<StatementStatsEntry, long> victims = new(target);

        foreach (KeyValuePair<(string, string), StatementStatsEntry> pair in entries)
        {
            if (!pair.Value.TryGetEvictionScore(nowUtc, includeActive, out long score))
                continue;

            if (victims.Count < target)
                victims.Enqueue(pair.Value, -score);
            else
                victims.EnqueueDequeue(pair.Value, -score);
        }

        int freed = 0;

        foreach ((StatementStatsEntry victim, _) in victims.UnorderedItems)
        {
            // A victim that ran again since the scan is in use now, and stays.
            if (!victim.TryRetire(nowUtc, includeActive, out long calls))
                continue;

            entries.TryRemove(victim.Key, out _);
            Interlocked.Add(ref evictedCalls, calls);
            freed++;
        }

        Interlocked.Add(ref evicted, freed);
        Volatile.Write(ref count, count - freed);

        return freed;
    }

    /// <summary>A consistent copy of each entry, taken entry by entry under that entry's lock.</summary>
    public List<StatementStatsSnapshot> Snapshot()
    {
        List<StatementStatsSnapshot> result = new(Count);

        foreach (KeyValuePair<(string, string), StatementStatsEntry> pair in entries)
            result.Add(pair.Value.Snapshot());

        return result;
    }

    private string Sample(string sql)
    {
        sql = SqlCredentialRedactor.Redact(sql);
        int limit = maxSqlLength;
        return sql.Length > limit ? sql[..limit] : sql;
    }
}

/// <summary>What one finished execution adds to the totals of its shape.</summary>
internal readonly record struct StatementExecution(
    DateTime FinishedAtUtc,
    double DurationMs,
    long RowsRead,
    long RowsReturned,
    bool FullScan,
    bool Spilled,
    bool Failed,
    bool Retryable,
    ulong PlanFingerprint);

/// <summary>
/// The running totals of one statement shape. Mutated only under its own lock. An entry gets its first
/// execution before the table publishes it, so a published entry always has at least one call.
/// </summary>
internal sealed class StatementStatsEntry
{
    private readonly object sync = new();

    private readonly string database;

    private readonly string shapeId;

    private readonly string kind;

    private readonly string sampleSql;

    private readonly DateTime firstSeenAt;

    private DateTime lastSeenAt;

    private long calls;

    private long errors;

    private double totalMs;

    private double sumSqMs;

    private double minMs = double.MaxValue;

    private double maxMs;

    private long rowsRead;

    private long rowsReturned;

    private long fullScans;

    private long spills;

    private long retries;

    private long planChanges;

    private ulong lastPlan;

    /// <summary>True when the table evicted this entry. A retired entry accepts no execution.</summary>
    private bool retired;

    /// <summary>The key of this entry in the table.</summary>
    internal (string Database, string ShapeId) Key => (database, shapeId);

    internal StatementStatsEntry(string database, string shapeId, string kind, string sampleSql, DateTime firstSeenAt)
    {
        this.database = database;
        this.shapeId = shapeId;
        this.kind = kind;
        this.sampleSql = sampleSql;
        this.firstSeenAt = firstSeenAt;
        lastSeenAt = firstSeenAt;
    }

    /// <summary>
    /// Adds one execution, or returns false when the table evicted this entry after the caller looked
    /// it up. The caller then admits the shape again.
    /// </summary>
    internal bool TryAdd(in StatementExecution execution)
    {
        lock (sync)
        {
            if (retired)
                return false;

            double durationMs = execution.DurationMs;

            calls++;
            totalMs += durationMs;
            sumSqMs += durationMs * durationMs;

            if (durationMs < minMs)
                minMs = durationMs;

            if (durationMs > maxMs)
                maxMs = durationMs;

            rowsRead += execution.RowsRead;
            rowsReturned += execution.RowsReturned;

            if (execution.FullScan)
                fullScans++;

            if (execution.Spilled)
                spills++;

            if (execution.Failed)
                errors++;

            if (execution.Retryable)
                retries++;

            if (execution.PlanFingerprint != 0)
            {
                if (lastPlan != 0 && lastPlan != execution.PlanFingerprint)
                    planChanges++;

                lastPlan = execution.PlanFingerprint;
            }

            if (execution.FinishedAtUtc > lastSeenAt)
                lastSeenAt = execution.FinishedAtUtc;

            return true;
        }
    }

    /// <summary>
    /// The score that orders evictions, lowest first: the time of the last call plus one day for each
    /// doubling of the calls. Returns false when the shape is in use and must stay.
    /// </summary>
    internal bool TryGetEvictionScore(DateTime nowUtc, bool includeActive, out long score)
    {
        lock (sync)
        {
            score = lastSeenAt.Ticks + (long)(Math.Log2(calls) * TimeSpan.TicksPerDay);
            return includeActive || IsEvictable(nowUtc);
        }
    }

    /// <summary>
    /// Closes this entry to new executions so the table can remove it. Returns false when the shape ran
    /// again after it was chosen and is now in use. The caller holds the table's admission lock.
    /// </summary>
    internal bool TryRetire(DateTime nowUtc, bool includeActive, out long finalCalls)
    {
        lock (sync)
        {
            finalCalls = calls;

            if (!includeActive && !IsEvictable(nowUtc))
                return false;

            retired = true;
            return true;
        }
    }

    private bool IsEvictable(DateTime nowUtc) => calls == 1 || nowUtc - lastSeenAt >= StatementStatsTable.ActiveWindow;

    internal StatementStatsSnapshot Snapshot()
    {
        lock (sync)
        {
            return new StatementStatsSnapshot(
                database, shapeId, kind, sampleSql, calls, errors, totalMs, sumSqMs,
                calls == 0 ? 0 : minMs, maxMs, rowsRead, rowsReturned, fullScans, spills, retries,
                planChanges, lastPlan, firstSeenAt, lastSeenAt);
        }
    }
}

/// <summary>
/// One shape's totals as read at one instant. The mean, the standard deviation and the coefficient
/// of variation are derived here, at read time, from the totals; they are never stored.
/// </summary>
public sealed record StatementStatsSnapshot(
    string Database,
    string ShapeId,
    string Kind,
    string SampleSql,
    long Calls,
    long Errors,
    double TotalMs,
    double SumSqMs,
    double MinMs,
    double MaxMs,
    long RowsRead,
    long RowsReturned,
    long FullScans,
    long Spills,
    long Retries,
    long PlanChanges,
    ulong LastPlan,
    DateTime FirstSeenAt,
    DateTime LastSeenAt)
{
    /// <summary>Mean duration, or zero before the first call.</summary>
    public double MeanMs => Calls == 0 ? 0 : TotalMs / Calls;

    /// <summary>
    /// Population standard deviation from the sum and the sum of squares. Clamped at zero: the
    /// subtraction can go a hair negative for identical durations because of rounding.
    /// </summary>
    public double StddevMs => Calls == 0 ? 0 : Math.Sqrt(Math.Max(0, (SumSqMs / Calls) - (MeanMs * MeanMs)));

    /// <summary>Coefficient of variation, stddev over mean; zero when the mean is zero.</summary>
    public double Cv => MeanMs == 0 ? 0 : StddevMs / MeanMs;
}
