/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>
/// The use of the schema editions on this node: for each database, the number of statements that named each
/// edition and the time of the last one, and the same for the statements that named no edition during each
/// migration, keyed by the number of the edition that the migration creates. An operator reads them
/// in <c>SHOW EDITIONS</c> to find clients that still use the previous edition before the completion, and the
/// completion refuses to start while the previous edition was used recently (see
/// <c>EditionLifecycleService.RequireNoRecentPreviousUse</c>).
///
/// <para><b>Per node and in memory.</b> Each node counts the statements it runs. <c>SHOW EDITIONS</c> and the
/// completion collect the counts of every node (<c>QueryActivityService.GatherEditionUseAsync</c>). A restart sets
/// the counts of the node to zero.</para>
///
/// <para><b>Cost.</b> A statement is counted only while its database has a live migration. The count takes a
/// dictionary read and two atomic writes, and allocates only for the first statement of an edition.</para>
///
/// <para><b>Times.</b> A time is the physical part of the hybrid logical clock of the node, in Unix milliseconds,
/// so the counts of two nodes can be compared with the clock of a third.</para>
///
/// <para><b>Log.</b> A statement with no edition writes an information line, at most once in
/// <see cref="UnnamedLogIntervalMs"/> for each database, with the client address when the host gives one.</para>
///
/// <para><b>Size.</b> When a statement creates a counter, the counters of the editions that the catalog forgot
/// (<c>edition_history_limit</c>) are removed, so a database keeps counters only for the editions that
/// <c>SHOW EDITIONS</c> lists. The counters of a dropped database stay until the node restarts.</para>
/// </summary>
internal sealed class EditionUseRegistry
{
    /// <summary>The shortest time between two log lines about statements with no edition, for one database.</summary>
    internal const long UnnamedLogIntervalMs = 60_000;

    private readonly ConcurrentDictionary<string, DatabaseEditionUse> byDatabase = new(StringComparer.Ordinal);

    private ILogger? logger;

    /// <summary>Gives the registry the logger of its engine. Without one, the registry counts and writes no line.</summary>
    internal void AttachLogger(ILogger engineLogger) => Volatile.Write(ref logger, engineLogger);

    /// <summary>
    /// Counts one statement of <paramref name="databaseId"/> during the migration that creates the edition
    /// <paramref name="migrationNumber"/>. <paramref name="number"/> is the edition the statement named, or null for a
    /// statement that named none.
    /// </summary>
    internal void Record(string databaseId, long? number, long migrationNumber, long atMs, SchemaEditions editions)
        => Counter(databaseId, number, migrationNumber, editions).Record(atMs);

    /// <summary>
    /// Counts one statement with no edition, as <see cref="Record"/> does, and writes the log line when the last one
    /// for the database is older than <see cref="UnnamedLogIntervalMs"/>.
    /// </summary>
    internal void RecordUnnamed(
        string databaseId, string databaseName, long migrationNumber, string previous, string edition, string? client, long atMs,
        SchemaEditions editions)
    {
        DatabaseEditionUse use = byDatabase.GetOrAdd(databaseId, static _ => new DatabaseEditionUse());
        EditionUseCounter counter = CounterOf(use, use.Unnamed, migrationNumber, editions);
        counter.Record(atMs);

        if (Volatile.Read(ref logger) is not { } log || !use.TakeLogTurn(atMs))
            return;

        Log.LogEditionUnnamedRequest(log, databaseName, previous, edition, client ?? "unknown", counter.Count);
    }

    private EditionUseCounter Counter(string databaseId, long? number, long migrationNumber, SchemaEditions editions)
    {
        DatabaseEditionUse use = byDatabase.GetOrAdd(databaseId, static _ => new DatabaseEditionUse());

        return number is { } named
            ? CounterOf(use, use.Named, named, editions)
            : CounterOf(use, use.Unnamed, migrationNumber, editions);
    }

    /// <summary>
    /// The counter of <paramref name="number"/>. The first statement of an edition creates it, and then removes the
    /// counters of the editions that <paramref name="editions"/> marks as forgotten. That runs once for each edition, so
    /// the usual statement pays a dictionary read only.
    /// </summary>
    private static EditionUseCounter CounterOf(
        DatabaseEditionUse use, ConcurrentDictionary<long, EditionUseCounter> counters, long number, SchemaEditions editions)
    {
        if (counters.TryGetValue(number, out EditionUseCounter? counter))
            return counter;

        counter = counters.GetOrAdd(number, static _ => new EditionUseCounter());
        RemoveUnlisted(use.Named, editions);
        RemoveUnlisted(use.Unnamed, editions);
        return counter;
    }

    /// <summary>
    /// Removes the counters of the editions that <paramref name="editions"/> marks as forgotten. A number with no record
    /// stays: a statement can count with records older than those of another statement, which can know a newer
    /// edition. A forgotten record never comes back, so an old snapshot never removes a counter that is still listed.
    /// </summary>
    private static void RemoveUnlisted(ConcurrentDictionary<long, EditionUseCounter> counters, SchemaEditions editions)
    {
        foreach (long number in counters.Keys)
        {
            if (editions.Find(number) is { Forgotten: true })
                counters.TryRemove(number, out _);
        }
    }

    /// <summary>The counts of <paramref name="databaseId"/> on this node. Empty when no statement was counted.</summary>
    internal NodeEditionUse Snapshot(string databaseId)
    {
        if (!byDatabase.TryGetValue(databaseId, out DatabaseEditionUse? use))
            return new NodeEditionUse([], []);

        return new NodeEditionUse(Counts(use.Named), Counts(use.Unnamed));
    }

    private static List<EditionUseCount> Counts(ConcurrentDictionary<long, EditionUseCounter> counters)
    {
        List<EditionUseCount> counts = new(counters.Count);
        foreach (KeyValuePair<long, EditionUseCounter> pair in counters)
            counts.Add(new EditionUseCount(pair.Key, pair.Value.Count, pair.Value.LastMs));

        counts.Sort(static (a, b) => a.Number.CompareTo(b.Number));
        return counts;
    }

    private sealed class DatabaseEditionUse
    {
        /// <summary>By the number of the edition that the statements named.</summary>
        internal readonly ConcurrentDictionary<long, EditionUseCounter> Named = new();

        /// <summary>By the number of the edition that the migration creates.</summary>
        internal readonly ConcurrentDictionary<long, EditionUseCounter> Unnamed = new();

        private long lastLogMs = long.MinValue / 2;

        /// <summary>True for one caller when the last log line is older than the interval.</summary>
        internal bool TakeLogTurn(long atMs)
        {
            long last = Volatile.Read(ref lastLogMs);
            return atMs - last >= UnnamedLogIntervalMs && Interlocked.CompareExchange(ref lastLogMs, atMs, last) == last;
        }
    }

    private sealed class EditionUseCounter
    {
        private long count;

        private long lastMs;

        internal long Count => Volatile.Read(ref count);

        internal long LastMs => Volatile.Read(ref lastMs);

        internal void Record(long atMs)
        {
            Interlocked.Increment(ref count);

            // Keep the latest time: two statements can record out of order.
            long seen = Volatile.Read(ref lastMs);
            while (atMs > seen)
            {
                long found = Interlocked.CompareExchange(ref lastMs, atMs, seen);
                if (found == seen)
                    break;
                seen = found;
            }
        }
    }
}

/// <summary>
/// The edition use of one database on one node. <see cref="Named"/> holds the statements that named each edition,
/// by edition number. <see cref="Unnamed"/> holds the statements that named no edition, by the number of the edition
/// that their migration creates. Times are Unix milliseconds of the hybrid logical clock of that node.
/// </summary>
public sealed record NodeEditionUse(List<EditionUseCount> Named, List<EditionUseCount> Unnamed);

/// <summary>A count of statements for the edition <see cref="Number"/> on one node, and the time of the last one.</summary>
public sealed record EditionUseCount(long Number, long Requests, long LastRequestMs);

/// <summary>
/// The edition use of one database summed over the nodes that answered. <see cref="UnansweredNodes"/> counts the
/// nodes that did not answer: their statements are missing from the sums.
/// </summary>
internal sealed class ClusterEditionUse
{
    private readonly Dictionary<long, (long Requests, long LastMs)> named = [];

    private readonly Dictionary<long, (long Requests, long LastMs)> unnamed = [];

    internal int UnansweredNodes { get; }

    internal List<string> Errors { get; } = [];

    internal ClusterEditionUse(List<Diagnostics.NodeAnswer<NodeEditionUse>> answers)
    {
        foreach (Diagnostics.NodeAnswer<NodeEditionUse> answer in answers)
        {
            if (answer.Value is not { } use)
            {
                UnansweredNodes++;
                Errors.Add($"{answer.Node}: {answer.Error}");
                continue;
            }

            Add(named, use.Named);
            Add(unnamed, use.Unnamed);
        }
    }

    /// <summary>The statements that named the edition <paramref name="number"/>, and the time of the last one (zero for none).</summary>
    internal (long Requests, long LastMs) Named(long number) => named.GetValueOrDefault(number);

    /// <summary>The statements with no edition during the migration that creates <paramref name="number"/>.</summary>
    internal (long Requests, long LastMs) Unnamed(long number) => unnamed.GetValueOrDefault(number);

    private static void Add(Dictionary<long, (long Requests, long LastMs)> sums, List<EditionUseCount> counts)
    {
        foreach (EditionUseCount count in counts)
        {
            (long requests, long lastMs) = sums.GetValueOrDefault(count.Number);
            sums[count.Number] = (requests + count.Requests, Math.Max(lastMs, count.LastRequestMs));
        }
    }
}
