
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Cache.Cluster;
using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// Keeps a result out of the cache when a write that it does not hold committed while its statement ran.
///
/// <para><b>Keyspaces.</b> The gate has one state for each table, under the row keyspace of the table
/// (<c>{dbId}:{tableId}|r</c>), and one for the eviction markers of each database. Every write to a table counts for
/// its row keyspace, also a write that has index keys only. Never pass the key of a row to this class.</para>
///
/// <para><b>Order of a statement.</b></para>
/// <list type="number">
///   <item><description>
///     <see cref="BeginRead"/> for each table, before the first read of that table. The token keeps the number of the
///     newest write of the gate.
///     <see cref="QueryDependencyCollector.TouchTable(CamusDB.Core.Storage.Kv.KvTableStore)"/> makes the call.
///   </description></item>
///   <item><description>The reads.</description></item>
///   <item><description>
///     <see cref="TryPublish"/>. It compares each write that is in progress, and each write that ended after the fence
///     of its table, with the reads of the statement. One write that can be missing from the result refuses it.
///   </description></item>
///   <item><description>
///     <see cref="EndRead"/>, also when there is no entry. The gate keeps the finished writes of a table only for the
///     statements that are open.
///   </description></item>
/// </list>
///
/// <para><b>Order of a write of this node</b> (<see cref="CommitCacheFence"/>).</para>
/// <list type="number">
///   <item><description>
///     <see cref="BeginWrite"/>, before the commit request leaves the node. From here on no result that the write
///     concerns is stored. Then the cache holds the entries that the write concerns, so no reader gets them
///     (<see cref="IQueryResultCache.HoldByModifiedKeys"/>). An entry cannot appear between the two steps.
///   </description></item>
///   <item><description>
///     After the commit, and when the outcome stays unknown for good: <see cref="EndWrite"/>, and then the cache
///     removes the entries that it holds.
///   </description></item>
///   <item><description>
///     After a <b>definite</b> end with no commit: <see cref="AbortWrite"/>, and then the cache releases the entries.
///   </description></item>
/// </list>
/// <para>The write can be readable from the moment of the commit request to step 2. That time is short when the answer
/// arrives, and it is the whole retry budget when the answer is lost. Neither an old entry nor a new one is served in
/// it.</para>
///
/// <para><b>Writes of other nodes.</b> A watch on the table reports them (<see cref="Cluster.CacheWatch"/>), and the
/// commit time decides which statements saw them:</para>
/// <list type="bullet">
///   <item><description>
///     <see cref="BeginWatch"/> when the watch is registered. It counts as a write to the whole table at that moment,
///     because the watch reports no earlier one. A result read at or after that moment holds the earlier ones.
///   </description></item>
///   <item><description>
///     <see cref="ApplyWatchedWrites"/> for the writes that the watch reports. A statement that reads at or above the
///     commit time holds the write, so the late report of a write of this node refuses nothing new.
///   </description></item>
///   <item><description>
///     <see cref="EndWatch"/> when the watch ends for any reason. It can have missed a write, so it counts as a write
///     to the whole table with no known commit time.
///   </description></item>
/// </list>
///
/// <para><b>Two rules of the store.</b> A read at a snapshot returns every commit at or below the snapshot, and a
/// write that follows the read of its key commits above it. The first rule makes the highest commit time sufficient
/// for the writes from before the fence of a table.</para>
///
/// <para><b>False refusals.</b> A statement that read the whole table is refused by every write to the table. So is
/// each statement when the keys of a write are not known, or when more writes ended than the gate keeps
/// (<see cref="MaxKeptKeys"/>). A refusal costs one more miss. A stale entry is never acceptable.</para>
///
/// <para><b>Locks.</b> Every method takes one lock for a short time. The callbacks run under it, and they take the lock
/// of <see cref="QueryResultCache"/>. The order is always the lock of the gate first and the lock of the cache second,
/// so code that holds the lock of the cache must not call this class. A watch calls the gate under its own lock
/// (<see cref="Cluster.CacheWatch"/>), so a callback must not call a watch. The collector calls
/// <see cref="BeginRead"/> under its lock, so this class must not call a collector.</para>
/// </summary>
public sealed class CachePublishGate
{
    /// <summary>
    /// The most keys of finished writes that the gate keeps for one table. When there are more, the oldest writes go,
    /// and a statement from before them is refused.
    /// </summary>
    internal const int MaxKeptKeys = 16_384;

    /// <summary>
    /// How long a statement can stay open. Nobody closes the token of a cursor that is never read, and the finished
    /// writes of its tables would stay with it.
    /// </summary>
    internal const int MaxReadAgeMs = 600_000;

    /// <summary>How long the state of a table stays after its last use (<see cref="Sweep"/>).</summary>
    internal const int MaxIdleAgeMs = 600_000;

    /// <summary>What the gate knows about the writes of one table.</summary>
    private sealed class TableWrites(HLCTimestamp highestCommit)
    {
        /// <summary>The highest commit time of the writes that ended. Commits reach the gate in any order.</summary>
        public HLCTimestamp HighestCommit = highestCommit;

        /// <summary>True while a watch reports the writes of the other nodes.</summary>
        public bool Watched;

        /// <summary>The number of open statements that read the table.</summary>
        public int Readers;

        /// <summary>The writes of this node from before their commit request to their outcome.</summary>
        public readonly List<CacheWrite> InProgress = [];

        /// <summary>The writes that ended while a statement is open, oldest first.</summary>
        public readonly List<CacheWrite> Finished = [];

        /// <summary>The sum of the sizes of <see cref="Finished"/>.</summary>
        public int FinishedKeys;

        /// <summary>The number of the newest write that was dropped from <see cref="Finished"/>.</summary>
        public long DroppedUpTo;

        public long LastUsedMs = Environment.TickCount64;

        public void RaiseCommit(HLCTimestamp commitTimestamp)
        {
            if (commitTimestamp > HighestCommit)
                HighestCommit = commitTimestamp;
        }

        /// <summary>Keeps a finished write for the open statements.</summary>
        public void Keep(CacheWrite write)
        {
            LastUsedMs = Environment.TickCount64;

            if (Readers == 0)
                return;

            Finished.Add(write);
            FinishedKeys += write.Size;

            if (FinishedKeys <= MaxKeptKeys)
                return;

            // More than necessary goes at once, because each removal moves the writes that stay.
            int dropped = 0;

            while (dropped < Finished.Count && FinishedKeys > MaxKeptKeys / 2)
                FinishedKeys -= Finished[dropped++].Size;

            DroppedUpTo = Finished[dropped - 1].EndNumber;
            Finished.RemoveRange(0, dropped);
        }

        public void EndReader()
        {
            LastUsedMs = Environment.TickCount64;

            if (--Readers > 0)
                return;

            Finished.Clear();
            FinishedKeys = 0;
            DroppedUpTo = 0;
        }
    }

    private readonly Lock sync = new();

    private readonly Dictionary<string, TableWrites> tables = new(StringComparer.Ordinal);

    private readonly HashSet<CacheGenerationToken> openReads = [];

    /// <summary>Counts the begin and the end of every write, so each one has a place in one order.</summary>
    private long lastNumber;

    /// <summary>
    /// The highest commit time of the states that <see cref="Sweep"/> removed. A new state begins with it, so a
    /// statement with an older snapshot is refused as it was before the removal.
    /// </summary>
    private HLCTimestamp removedCommit;

    /// <summary>
    /// What a statement learns about one keyspace when it takes the fence, before it reads the keyspace.
    /// </summary>
    /// <param name="WriteInProgress">
    /// A write whose keys are not known has no outcome yet. It concerns every statement of the table, so the statement
    /// can stop its work for the cache at once. A write with known keys is compared at the publish.
    /// </param>
    /// <param name="CommittedAfterRead">
    /// A write from before the fence committed above the snapshot of the statement, so its rows are not in the result.
    /// The publish is refused.
    /// </param>
    internal readonly record struct Observation(bool WriteInProgress, bool CommittedAfterRead);

    /// <summary>
    /// Takes the fence of one keyspace for a statement that is about to read it. A second call for the same keyspace
    /// changes nothing, because the first one is the only one from before every read.
    /// </summary>
    internal Observation BeginRead(CacheGenerationToken token, string keyspace)
    {
        lock (sync)
        {
            TableWrites table = TableOf(keyspace);

            // A read of the latest values has no time to compare with a write that a watch reports, so its result is
            // never complete there.
            bool committedAfterRead = token.ReadTimestamp.IsNull() ? table.Watched : table.HighestCommit > token.ReadTimestamp;

            if (!token.IsClosed && token.Generations.TryAdd(keyspace, lastNumber))
            {
                table.Readers++;
                token.LacksEarlierWrite |= committedAfterRead;
                openReads.Add(token);
            }

            return new(table.InProgress.Exists(static write => !write.KeysAreKnown), committedAfterRead);
        }
    }

    /// <summary>Closes the token of a statement. The gate forgets the writes that it kept for it.</summary>
    internal void EndRead(CacheGenerationToken token)
    {
        lock (sync)
            CloseLocked(token);
    }

    private void CloseLocked(CacheGenerationToken token)
    {
        if (token.IsClosed)
            return;

        token.IsClosed = true;
        openReads.Remove(token);

        foreach (string keyspace in token.Generations.Keys)
            tables[keyspace].EndReader();
    }

    /// <summary>
    /// Runs <paramref name="store"/> when the result holds every write that it must hold, and returns whether it ran.
    /// The check and the store are one step: a write that begins later finds the entry, and a write that began earlier
    /// is compared here.
    ///
    /// <para>The writes that the gate knows at the call are compared with no lock, because a write can have many keys.
    /// Only the writes that began during that comparison are compared under the lock.</para>
    /// </summary>
    internal bool TryPublish(CacheGenerationToken token, Action store)
    {
        List<CacheWrite> writes = [];
        long compared;

        lock (sync)
        {
            if (!TryCollectLocked(token, beganAfter: 0, writes))
                return false;

            compared = lastNumber;
        }

        if (IsAnyMissing(writes, token))
            return false;

        lock (sync)
        {
            writes.Clear();

            if (!TryCollectLocked(token, compared, writes) || IsAnyMissing(writes, token))
                return false;

            store();
            return true;
        }
    }

    private static bool IsAnyMissing(List<CacheWrite> writes, CacheGenerationToken token)
    {
        foreach (CacheWrite write in writes)
        {
            if (write.IsMissingFrom(token.Reads, token.ReadTimestamp))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Adds each write that began after the number <paramref name="beganAfter"/> and that the statement can lack: the
    /// ones in progress, and the ones that ended after the fence of their table. Returns false when the statement is
    /// refused for another reason.
    /// </summary>
    private bool TryCollectLocked(CacheGenerationToken token, long beganAfter, List<CacheWrite> writes)
    {
        if (token.IsClosed || token.LacksEarlierWrite)
            return false;

        foreach ((string keyspace, long fence) in token.Generations)
        {
            TableWrites table = tables[keyspace];

            if (table.DroppedUpTo > fence || table.Watched && token.ReadTimestamp.IsNull())
                return false;

            foreach (CacheWrite write in table.InProgress)
            {
                if (write.BeginNumber > beganAfter)
                    writes.Add(write);
            }

            // Newest first, because the writes of a short statement are at the end.
            for (int i = table.Finished.Count - 1; i >= 0 && table.Finished[i].EndNumber > fence; i--)
            {
                if (table.Finished[i].BeginNumber > beganAfter)
                    writes.Add(table.Finished[i]);
            }
        }

        return true;
    }

    /// <summary>
    /// Registers a write of this node. Call it before the commit request leaves the node, and end it with exactly one
    /// of <see cref="EndWrite"/> and <see cref="AbortWrite"/>.
    /// </summary>
    internal void BeginWrite(CacheWrite write)
    {
        lock (sync)
        {
            write.BeginNumber = ++lastNumber;

            foreach (string keyspace in write.RowKeySpaces)
                TableOf(keyspace).InProgress.Add(write);
        }
    }

    /// <summary>
    /// Ends a write that committed, or that can have committed and gets no outcome. Each open statement that read its
    /// tables compares it at the publish. A statement that reads later is refused when its snapshot is below
    /// <paramref name="commitTimestamp"/>.
    /// </summary>
    /// <param name="commitTimestamp">
    /// The commit time of the write. For an unknown outcome pass a new reading of the local clock, which is above every
    /// snapshot this node chose before the call.
    /// </param>
    internal void EndWrite(CacheWrite write, HLCTimestamp commitTimestamp)
    {
        lock (sync)
        {
            RemoveFromProgressLocked(write);
            FinishLocked(write, commitTimestamp);
        }
    }

    /// <summary>
    /// Ends a write that did <b>not</b> commit: the coordinator aborted it, its rollback was confirmed, or no commit
    /// request left the node. Its rows were never visible, so it refuses no result from now on. Never use it for an
    /// unknown outcome.
    /// </summary>
    internal void AbortWrite(CacheWrite write)
    {
        lock (sync)
            RemoveFromProgressLocked(write);
    }

    private void RemoveFromProgressLocked(CacheWrite write)
    {
        foreach (string keyspace in write.RowKeySpaces)
        {
            TableWrites table = tables[keyspace];
            table.InProgress.Remove(write);
            table.LastUsedMs = Environment.TickCount64;
        }
    }

    private void FinishLocked(CacheWrite write, HLCTimestamp commitTimestamp)
    {
        write.EndNumber = ++lastNumber;

        // A write that had no begin of its own, for example one that a watch reported.
        if (write.BeginNumber == 0)
            write.BeginNumber = write.EndNumber;

        foreach (string keyspace in write.RowKeySpaces)
        {
            TableWrites table = TableOf(keyspace);
            table.RaiseCommit(commitTimestamp);
            table.Keep(write);
        }
    }

    /// <summary>
    /// Refuses every statement that took the fence of <paramref name="keyspace"/> before this call, and runs
    /// <paramref name="evict"/> in the same step. For <c>EVICT CACHE</c>, which is not a write to a table.
    /// </summary>
    /// <param name="fenceTimestamp">A statement that reads below this time is refused too; Zero for none.</param>
    internal void Fence(string keyspace, HLCTimestamp fenceTimestamp, Action evict)
    {
        lock (sync)
        {
            FinishLocked(CacheWrite.OfTables([keyspace]), fenceTimestamp);
            evict();
        }
    }

    /// <summary>
    /// A watch on the keyspace is registered, and reports every write that this node applies from now on. A write that
    /// this node applied before it is not reported. A result read at <paramref name="since"/> or later holds those
    /// writes, and an older one is refused.
    /// </summary>
    /// <param name="since">A time that is at or above the commit time of each write that the watch does not report.</param>
    /// <param name="evict">Removes the entries that depend on the keyspace. All of them are older than the watch.</param>
    internal void BeginWatch(string keyspace, HLCTimestamp since, Action evict)
    {
        lock (sync)
        {
            FinishLocked(CacheWrite.WholeTableAt(keyspace, since), since);
            TableOf(keyspace).Watched = true;
            evict();
        }
    }

    /// <summary>
    /// Applies writes that a watch reported. A statement that reads at or above the commit time of a write holds it, and
    /// so does one that read none of its keys.
    /// </summary>
    /// <param name="writes">Sorted by key (<see cref="WatchedWrite.CompareForEviction"/>).</param>
    /// <param name="highestCommit">The highest commit time of the writes.</param>
    /// <param name="evict">Removes each dependent entry that is older than the write it depends on.</param>
    internal void ApplyWatchedWrites(string keyspace, List<WatchedWrite> writes, HLCTimestamp highestCommit, Action evict)
    {
        lock (sync)
        {
            TableWrites table = TableOf(keyspace);

            if (table.Readers > 0)
                FinishLocked(CacheWrite.OfWatch(keyspace, writes), highestCommit);
            else
                table.RaiseCommit(highestCommit);

            evict();
        }
    }

    /// <summary>
    /// The watch on the keyspace ended, so a write of another node can go unreported from now on or went unreported
    /// already. Refuses every statement that took its fence before this call, and every statement that reads below
    /// <paramref name="fenceTimestamp"/>.
    /// </summary>
    /// <param name="fenceTimestamp">A new reading of the local clock.</param>
    /// <param name="evict">Removes the entries that depend on the keyspace.</param>
    internal void EndWatch(string keyspace, HLCTimestamp fenceTimestamp, Action evict)
    {
        lock (sync)
        {
            FinishLocked(CacheWrite.OfTables([keyspace]), fenceTimestamp);
            TableOf(keyspace).Watched = false;
            evict();
        }
    }

    /// <summary>
    /// True when a watch reports the writes of other nodes to every keyspace of <paramref name="token"/>. Call it from
    /// the store action of <see cref="TryPublish"/>: the lock of the gate is held there, so no watch can end between
    /// the answer and the insert. An entry that is stored without a watch is removed when one begins.
    /// </summary>
    internal bool AreAllWatched(CacheGenerationToken token)
    {
        lock (sync)
        {
            foreach (string keyspace in token.Generations.Keys)
            {
                if (!tables[keyspace].Watched)
                    return false;
            }

            return true;
        }
    }

    /// <summary>
    /// Closes the statements that are open for too long, and removes the state of each table that nothing used for
    /// <see cref="MaxIdleAgeMs"/>. A dropped table and a refreshed materialized view leave a state behind, so the
    /// states would grow with the age of the node.
    /// </summary>
    /// <param name="nowMs">A reading of <see cref="Environment.TickCount64"/>.</param>
    internal void Sweep(long nowMs)
    {
        lock (sync)
        {
            foreach (CacheGenerationToken token in openReads.Where(token => nowMs - token.MintedAtMs > MaxReadAgeMs).ToList())
                CloseLocked(token);

            foreach ((string keyspace, TableWrites table) in tables)
            {
                if (table.Watched || table.Readers > 0 || table.InProgress.Count > 0 || nowMs - table.LastUsedMs <= MaxIdleAgeMs)
                    continue;

                if (table.HighestCommit > removedCommit)
                    removedCommit = table.HighestCommit;

                tables.Remove(keyspace);
            }
        }
    }

    /// <summary>The number of tables that have a state, and the number of finished writes that are kept. For tests.</summary>
    internal (int Tables, int KeptWrites, int OpenReads) Size
    {
        get { lock (sync) return (tables.Count, tables.Values.Sum(static table => table.Finished.Count), openReads.Count); }
    }

    private TableWrites TableOf(string keyspace)
    {
        if (!tables.TryGetValue(keyspace, out TableWrites? table))
            tables[keyspace] = table = new TableWrites(removedCommit);

        return table;
    }
}
