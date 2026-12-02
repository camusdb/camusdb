/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Catalogs.Transactional;

/// <summary>
/// What one node remembers of the announcements, publishes and aborts of transactions' schema changes
/// that it applied to one database: a counter that moves with each of them, and for the last
/// <see cref="Capacity"/> of them the names of the relations the change set changes.
///
/// <para><b>Purpose.</b> A read statement must start again when a change set of a relation it reads was
/// applied while it bound its objects (<c>ConsistentSelectCursor</c>). The counter alone answers that
/// for every change set of the database, so a statement that scans one table for longer than the time
/// between two schema-changing commits anywhere in the database would never finish. With the names, a
/// statement starts again only for the relations it reads.</para>
///
/// <para><b>Reads.</b> The common read is <see cref="Sequence"/>, one volatile read. A statement asks
/// for names only after it saw the counter move, and that read takes the lock. A reader that asks for
/// records the log no longer holds gets no answer and must assume every relation changed.</para>
///
/// <para>In memory only, per node: a statement cannot be older than the process.</para>
/// </summary>
internal sealed class ChangeSetActivityLog
{
    /// <summary>
    /// How many records the log keeps. A statement that binds its objects across more of them starts
    /// again whatever they changed.
    /// </summary>
    internal const int Capacity = 1024;

    private readonly Lock sync = new();

    // names[n % Capacity] holds the record of activity n, for the last Capacity activities. A null slot
    // is a record that changes every relation. Allocated at the first record. Guarded by sync.
    private IReadOnlySet<string>?[]? names;

    private long sequence;

    /// <summary>The number of records ever added. Two equal readings mean that nothing was applied between them.</summary>
    internal long Sequence => Volatile.Read(ref sequence);

    /// <summary>
    /// Adds a record. <paramref name="relationNames"/> are the names of the tables and views the change
    /// set changes, under every name they have before and after it; null when every relation may have
    /// changed. The caller must not change the set afterwards.
    ///
    /// <para>Call it after the change is in the shared schema: after the pending change set is recorded,
    /// and after the published catalog is installed with the snapshot floor raised. A reader that takes
    /// its reading of <see cref="Sequence"/> before this call then either meets the change in the schema
    /// or sees the counter move.</para>
    /// </summary>
    internal void Add(IReadOnlySet<string>? relationNames)
    {
        lock (sync)
        {
            names ??= new IReadOnlySet<string>?[Capacity];

            long next = sequence + 1;
            names[next % Capacity] = relationNames;

            // Published after the slot is written, so a reader that sees the new count finds its record.
            Volatile.Write(ref sequence, next);
        }
    }

    /// <summary>
    /// Adds to <paramref name="into"/> the relation names of every record added after the reading
    /// <paramref name="since"/> of <see cref="Sequence"/>. Returns false when one of those records
    /// changes every relation, or is no longer held: the caller must then assume that every relation
    /// changed.
    /// </summary>
    internal bool TryCollectSince(long since, HashSet<string> into)
    {
        lock (sync)
        {
            if (sequence - since > Capacity || names is null)
                return sequence == since;

            for (long n = since + 1; n <= sequence; n++)
            {
                if (names[n % Capacity] is not { } changed)
                    return false;

                into.UnionWith(changed);
            }

            return true;
        }
    }
}
