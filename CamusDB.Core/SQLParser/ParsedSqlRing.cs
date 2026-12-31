/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.SQLParser;

/// <summary>
/// The eviction order of <see cref="SqlParserCache"/>: its entries in a circle, with a hand that selects the
/// next one to evict (the CLOCK algorithm). The hand passes an entry that a lookup used since the last pass and
/// clears its flag. It selects the first entry that no lookup used.
///
/// <para><b>Why CLOCK.</b> A lookup only sets a flag, so it takes no lock. An exact order of last use would make
/// each lookup move its entry in a shared list.</para>
///
/// <para><b>Why the entries hold the links.</b> A removal from the middle takes constant time and frees the
/// tree of the entry at once. A queue would keep a removed entry until the hand reaches it.</para>
///
/// <para>The class has no lock. <see cref="SqlParserCache"/> calls it under its own.</para>
/// </summary>
internal sealed class ParsedSqlRing
{
    private ParsedSqlCacheEntry? _hand;

    public int Count { get; private set; }

    /// <summary>The sum of <see cref="ParsedSqlCacheEntry.EstimatedBytes"/> of the entries.</summary>
    public long Bytes { get; private set; }

    /// <summary>
    /// Adds an entry directly behind the hand, so the hand examines every other entry before this one. A new
    /// statement therefore stays for the later lookups of the request that parsed it.
    /// </summary>
    public void Add(ParsedSqlCacheEntry entry)
    {
        if (_hand is null)
        {
            entry.Next = entry;
            entry.Previous = entry;
            _hand = entry;
        }
        else
        {
            ParsedSqlCacheEntry last = _hand.Previous!;
            entry.Next = _hand;
            entry.Previous = last;
            last.Next = entry;
            _hand.Previous = entry;
        }

        Count++;
        Bytes += entry.EstimatedBytes;
    }

    /// <summary>Removes an entry that is in the ring. The caller makes sure that it is.</summary>
    public void Remove(ParsedSqlCacheEntry entry)
    {
        if (ReferenceEquals(entry.Next, entry))
        {
            _hand = null;
        }
        else
        {
            entry.Previous!.Next = entry.Next;
            entry.Next!.Previous = entry.Previous;

            if (ReferenceEquals(_hand, entry))
                _hand = entry.Next;
        }

        // A thread that still reads the removed entry must not keep its old neighbors in memory.
        entry.Next = null;
        entry.Previous = null;

        Count--;
        Bytes -= entry.EstimatedBytes;
    }

    /// <summary>
    /// Moves the hand to the next entry to evict and returns it, or null when the ring is empty. The entry stays
    /// in the ring.
    ///
    /// <para>The hand makes one turn at most. When every entry has its flag set, the turn clears them all and
    /// ends at the entry where it started, which then leaves although a lookup used it. The limit also stops
    /// the hand while other threads set the flags again.</para>
    /// </summary>
    public ParsedSqlCacheEntry? NextVictim()
    {
        if (_hand is null)
            return null;

        for (int examined = 0; examined < Count && _hand.TakeUsed(); examined++)
            _hand = _hand.Next!;

        return _hand;
    }

    public void Clear()
    {
        _hand = null;
        Count = 0;
        Bytes = 0;
    }
}
