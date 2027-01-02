
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// What a cacheable statement holds in the <see cref="CachePublishGate"/> while it runs: its snapshot and, for each
/// table that it read, the number of the newest write that the gate knew when the statement took the fence of the
/// table. The gate compares every later write of the table with the reads of the statement before it stores the result.
///
/// <para><b>Open and closed.</b> The gate keeps the finished writes of a table only while a statement that read the
/// table is open. The owner therefore closes the token when the statement ends, with or without an entry
/// (<see cref="CachePublishGate.EndRead"/>). A closed token stores nothing.</para>
///
/// <para>The gate changes this object, under its lock.</para>
/// </summary>
public sealed class CacheGenerationToken
{
    /// <summary>
    /// For each keyspace that the statement read, the number of the newest write at its first touch. A number that is
    /// higher belongs to a write that the statement can lack.
    /// </summary>
    internal Dictionary<string, long> Generations { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// The snapshot the statement reads at, or Zero when it reads the latest committed values. It is older than the
    /// fence of each table, so a write can commit above it and still be older than the fence.
    /// </summary>
    public HLCTimestamp ReadTimestamp { get; }

    /// <summary>Monotonic timestamp (Environment.TickCount64) when this token was minted.</summary>
    public long MintedAtMs { get; }

    /// <summary>
    /// What the statement read, or null before its last read. With null every write to one of its tables refuses the
    /// result.
    /// </summary>
    internal StatementReads? Reads { get; set; }

    /// <summary>
    /// True when a write that is older than a fence has a commit time above <see cref="ReadTimestamp"/>. Its rows are
    /// not in the result.
    /// </summary>
    internal bool LacksEarlierWrite { get; set; }

    /// <summary>True when the gate no longer keeps the writes for this statement.</summary>
    internal bool IsClosed { get; set; }

    internal CacheGenerationToken(HLCTimestamp readTimestamp)
    {
        ReadTimestamp = readTimestamp;
        MintedAtMs    = Environment.TickCount64;
    }
}
