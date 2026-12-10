/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Diagnostics;

/// <summary>
/// The index counters one node holds for one database, as <c>SHOW CLUSTER INDEX USAGE</c> asks for them.
///
/// <para><b>Ids, not names.</b> The node answers from its <see cref="IndexUsageRegistry"/> alone, which is
/// keyed by immutable ids, so it does not open the database to answer. The asking node has the catalog
/// and puts the names on the rows.</para>
///
/// <para>An index that is not in <paramref name="Counts"/> has no reads and no writes on that node since
/// <paramref name="StartedAt"/>: a statement that uses an index opens its table, and opening the table
/// creates the counter.</para>
/// </summary>
/// <param name="StartedAt">When the node started to count, which is when its process started.</param>
/// <param name="Counting">
/// Whether <c>index_usage_enabled</c> is on at the node now. The setting is node-scoped, so two nodes can
/// differ. Zero reads from a node that does not count say nothing.
/// </param>
/// <param name="Counts">One entry for each index the node tracks.</param>
public sealed record NodeIndexUsage(DateTime StartedAt, bool Counting, List<IndexUsageCount> Counts);

/// <summary>One reading of an <see cref="IndexUsageCounters"/>, with the ids it belongs to.</summary>
/// <param name="TableId">The relation id, <c>TableSchema.Id</c>.</param>
/// <param name="IndexId">The immutable kv id of the index, which a rename does not change.</param>
public sealed record IndexUsageCount(
    string TableId,
    string IndexId,
    long Reads,
    long ConstraintReads,
    long EntriesRead,
    long Writes,
    DateTime? LastReadAt,
    DateTime TrackedSince);
