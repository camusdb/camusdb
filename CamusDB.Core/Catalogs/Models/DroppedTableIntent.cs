/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander.Time;

namespace CamusDB.Core.Catalogs.Models;

/// <summary>
/// One table that a committed <c>DropTable</c> delta removed from this node's schema, with what its
/// checkpoint must write: the delete of the table's meta key, and the orphan record of a deferred drop or
/// the purge record of a drop without retention.
///
/// <para><b>Why an intent and not only the proposer's checkpoint.</b> The delta commits in the schema log
/// before the proposer writes its checkpoint, in another KV transaction. A proposer that crashes in between,
/// or whose checkpoint fails every attempt, leaves the committed drop without its checkpoint. The next
/// checkpoint of another node then moves the persisted version past the drop while the table's meta key
/// stays, so a later open loads the dropped table again, and nothing names its data. Every node records
/// this intent when it applies the delta, live or in a WAL replay, and every checkpoint the node writes
/// persists the intents it still holds (<c>DroppedTableStore</c>), as it does for the contents a
/// <c>TRUNCATE</c> retired (<see cref="ContentsRetirementIntent"/>).</para>
///
/// <para><b>It carries what the delta carried.</b> The apply removed the table from the schema, so the
/// checkpoint cannot read it there. Everything comes from the replicated payload, or from the schema every
/// node holds right before the drop, so every node writes the same record.</para>
///
/// <para><b>A drop inside a transaction is a delta of the publish.</b> Each <c>DropTable</c> delta of a
/// published change set records its own intent. Its <see cref="Purge"/> is null, because the change set
/// wrote the purge record of a drop without retention in the transaction's own KV commit. The change set
/// drops the owned sequences in deltas of their own, so <see cref="SequenceIds"/> is empty.</para>
/// </summary>
internal sealed class DroppedTableIntent
{
    /// <summary>The immutable id of the dropped relation.</summary>
    public required string TableId { get; init; }

    /// <summary>The name the relation had, for the orphan record of a deferred drop.</summary>
    public required string TableName { get; init; }

    /// <summary>The schema version the drop moved the schema to.</summary>
    public required long ToVersion { get; init; }

    /// <summary>The timestamp of the drop entry, for the orphan record of a deferred drop.</summary>
    public required HLCTimestamp DroppedAt { get; init; }

    /// <summary>True for a deferred drop, which keeps the data under an orphan record.</summary>
    public required bool Deferred { get; init; }

    /// <summary>
    /// The purge record of a drop without retention outside a transaction; null for a deferred drop, and for
    /// a drop whose entry carries no purge data (written before the field existed).
    /// </summary>
    public DeferredPurgeRecord? Purge { get; init; }

    /// <summary>The ids of the owned sequences the delta removed, whose catalog keys the checkpoint deletes.</summary>
    public IReadOnlyList<string> SequenceIds { get; init; } = [];

    /// <summary>
    /// For a deferred drop inside a transaction: the relation as the change set left it right before the drop,
    /// without its column history. The orphan record is built from it, because the persisted table key holds
    /// an older layout when the same change set altered the relation, and the rows the transaction wrote use
    /// the new one. Null for a drop outside a transaction, whose orphan record reads the persisted key.
    /// </summary>
    public TableSchema? CapturedSchema { get; init; }
}
