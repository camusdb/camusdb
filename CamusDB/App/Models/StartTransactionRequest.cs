
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander.Time;

namespace CamusDB.App.Models;

public sealed class StartTransactionRequest
{
    public string? DatabaseName { get; set; }

    /// <summary>
    /// Optional isolation level for this transaction.
    /// Accepted values: <c>"ReadCommitted"</c> (default), <c>"Serializable"</c>.
    /// When absent, the server applies <see cref="CamusDB.Core.CamusDBOptions.DefaultIsolationLevel"/>.
    /// </summary>
    public string? IsolationLevel { get; set; }

    /// <summary>
    /// Optional transaction mode.
    /// Accepted values: <c>"ReadWrite"</c> (default), <c>"ReadOnly"</c>.
    /// </summary>
    public string? TransactionMode { get; set; }

    /// <summary>
    /// Optional locking mode for this transaction.
    /// Accepted values: <c>"Pessimistic"</c> (default), <c>"Optimistic"</c>.
    /// When absent, the server applies <see cref="CamusDB.Core.CamusDBOptions.DefaultTransactionLocking"/>.
    /// </summary>
    public string? Locking { get; set; }

    /// <summary>
    /// Optional admission priority for this transaction. Accepted values (case-insensitive):
    /// <c>"Background"</c>, <c>"Low"</c>, <c>"Normal"</c> (default), <c>"High"</c>, <c>"Critical"</c>.
    /// When absent, the server applies <see cref="CamusDB.Core.CamusDBOptions.DefaultTransactionPriority"/>.
    ///
    /// <para>Decides only which transaction the node starts first when it is at its configured
    /// concurrency ceiling — it has no effect on a node without one (the default), and never affects
    /// lock conflicts or isolation.</para>
    /// </summary>
    public string? Priority { get; set; }

    /// <summary>
    /// Optional causal token of the client's last commit, as <c>/commit-transaction</c> or an autocommit
    /// response returns it in its <c>causalToken</c> field (a JSON object with <c>n</c>, <c>l</c> and
    /// <c>c</c>; all three are needed). Every Read Committed SELECT of the transaction reads at a
    /// statement timestamp at least this value, and so does the snapshot of a Serializable read-only
    /// transaction, so it sees that commit even on a node whose clock is behind.
    /// </summary>
    public HLCTimestamp? CausalToken { get; set; }
}
