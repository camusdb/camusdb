/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Diagnostics;

/// <summary>
/// Node-to-node channel for the cluster forms of the activity statements: it asks one peer for its
/// running statements, its connections, its open transactions, its index counters or its resources, and
/// asks it to cancel one of its statements or kill one of its transactions. The target is
/// addressed by its Raft endpoint, as the other node-to-node channels do; each implementation owns
/// the mapping to its own wire address.
///
/// <para><b>The peer applies the visibility rule, not the caller.</b> The caller sends the
/// <see cref="ActivityViewer"/> it resolved, and the peer filters its own rows with it, so another
/// user's SQL text never leaves the node that holds it. The channel is authenticated by the cluster's
/// node secret, which is what lets the peer trust the viewer it receives. Index counters and node stats
/// have nothing to filter by user. For those the asking node checks its caller first, and the peer
/// answers any node that has the secret.</para>
///
/// <para>Contract for implementations: no transparent retries, and every failure surfaces as a
/// thrown exception. The caller decides what a failure means: a list reports it as an error row, a
/// cancel as <see cref="CamusDBErrorCodes.QueryOwnerUnreachable"/>, a kill as
/// <see cref="CamusDBErrorCodes.TransactionOwnerUnreachable"/>.</para>
/// </summary>
public interface IClusterActivityTransport
{
    /// <summary>The running statements of <paramref name="targetRaftEndpoint"/> that <paramref name="viewer"/> may see.</summary>
    Task<List<QueryActivityRow>> ListQueriesAsync(string targetRaftEndpoint, ActivityViewer viewer, CancellationToken cancellationToken);

    /// <summary>The open connections of <paramref name="targetRaftEndpoint"/> that <paramref name="viewer"/> may see.</summary>
    Task<List<ConnectionActivityRow>> ListConnectionsAsync(string targetRaftEndpoint, ActivityViewer viewer, CancellationToken cancellationToken);

    /// <summary>Asks <paramref name="targetRaftEndpoint"/> to cancel its statement <paramref name="queryId"/>.</summary>
    Task<QueryCancelOutcome> CancelAsync(string targetRaftEndpoint, string queryId, ActivityViewer viewer, CancellationToken cancellationToken);

    /// <summary>The open explicit transactions of <paramref name="targetRaftEndpoint"/> that <paramref name="viewer"/> may see.</summary>
    Task<List<TransactionActivityRow>> ListTransactionsAsync(string targetRaftEndpoint, ActivityViewer viewer, CancellationToken cancellationToken);

    /// <summary>
    /// Asks <paramref name="targetRaftEndpoint"/> to kill its transaction <paramref name="transactionId"/>.
    /// A rollback that failed on the owner surfaces as a <see cref="CamusDBException"/> with the owner's
    /// error code; any other failure means the owner did not answer.
    /// </summary>
    Task<TransactionKillOutcome> KillTransactionAsync(
        string targetRaftEndpoint, string transactionId, ActivityViewer viewer, TransactionKiller killedBy, CancellationToken cancellationToken);

    /// <summary>
    /// The index counters that <paramref name="targetRaftEndpoint"/> holds for a database, or for one
    /// table of it. The peer answers from memory and must not open the database for this.
    /// </summary>
    Task<NodeIndexUsage> GetIndexUsageAsync(string targetRaftEndpoint, string databaseId, string? tableId, CancellationToken cancellationToken);

    /// <summary>
    /// The counts of schema edition use that <paramref name="targetRaftEndpoint"/> holds for a database. The peer
    /// answers from memory and must not open the database for this.
    /// </summary>
    Task<Catalogs.Editions.NodeEditionUse> GetEditionUseAsync(string targetRaftEndpoint, string databaseId, CancellationToken cancellationToken);

    /// <summary>The disk, CPU and memory of <paramref name="targetRaftEndpoint"/>.</summary>
    Task<NodeStats> GetNodeStatsAsync(string targetRaftEndpoint, CancellationToken cancellationToken);
}
