/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Net;
using System.Net.Http;
using System.Net.Http.Json;
using CamusDB.Core.Config;

namespace CamusDB.Core.Diagnostics;

/// <summary>
/// Production <see cref="IClusterActivityTransport"/>: POSTs to the peer's
/// <c>/internal/activity/*</c> endpoints with the cluster's node secret, as the settings forwarder
/// and the query-fragment transport do. The bodies are small JSON documents; the peer's answer is
/// bounded by the number of statements and connections it holds open, or by the number of indexes it
/// counts for one database.
///
/// <para>No retries, and no timeout of its own: the caller passes a token that carries the per-peer
/// timeout, and decides what a failure means.</para>
/// </summary>
public sealed class HttpClusterActivityTransport : IClusterActivityTransport
{
    private readonly HttpClient httpClient;

    private readonly PeerEndpointResolver resolver;

    private readonly string? nodeSecret;

    public HttpClusterActivityTransport(HttpClient httpClient, PeerEndpointResolver resolver, string? nodeSecret)
    {
        // The caller's token is the only deadline, so the client's own default must not cut it short.
        httpClient.Timeout = Timeout.InfiniteTimeSpan;
        this.httpClient = httpClient;
        this.resolver = resolver;
        this.nodeSecret = nodeSecret;
    }

    public async Task<List<QueryActivityRow>> ListQueriesAsync(string targetRaftEndpoint, ActivityViewer viewer, CancellationToken cancellationToken)
        => await PostAsync<ClusterActivityWire.ListRequest, List<QueryActivityRow>>(
            targetRaftEndpoint, ClusterActivityWire.QueriesPath, new ClusterActivityWire.ListRequest(viewer), cancellationToken).ConfigureAwait(false);

    public async Task<List<ConnectionActivityRow>> ListConnectionsAsync(string targetRaftEndpoint, ActivityViewer viewer, CancellationToken cancellationToken)
        => await PostAsync<ClusterActivityWire.ListRequest, List<ConnectionActivityRow>>(
            targetRaftEndpoint, ClusterActivityWire.ConnectionsPath, new ClusterActivityWire.ListRequest(viewer), cancellationToken).ConfigureAwait(false);

    public async Task<QueryCancelOutcome> CancelAsync(string targetRaftEndpoint, string queryId, ActivityViewer viewer, CancellationToken cancellationToken)
    {
        ClusterActivityWire.CancelResponse response = await PostAsync<ClusterActivityWire.CancelRequest, ClusterActivityWire.CancelResponse>(
            targetRaftEndpoint, ClusterActivityWire.CancelPath, new ClusterActivityWire.CancelRequest(queryId, viewer), cancellationToken).ConfigureAwait(false);

        return response.Outcome;
    }

    public async Task<List<TransactionActivityRow>> ListTransactionsAsync(string targetRaftEndpoint, ActivityViewer viewer, CancellationToken cancellationToken)
        => await PostAsync<ClusterActivityWire.ListRequest, List<TransactionActivityRow>>(
            targetRaftEndpoint, ClusterActivityWire.TransactionsPath, new ClusterActivityWire.ListRequest(viewer), cancellationToken).ConfigureAwait(false);

    public async Task<TransactionKillOutcome> KillTransactionAsync(
        string targetRaftEndpoint, string transactionId, ActivityViewer viewer, TransactionKiller killedBy, CancellationToken cancellationToken)
    {
        ClusterActivityWire.KillTransactionResponse response = await PostAsync<ClusterActivityWire.KillTransactionRequest, ClusterActivityWire.KillTransactionResponse>(
            targetRaftEndpoint, ClusterActivityWire.KillTransactionPath,
            new ClusterActivityWire.KillTransactionRequest(transactionId, viewer, killedBy), cancellationToken).ConfigureAwait(false);

        if (response.ErrorCode is not null)
            throw new CamusDBException(response.ErrorCode, response.ErrorMessage ?? "");

        return response.Outcome;
    }

    public Task<NodeIndexUsage> GetIndexUsageAsync(string targetRaftEndpoint, string databaseId, string? tableId, CancellationToken cancellationToken)
        => PostAsync<ClusterActivityWire.IndexUsageRequest, NodeIndexUsage>(
            targetRaftEndpoint, ClusterActivityWire.IndexUsagePath, new ClusterActivityWire.IndexUsageRequest(databaseId, tableId), cancellationToken);

    public Task<Catalogs.Editions.NodeEditionUse> GetEditionUseAsync(string targetRaftEndpoint, string databaseId, CancellationToken cancellationToken)
        => PostAsync<ClusterActivityWire.EditionUseRequest, Catalogs.Editions.NodeEditionUse>(
            targetRaftEndpoint, ClusterActivityWire.EditionUsePath, new ClusterActivityWire.EditionUseRequest(databaseId), cancellationToken);

    public Task<NodeStats> GetNodeStatsAsync(string targetRaftEndpoint, CancellationToken cancellationToken)
        => PostAsync<ClusterActivityWire.NodeStatsRequest, NodeStats>(
            targetRaftEndpoint, ClusterActivityWire.NodeStatsPath, new ClusterActivityWire.NodeStatsRequest(), cancellationToken);

    private async Task<TResponse> PostAsync<TRequest, TResponse>(
        string targetRaftEndpoint, string path, TRequest body, CancellationToken cancellationToken)
    {
        Uri target = new(resolver.Resolve(targetRaftEndpoint), path);

        using HttpRequestMessage message = new(HttpMethod.Post, target) { Content = JsonContent.Create(body) };

        if (!string.IsNullOrEmpty(nodeSecret))
            message.Headers.TryAddWithoutValidation("X-Camus-Node-Secret", nodeSecret);

        using HttpResponseMessage response = await httpClient.SendAsync(message, cancellationToken).ConfigureAwait(false);

        // During a rolling upgrade a peer can be too old to have the route.
        if (response.StatusCode == HttpStatusCode.NotFound)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Node '{targetRaftEndpoint}' does not have {path} (HTTP 404). It may run an older version");

        if (!response.IsSuccessStatusCode)
        {
            string text = await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Activity request to '{targetRaftEndpoint}' failed with HTTP {(int)response.StatusCode}: {text}");
        }

        return await response.Content.ReadFromJsonAsync<TResponse>(cancellationToken).ConfigureAwait(false)
            ?? throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Activity request to '{targetRaftEndpoint}' returned an empty body");
    }
}
