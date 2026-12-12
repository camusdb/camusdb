/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Core.Catalogs.Replication;

/// <summary>
/// Refuses a schema change that a node of an older build in the roster cannot apply, before the change is
/// proposed. A node applies the schema log in order and fails an op it does not know with "Unknown schema
/// operation". It then applies no later entry of that database until it is upgraded, so one such change in a
/// rolling upgrade stops every later schema change on each older node.
///
/// <para><b>How.</b> The proposer asks each roster peer for the highest <see cref="SchemaOp"/> its build knows
/// (<see cref="ISchemaOpsPeerProbe"/>), in parallel and bounded by one probe timeout, and refuses with
/// <see cref="CamusDBErrorCodes.NodeBuildTooOld"/> when a peer that answers cannot apply the op. A peer without
/// the probe endpoint answers 404 and counts as such a peer. A peer that does not answer is skipped, as the
/// extension build check skips it: a down node is not a reason to refuse. When it comes back on an older build it
/// stops at the entry, and the strict acknowledgement of the guarded ops
/// (<c>SchemaChangePublisher.RequiresEveryLiveNode</c>) keeps a statement from reporting success while a live
/// node has not applied it.</para>
///
/// <para><b>Which ops.</b> <see cref="IsGuarded"/> lists them. Each statement that proposes a guarded op calls
/// <see cref="RequirePeersKnowAsync"/> before it takes a lock, and the commit of a transaction's change set checks
/// its deltas (<see cref="HighestGuarded"/>), because the change set reaches the log at <c>COMMIT</c>.</para>
///
/// <para>Standalone mode, and a node without a node-to-node channel, have no peers to ask, and the gate passes.</para>
/// </summary>
internal static class SchemaOpsPeerGate
{
    /// <summary>How long one peer may take to answer the probe.</summary>
    private static readonly TimeSpan PeerProbeTimeout = TimeSpan.FromSeconds(2);

    /// <summary>The highest schema op this build knows: what this node answers the probe with.</summary>
    internal static readonly int ThisBuild = HighestDefinedOp();

    /// <summary>
    /// True for an op that the gate guards: the changes of what <c>PUBLIC</c> may execute. No release before them
    /// knows them, and the release that added them added no probe endpoint either.
    /// </summary>
    internal static bool IsGuarded(SchemaOp op) =>
        op is SchemaOp.SetExtensionPublicExecute or SchemaOp.SetFunctionPublicExecute or SchemaOp.SetProcedurePublicExecute;

    /// <summary>The highest guarded op among <paramref name="deltas"/>, or null when none is guarded.</summary>
    internal static SchemaOp? HighestGuarded(IEnumerable<SchemaChangeLogEntry> deltas)
    {
        SchemaOp? highest = null;

        foreach (SchemaChangeLogEntry delta in deltas)
        {
            if (IsGuarded(delta.Op) && (highest is null || delta.Op > highest.Value))
                highest = delta.Op;
        }

        return highest;
    }

    /// <summary>
    /// Throws <see cref="CamusDBErrorCodes.NodeBuildTooOld"/> when a roster peer of <paramref name="node"/> answers that
    /// its build cannot apply <paramref name="op"/>. <paramref name="describeRefusal"/> receives the endpoints of those
    /// peers, comma separated, and returns the message. Holds no lock: call it before the statement takes one, as the
    /// probe can take up to its timeout.
    /// </summary>
    internal static async Task RequirePeersKnowAsync(EmbeddedKahuna node, SchemaOp op, Func<string, string> describeRefusal)
    {
        if (!node.IsClusterMode || node.SchemaOpsPeerProbe is not { } probe)
            return;

        IReadOnlyList<string> peers = node.GetRosterPeerEndpoints();

        if (peers.Count == 0)
            return;

        using CancellationTokenSource timeout = new(PeerProbeTimeout);

        Task<SchemaOpsProbeAnswer>[] probes = new Task<SchemaOpsProbeAnswer>[peers.Count];
        for (int i = 0; i < probes.Length; i++)
            probes[i] = probe.ProbeSchemaOpsAsync(peers[i], timeout.Token);

        SchemaOpsProbeAnswer[] answers = await Task.WhenAll(probes).ConfigureAwait(false);

        List<string>? lacking = null;

        for (int i = 0; i < answers.Length; i++)
        {
            if (answers[i].LacksOp((int)op))
                (lacking ??= []).Add(peers[i]);
        }

        if (lacking is not null)
            throw new CamusDBException(CamusDBErrorCodes.NodeBuildTooOld, describeRefusal(string.Join(", ", lacking)));
    }

    private static int HighestDefinedOp()
    {
        int highest = 0;

        foreach (SchemaOp op in Enum.GetValues<SchemaOp>())
            highest = Math.Max(highest, (int)op);

        return highest;
    }
}
