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
/// stops at the entry, and the strict acknowledgement that every guarded op has
/// (<c>SchemaChangePublisher.RequiresEveryLiveNode</c>) keeps a statement from reporting success while a live
/// node has not applied it.</para>
///
/// <para><c>BEGIN EDITION</c> calls the strict form, <see cref="RequireEveryPeerKnowsAsync"/>, which also refuses
/// while a peer does not answer.</para>
///
/// <para><b>Which ops.</b> <see cref="IsGuarded"/> lists them. Each statement that proposes a guarded op calls
/// <see cref="RequirePeersKnowAsync"/> before it takes a lock, and the commit of a transaction's change set checks
/// its deltas (<see cref="HighestGuarded"/>), because the change set reaches the log at <c>COMMIT</c>.</para>
///
/// <para><b>A new op.</b> Every op that the latest release does not define needs this gate. Add it to
/// <see cref="IsGuarded"/>, which covers the commit and the acknowledgement, and call
/// <see cref="RequirePeersKnowAsync"/> from its statement. A unit test fails for a new op that is in neither
/// <see cref="IsGuarded"/> nor the list of ops that <c>BEGIN EDITION</c> checks.</para>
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
    /// True for an op that the gate guards: the changes of an inline procedure, and the changes of what
    /// <c>PUBLIC</c> may execute. A build without these ops stops at them. A release without them has no probe
    /// endpoint either, so it answers 404. The edition ops are not here, because <c>BEGIN EDITION</c> checks them with
    /// the strict form.
    /// </summary>
    internal static bool IsGuarded(SchemaOp op) =>
        op is SchemaOp.CreateProcedure or SchemaOp.ReplaceProcedure or SchemaOp.DropProcedure or SchemaOp.SetProcedureOwner
            or SchemaOp.SetExtensionPublicExecute or SchemaOp.SetFunctionPublicExecute or SchemaOp.SetProcedurePublicExecute;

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
        (IReadOnlyList<string> peers, SchemaOpsProbeAnswer[] answers)? probed = await ProbePeersAsync(node).ConfigureAwait(false);

        if (probed is not { } result)
            return;

        if (PeersWhere(result.peers, result.answers, answer => answer.LacksOp((int)op)) is { } lacking)
            throw new CamusDBException(CamusDBErrorCodes.NodeBuildTooOld, describeRefusal(lacking));
    }

    /// <summary>
    /// The strict form of <see cref="RequirePeersKnowAsync"/>: it also refuses, with
    /// <see cref="CamusDBErrorCodes.NodeBuildTooOld"/>, while a roster peer does not answer, because that peer can run
    /// any build. <paramref name="describeSilence"/> receives the endpoints of those peers, comma separated. A peer that
    /// answers with a build that cannot apply <paramref name="op"/> is reported first. <c>BEGIN EDITION</c> uses this
    /// form: a migration stays live for a long time, and an older node that comes back during it stops at the first
    /// edition entry and applies no later schema change of the database. The cost is that the statement cannot run
    /// while a roster node is down; remove the node from the roster or bring it back.
    /// </summary>
    internal static async Task RequireEveryPeerKnowsAsync(
        EmbeddedKahuna node, SchemaOp op, Func<string, string> describeRefusal, Func<string, string> describeSilence)
    {
        (IReadOnlyList<string> peers, SchemaOpsProbeAnswer[] answers)? probed = await ProbePeersAsync(node).ConfigureAwait(false);

        if (probed is not { } result)
            return;

        if (PeersWhere(result.peers, result.answers, answer => answer.LacksOp((int)op)) is { } lacking)
            throw new CamusDBException(CamusDBErrorCodes.NodeBuildTooOld, describeRefusal(lacking));

        if (PeersWhere(result.peers, result.answers, answer => answer.Outcome == SchemaOpsProbeOutcome.Unreachable) is { } silent)
            throw new CamusDBException(CamusDBErrorCodes.NodeBuildTooOld, describeSilence(silent));
    }

    /// <summary>
    /// Asks every roster peer of <paramref name="node"/> in parallel, bounded by one probe timeout. Null when there is
    /// nothing to ask: standalone mode, no node-to-node channel, or no peer.
    /// </summary>
    private static async Task<(IReadOnlyList<string> peers, SchemaOpsProbeAnswer[] answers)?> ProbePeersAsync(EmbeddedKahuna node)
    {
        if (!node.IsClusterMode || node.SchemaOpsPeerProbe is not { } probe)
            return null;

        IReadOnlyList<string> peers = node.GetRosterPeerEndpoints();

        if (peers.Count == 0)
            return null;

        using CancellationTokenSource timeout = new(PeerProbeTimeout);

        Task<SchemaOpsProbeAnswer>[] probes = new Task<SchemaOpsProbeAnswer>[peers.Count];
        for (int i = 0; i < probes.Length; i++)
            probes[i] = probe.ProbeSchemaOpsAsync(peers[i], timeout.Token);

        return (peers, await Task.WhenAll(probes).ConfigureAwait(false));
    }

    /// <summary>The endpoints of the peers whose answer matches, comma separated; null when none matches.</summary>
    private static string? PeersWhere(IReadOnlyList<string> peers, SchemaOpsProbeAnswer[] answers, Func<SchemaOpsProbeAnswer, bool> matches)
    {
        List<string>? found = null;

        for (int i = 0; i < answers.Length; i++)
        {
            if (matches(answers[i]))
                (found ??= []).Add(peers[i]);
        }

        return found is null ? null : string.Join(", ", found);
    }

    private static int HighestDefinedOp()
    {
        int highest = 0;

        foreach (SchemaOp op in Enum.GetValues<SchemaOp>())
            highest = Math.Max(highest, (int)op);

        return highest;
    }
}
