/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor;

/// <summary>
/// Asks a peer node which schema changes its build can apply: the highest <see cref="Catalogs.Models.SchemaOp"/>
/// it knows. A proposer asks every roster peer before it proposes a change that an older build does not know
/// (<see cref="Catalogs.Replication.SchemaOpsPeerGate"/>).
///
/// <para><b>Why before the proposal.</b> A node applies the schema log in order, and a node of an older build
/// fails an op it does not know with "Unknown schema operation" and applies nothing after it. One such entry
/// stops every later schema change of the database on that node until it is upgraded. The apply cannot skip
/// the entry either, so the check runs on the proposer, against the nodes that answer now.</para>
///
/// <para>An implementation must not throw on a transport failure; it answers
/// <see cref="SchemaOpsProbeOutcome.Unreachable"/>.</para>
/// </summary>
internal interface ISchemaOpsPeerProbe
{
    /// <param name="nodeEndpoint">Raft endpoint of the node to ask.</param>
    Task<SchemaOpsProbeAnswer> ProbeSchemaOpsAsync(string nodeEndpoint, CancellationToken cancellationToken);
}

/// <summary>How a peer answered the schema-ops probe.</summary>
internal enum SchemaOpsProbeOutcome
{
    /// <summary>The peer did not answer: down, cut off, starting, or slower than the probe timeout. The gate skips it.</summary>
    Unreachable,

    /// <summary>
    /// The peer answered that it has no schema-ops endpoint (HTTP 404). Every build before the endpoint answers so,
    /// and the gate counts the peer as a build that knows none of the changes it guards.
    /// </summary>
    OldBuild,

    /// <summary>The peer answered with the highest schema op its build knows (<see cref="SchemaOpsProbeAnswer.HighestKnownOp"/>).</summary>
    Answered,
}

/// <summary>
/// The answer of one peer to <see cref="ISchemaOpsPeerProbe.ProbeSchemaOpsAsync"/>. <see cref="HighestKnownOp"/> is an
/// integer and not a <see cref="Catalogs.Models.SchemaOp"/>: a peer of a newer build can name an op that this build
/// does not define.
/// </summary>
internal readonly record struct SchemaOpsProbeAnswer(SchemaOpsProbeOutcome Outcome, int HighestKnownOp)
{
    internal static SchemaOpsProbeAnswer Unreachable => new(SchemaOpsProbeOutcome.Unreachable, 0);

    internal static SchemaOpsProbeAnswer OldBuild => new(SchemaOpsProbeOutcome.OldBuild, 0);

    internal static SchemaOpsProbeAnswer Knows(int highestKnownOp) => new(SchemaOpsProbeOutcome.Answered, highestKnownOp);

    /// <summary>
    /// True when the peer answered and cannot apply <paramref name="op"/>. An unreachable peer is not counted: the gate
    /// skips it, as the extension build check does.
    /// </summary>
    internal bool LacksOp(int op) => Outcome switch
    {
        SchemaOpsProbeOutcome.OldBuild => true,
        SchemaOpsProbeOutcome.Answered => HighestKnownOp < op,
        _ => false,
    };
}
