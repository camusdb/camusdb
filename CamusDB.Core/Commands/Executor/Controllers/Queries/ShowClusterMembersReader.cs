/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander;
using Kommander.System;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// One member of the committed Raft roster: one row of <c>SHOW CLUSTER MEMBERS</c>.
/// <see cref="NodeId"/> is null while the roster does not know the id of the member.
/// </summary>
internal sealed record ShowClusterMembersRow(long? NodeId, string Endpoint, string Role, long JoinedVersion);

/// <summary>
/// Builds the rows of <c>SHOW CLUSTER MEMBERS</c> from the roster that the local <see cref="IRaft"/>
/// holds in memory.
///
/// <para><b>Same roster on every node.</b> The roster is a committed record of the system partition, so
/// every node gives the same members in the same order once it has applied the last change. The reader
/// calls no peer. The role gives no information about whether a member answers: a node that stops keeps
/// its row and its role until Raft removes it as a dead member, 10 minutes later by default.</para>
///
/// <para><b>Unknown node ids.</b> The node that creates the roster of a new cluster knows the other
/// founding members by endpoint only, and Raft stores 0 as their id. The reader turns the 0 into null,
/// so that a client cannot take it for a real id.</para>
///
/// <para><b>Standalone node.</b> Its roster also names the two witnesses that give a single node its
/// majority. They are not processes and hold no data, so the reader lists the local node only.</para>
///
/// <para><b>Joining node.</b> A node that has no committed roster yet gives no rows.</para>
/// </summary>
internal static class ShowClusterMembersReader
{
    internal static List<ShowClusterMembersRow> Read(EmbeddedKahuna kahuna)
    {
        IRaft raft = kahuna.Raft;

        // Raft replaces the roster object at each change and never edits a published one, so one
        // read gives a consistent list.
        List<ClusterMember> members = raft.GetMembership().Members;
        string? onlyEndpoint = kahuna.IsClusterMode ? null : raft.GetLocalEndpoint();

        List<ShowClusterMembersRow> rows = new(members.Count);

        foreach (ClusterMember member in members)
        {
            if (onlyEndpoint is not null && !string.Equals(member.Endpoint, onlyEndpoint, StringComparison.Ordinal))
                continue;

            rows.Add(new ShowClusterMembersRow(
                NodeId: member.NodeId > 0 ? member.NodeId : null,
                Endpoint: member.Endpoint,
                Role: RoleName(member.Role),
                JoinedVersion: member.JoinedVersion));
        }

        return rows;
    }

    private static string RoleName(ClusterMemberRole role) => role switch
    {
        ClusterMemberRole.Voter => "voter",
        ClusterMemberRole.Learner => "learner",
        ClusterMemberRole.Leaving => "leaving",
        _ => role.ToString().ToLowerInvariant(),
    };
}
