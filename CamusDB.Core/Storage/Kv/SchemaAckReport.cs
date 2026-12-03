/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// One write-shape fence of a node that still waits: the schema version whose apply stamped the
/// tables, and the tables it stamped. The node found commits in flight that wrote one of those
/// tables before the stamp, and they have no terminal outcome yet, so their rows can still land.
///
/// <para><see cref="TableIds"/> is null when the node could not name the tables. Such a fence
/// counts for every table.</para>
///
/// <para><see cref="Stalled"/> is true when every commit the fence still waits for was left without an
/// outcome: its last attempt returned to the client unresolved, and no attempt runs. Such a commit
/// ends when its client sends <c>COMMIT</c> or <c>ROLLBACK</c> again, or when its session can no
/// longer be alive, which takes over an hour with the default settings. A gate that needs this fence
/// gives up at once (<see cref="SchemaAckAnswer.Stalled"/>). The mark is never taken back: when the
/// client resumes the commit, the fence ends with the outcome and leaves the report.</para>
/// </summary>
internal readonly record struct SchemaWriteFence(long Version, IReadOnlyList<string>? TableIds, bool Stalled = false)
{
    /// <summary>True when this fence covers one of <paramref name="tableIds"/>.</summary>
    public bool Covers(IReadOnlyCollection<string> tableIds)
    {
        if (TableIds is null)
            return true;

        for (int i = 0; i < TableIds.Count; i++)
        {
            foreach (string tableId in tableIds)
            {
                if (string.Equals(TableIds[i], tableId, StringComparison.Ordinal))
                    return true;
            }
        }

        return false;
    }
}

/// <summary>
/// A write-shape fence at the moment a schema apply creates it: the task that completes when the
/// commits in flight it found have ended, the tables it stamped (null when a table has no id), and the
/// task that completes when every commit it still waits for was left without an outcome
/// (<see cref="SchemaWriteFence.Stalled"/>). <paramref name="Stalled"/> never completes for a fence
/// whose commits all end.
/// </summary>
internal readonly record struct PendingWriteFence(Task Settled, IReadOnlyList<string>? TableIds, Task Stalled);

/// <summary>What a node's report gives a gate on one version in one scope (<see cref="SchemaAckReport.Evaluate"/>).</summary>
internal enum SchemaAckAnswer
{
    /// <summary>The node applied the version, and no fence the scope asks about waits.</summary>
    Acked,

    /// <summary>The node has not applied the version, or a fence the scope asks about waits for a commit that is running.</summary>
    Waiting,

    /// <summary>
    /// The node applied the version, and every fence that keeps the scope waiting is
    /// <see cref="SchemaWriteFence.Stalled"/>. Nothing the gate can wait for within its timeout
    /// changes this answer, unless the client of such a commit asks again.
    /// </summary>
    Stalled,
}

/// <summary>
/// What a node reports to the schema ack gate about one database: the schema version it applied, and
/// the write-shape fences that still wait for commits in flight.
///
/// <para><b>The two facts are reported apart, and the applied version is never held back.</b> A
/// node that applied a version uses it for every new statement, which is all that the proposal of
/// the next version needs. A commit in flight that was planned before the version matters only to a
/// reader of the tables it wrote: a backfill, a validation pass, a purge, or the commit of a
/// transaction's schema changes. Such a commit can stay without an outcome for as long as its
/// session can live, when its coordinator died and its client never asks again. Held back, the
/// applied version would stop every later schema change of the database for that time, the abort of
/// a pending change set included.</para>
///
/// <para><b>Reports of one node merge in any order.</b> A fence is created only together with a
/// higher applied version, and after that it can only end. So the report with the higher applied
/// version is the newer one, and of two reports with the same applied version the fences that both
/// name are the ones that still wait. See <see cref="Merge"/>.</para>
/// </summary>
internal readonly record struct SchemaAckReport(long AppliedVersion, IReadOnlyList<SchemaWriteFence> UnsettledFences)
{
    /// <summary>A report with no fence that waits: every commit planned before <paramref name="version"/> ended.</summary>
    public static SchemaAckReport Settled(long version) => new(version, []);

    /// <summary>
    /// The highest version at or below <see cref="AppliedVersion"/> with no unsettled fence at or
    /// below it. A node that predates this report reads one version with this meaning, so this is
    /// what a mixed-version cluster sends it.
    /// </summary>
    public long SettledVersion
    {
        get
        {
            long settled = AppliedVersion;

            for (int i = 0; i < UnsettledFences.Count; i++)
            {
                if (UnsettledFences[i].Version - 1 < settled)
                    settled = UnsettledFences[i].Version - 1;
            }

            return settled;
        }
    }

    /// <summary>
    /// True when this report gives a gate on <paramref name="version"/> what <paramref name="scope"/> asks for.
    /// See <see cref="Evaluate"/>.
    /// </summary>
    public bool Satisfies(long version, SchemaAckScope scope) => Evaluate(version, scope) == SchemaAckAnswer.Acked;

    /// <summary>
    /// What this report gives a gate on <paramref name="version"/> in <paramref name="scope"/>.
    /// A fence of a later version never counts: the commits it waits for were planned with
    /// <paramref name="version"/> or later in force, unless an earlier fence still names them too.
    /// </summary>
    public SchemaAckAnswer Evaluate(long version, SchemaAckScope scope)
    {
        if (AppliedVersion < version)
            return SchemaAckAnswer.Waiting;

        if (scope.Kind == SchemaAckScopeKind.Applied)
            return SchemaAckAnswer.Acked;

        SchemaAckAnswer answer = SchemaAckAnswer.Acked;

        for (int i = 0; i < UnsettledFences.Count; i++)
        {
            SchemaWriteFence fence = UnsettledFences[i];

            if (fence.Version > version)
                continue;

            bool asked = scope.Kind switch
            {
                SchemaAckScopeKind.FenceOfVersion => fence.Version == version,
                SchemaAckScopeKind.Tables => scope.TableIds is null || fence.Covers(scope.TableIds),
                _ => true,
            };

            if (!asked)
                continue;

            if (!fence.Stalled)
                return SchemaAckAnswer.Waiting;

            answer = SchemaAckAnswer.Stalled;
        }

        return answer;
    }

    /// <summary>
    /// The newer of two reports of one node, whatever order they arrived in. A pushed report is sent
    /// from a detached task with retries and a pulled one is an answer to a probe, so an older report
    /// can arrive after a newer one. A fence that both name is stalled when either says so.
    /// </summary>
    public static SchemaAckReport Merge(SchemaAckReport known, SchemaAckReport arrived)
    {
        if (arrived.AppliedVersion != known.AppliedVersion)
            return arrived.AppliedVersion > known.AppliedVersion ? arrived : known;

        if (known.UnsettledFences.Count == 0 || arrived.UnsettledFences.Count == 0)
            return known.UnsettledFences.Count == 0 ? known : arrived;

        List<SchemaWriteFence> still = new(Math.Min(known.UnsettledFences.Count, arrived.UnsettledFences.Count));

        for (int i = 0; i < known.UnsettledFences.Count; i++)
        {
            for (int j = 0; j < arrived.UnsettledFences.Count; j++)
            {
                if (known.UnsettledFences[i].Version == arrived.UnsettledFences[j].Version)
                {
                    // The stalled mark is never taken back, so either report may be the one that carries it.
                    still.Add(known.UnsettledFences[i] with { Stalled = known.UnsettledFences[i].Stalled || arrived.UnsettledFences[j].Stalled });
                    break;
                }
            }
        }

        return new(known.AppliedVersion, still);
    }
}

/// <summary>The kinds of <see cref="SchemaAckScope"/>.</summary>
internal enum SchemaAckScopeKind
{
    /// <summary>The node applied the version, and no fence at or below it waits.</summary>
    EveryFence,

    /// <summary>The node applied the version.</summary>
    Applied,

    /// <summary>The node applied the version, and the fence of that same version does not wait.</summary>
    FenceOfVersion,

    /// <summary>The node applied the version, and no fence at or below it that covers the given tables waits.</summary>
    Tables,
}

/// <summary>
/// What a schema ack gate needs from each live node besides the applied version. The caller picks the
/// narrowest scope that covers what it does next, so that a commit without an outcome on one table
/// holds back only the work that reads that table.
///
/// <list type="bullet">
/// <item><see cref="Applied"/>: the proposal of the next version (the two-version invariant), and
/// a statement that reports a change as visible on every live node.</item>
/// <item><see cref="FenceOfVersion"/>: the post-commit gate of an entry. Its own fence covers the
/// tables it changed.</item>
/// <item><see cref="ForTables"/>: a backfill, a validation pass or a purge that reads or removes the
/// rows of known tables at a version that may be later than the one that fenced them.</item>
/// <item><see cref="EveryFence"/>: the default. It is the strictest scope.</item>
/// </list>
/// </summary>
internal readonly record struct SchemaAckScope(SchemaAckScopeKind Kind, IReadOnlyCollection<string>? TableIds = null)
{
    public static readonly SchemaAckScope EveryFence = new(SchemaAckScopeKind.EveryFence);

    public static readonly SchemaAckScope Applied = new(SchemaAckScopeKind.Applied);

    public static readonly SchemaAckScope FenceOfVersion = new(SchemaAckScopeKind.FenceOfVersion);

    public static SchemaAckScope ForTables(IReadOnlyCollection<string> tableIds)
    {
        ArgumentNullException.ThrowIfNull(tableIds);

        return new(SchemaAckScopeKind.Tables, tableIds);
    }
}

/// <summary>
/// Converts a <see cref="SchemaAckReport"/> to and from the fields of the ack request and the probe
/// answer. A node that predates the report sends one version, the highest it applied with every
/// earlier commit ended, and reads one version with that meaning. So the old field carries
/// <see cref="SchemaAckReport.SettledVersion"/>, and a message without the new field is read as a
/// report with no fence that waits.
/// </summary>
internal static class SchemaAckWire
{
    public static List<SchemaWriteFenceMessage>? ToMessages(IReadOnlyList<SchemaWriteFence> fences)
    {
        if (fences.Count == 0)
            return null;

        List<SchemaWriteFenceMessage> messages = new(fences.Count);

        for (int i = 0; i < fences.Count; i++)
            messages.Add(new() { Version = fences[i].Version, TableIds = fences[i].TableIds is { } ids ? [.. ids] : null, Stalled = fences[i].Stalled });

        return messages;
    }

    public static SchemaAckReport Read(long settledVersion, long? appliedVersion, List<SchemaWriteFenceMessage>? fences)
    {
        if (appliedVersion is not { } applied)
            return SchemaAckReport.Settled(settledVersion);

        if (fences is not { Count: > 0 })
            return SchemaAckReport.Settled(applied);

        List<SchemaWriteFence> unsettled = new(fences.Count);

        foreach (SchemaWriteFenceMessage fence in fences)
        {
            if (fence is not null)
                unsettled.Add(new(fence.Version, fence.TableIds, fence.Stalled));
        }

        return new(applied, unsettled);
    }
}
