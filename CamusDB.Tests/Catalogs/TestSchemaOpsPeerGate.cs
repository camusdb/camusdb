/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Linq;

using NUnit.Framework;

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor;

namespace CamusDB.Tests.Catalogs;

/// <summary>
/// The parts of <see cref="SchemaOpsPeerGate"/> that need no cluster: what this build answers, which ops the gate
/// guards, and how it reads a peer's answer. The cluster behavior is in <c>TestClusterExecutePrivilege</c> and
/// <c>TestClusterProcedurePeerCheck</c>.
/// </summary>
[TestFixture]
public sealed class TestSchemaOpsPeerGate
{
    [Test]
    public void ThisBuild_AnswersTheHighestOpItDefines()
    {
        Assert.AreEqual(Enum.GetValues<SchemaOp>().Max(op => (int)op), SchemaOpsPeerGate.ThisBuild);
    }

    /// <summary>The highest op that the latest release, v0.19.1, defines. A node of that release stops at every op above it.</summary>
    private const SchemaOp HighestReleasedOp = SchemaOp.AbortChangeSet;

    /// <summary>
    /// The ops that only a schema edition uses. <c>BEGIN EDITION</c> requires every peer to answer that it knows
    /// <see cref="SchemaOp.ForgetEditions"/>, the highest of them, before the first one is proposed.
    /// </summary>
    private static readonly SchemaOp[] editionOps =
    [
        SchemaOp.BeginEdition, SchemaOp.SetEditionState, SchemaOp.SetEditionDeadline,
        SchemaOp.SetColumnUsing, SchemaOp.RefusePreviousEdition, SchemaOp.ForgetEditions,
    ];

    /// <summary>The ops that change an inline procedure or what <c>PUBLIC</c> may execute are guarded, and no other.</summary>
    [Test]
    public void TheChangesOfProceduresAndForPublic_AreTheGuardedOps()
    {
        SchemaOp[] guarded = [.. Enum.GetValues<SchemaOp>().Where(SchemaOpsPeerGate.IsGuarded)];

        CollectionAssert.AreEquivalent(
            new[]
            {
                SchemaOp.CreateProcedure, SchemaOp.ReplaceProcedure, SchemaOp.DropProcedure, SchemaOp.SetProcedureOwner,
                SchemaOp.SetExtensionPublicExecute, SchemaOp.SetFunctionPublicExecute, SchemaOp.SetProcedurePublicExecute,
            },
            guarded);
    }

    /// <summary>
    /// Every op that the latest release does not define is checked against the builds of the other nodes before it is
    /// proposed. An op that is not checked stops each node of that release in a rolling upgrade, and such a node
    /// applies no later schema change of the database.
    /// </summary>
    [Test]
    public void EveryOpAfterTheLatestRelease_IsCheckedBeforeItIsProposed()
    {
        SchemaOp[] notChecked =
        [
            .. Enum.GetValues<SchemaOp>().Where(op =>
                op > HighestReleasedOp && !SchemaOpsPeerGate.IsGuarded(op) && !editionOps.Contains(op))
        ];

        CollectionAssert.IsEmpty(
            notChecked,
            "A node of the latest release stops at these ops and applies no later schema change of the database. Add each " +
            "one to SchemaOpsPeerGate.IsGuarded and call SchemaOpsPeerGate.RequirePeersKnowAsync from its statement, before " +
            "the statement takes a lock. An op that only a schema edition uses goes in editionOps of this test instead, and " +
            "BEGIN EDITION must then require the highest edition op of every peer.");
    }

    [Test]
    public void HighestGuarded_OfAChangeSet()
    {
        Assert.IsNull(SchemaOpsPeerGate.HighestGuarded([Delta(SchemaOp.CreateFunction), Delta(SchemaOp.CreateTable)]));

        Assert.AreEqual(SchemaOp.DropProcedure, SchemaOpsPeerGate.HighestGuarded(
            [Delta(SchemaOp.CreateTable), Delta(SchemaOp.DropProcedure), Delta(SchemaOp.CreateProcedure), Delta(SchemaOp.CreateFunction)]));

        Assert.AreEqual(SchemaOp.SetProcedurePublicExecute, SchemaOpsPeerGate.HighestGuarded(
        [
            Delta(SchemaOp.CreateFunction), Delta(SchemaOp.SetFunctionPublicExecute),
            Delta(SchemaOp.CreateProcedure), Delta(SchemaOp.SetProcedurePublicExecute),
        ]));
    }

    /// <summary>A peer without the endpoint and a peer that knows fewer ops lack the op; a peer that does not answer is skipped.</summary>
    [Test]
    public void APeerLacksTheOp_WhenItAnswersWithALowerOpOrWithoutTheEndpoint()
    {
        int op = (int)SchemaOp.SetFunctionPublicExecute;

        Assert.IsTrue(SchemaOpsProbeAnswer.OldBuild.LacksOp(op));
        Assert.IsTrue(SchemaOpsProbeAnswer.Knows((int)SchemaOp.SetProcedureOwner).LacksOp(op));
        Assert.IsTrue(SchemaOpsProbeAnswer.Knows(op - 1).LacksOp(op));

        Assert.IsFalse(SchemaOpsProbeAnswer.Knows(op).LacksOp(op));
        Assert.IsFalse(SchemaOpsProbeAnswer.Knows(SchemaOpsPeerGate.ThisBuild + 5).LacksOp(op), "a newer build knows it");
        Assert.IsFalse(SchemaOpsProbeAnswer.Unreachable.LacksOp(op), "a peer that does not answer is skipped");
    }

    private static SchemaChangeLogEntry Delta(SchemaOp op) => new()
    {
        Database = "db",
        FromVersion = 1,
        ToVersion = 2,
        Op = op,
        Payload = [],
    };
}
